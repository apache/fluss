---
sidebar_position: 1
title: Fluss Gateway
---

# Fluss Gateway

:::caution Preview

Fluss Gateway is introduced as a preview in Fluss 1.0. Its API and
configuration may change in later releases.

:::

Fluss Gateway is a stateless REST service for metadata, DDL, and schema-aware
batch writes. Any Gateway instance can handle any request, so instances can be
scaled behind a load balancer.

For an end-to-end walkthrough — ingesting events via the Gateway and querying
 them through a Paimon lakehouse — see 
[Ingest HTTP Events into a Real-Time Lakehouse](../quickstart/gateway-lakehouse.md).
To run the Gateway as a binary distribution or container, see
[Deploying Fluss Gateway](../install-deploy/deploying-gateway.md).

## Capabilities and limitations

| Area | Operations |
| --- | --- |
| Service | Health, readiness, cluster discovery, and OpenAPI 3.1 |
| Metadata | List databases, tables, and partitions; describe tables |
| Database DDL | Create and drop databases |
| Table DDL | Create, validate, alter, and drop tables |
| Partition DDL | Add and drop partitions |
| Records | Batch append, upsert, partial update, and delete |

The Gateway does not support primary-key or prefix lookup, log scans, or
other record reads.

## Before you start

### Configuration

Configure `gateway.cluster.<id>.bootstrap.servers` for each Fluss cluster. The
examples below use a cluster named `default` and the REST listener at
`127.0.0.1:8080`.

Environment variables override file settings by uppercasing the key and using
double underscores between segments. For example,
`gateway.cluster.default.bootstrap.servers` maps to
`FLUSS_GATEWAY__CLUSTER__DEFAULT__BOOTSTRAP__SERVERS`.

See [`conf/gateway.yaml`](https://github.com/apache/fluss/blob/main/fluss-gateway/conf/gateway.yaml)
for all settings and defaults.

### Security

The default `trust` mode admits requests anonymously when the `Authorization`
header is absent or a valid Basic header has an empty username. Any supplied
username, including `anonymous`, is an unverified name in this mode.
Other schemes (including Bearer), malformed credentials and
duplicate `Authorization` headers return HTTP 401. Use `trust` only on a
trusted network.

To require HTTP Basic on all `/v1` endpoints, including OpenAPI and cluster
discovery, configure `gateway.yaml` as follows.

```yaml
gateway.security.authentication: password
gateway.security.users: 'alice:bcrypt:<bcrypt-hash>,bob:bcrypt:<bcrypt-hash>'
```

Replace the placeholders with bcrypt hashes (cost 4–14, passwords up to
72 bytes). The built-in table accepts up to 1,024 comma-separated entries.
For local testing it also accepts `username:password`. Keep credentials in a
mounted secret or inject `FLUSS_GATEWAY__SECURITY__USERS`.

Use `curl --user alice http://127.0.0.1:8080/v1/clusters` to enter the password
at the prompt. Missing or invalid credentials return HTTP 401 with a Basic
challenge. Health, readiness, and the separate metrics listener remain public.

Custom distributions [register an `Authenticator` and its HTTP scheme](https://github.com/apache/fluss/blob/main/fluss-gateway/README.md#custom-http-authenticators).
Set `gateway.security.authentication` to one or more comma-separated plugin
names (`Authenticator::NAME`). For example, `password,example` enables Basic and
the example plugin's Bearer scheme. Set `gateway.security.users` only when
`password` is enabled. Use `trust` alone.

With multiple authenticators, each HTTP scheme must be unique. The Gateway
matches the `Authorization` scheme case-insensitively and never tries another
authenticator on failure.

At DEBUG level, Gateway access logs include the request ID, verified `caller`
and any distinct `mapped_user`. Requests in `trust` mode and requests that fail
authentication omit the caller.

The Gateway serves HTTP and logs a warning when it listens on a non-loopback
address. Terminate TLS at the ingress and protect the hop to the Gateway.

#### Forwarding the verified user to Fluss

By default, `service` mode shares one connection per cluster. To apply Fluss
ACLs to the verified caller for metadata, DDL, and writes, enable `password`
or a registered authenticator and configure the cluster for
[impersonation](../security/authentication.md#impersonation).

```yaml
gateway.cluster.default.connection.security.protocol: sasl
gateway.cluster.default.connection.service.account: gateway
gateway.cluster.default.connection.service.secret: <service-secret>
gateway.cluster.default.connection.identity-mode: user
```

Grant `gateway` permission to act as the target users on the Fluss listener
and assign the required ACLs to those users. The Gateway authenticates to
Fluss with its service credentials and sends the verified Fluss user name as
the SASL authorization ID. It rejects the service account itself as a target
and never falls back to that account. Fluss forbids impersonating a super
user even with an explicit proxy grant. A failed SASL handshake, including
a missing proxy grant, returns HTTP 500 (`backend`) in either mode.

When Fluss denies an operation, the response depends on whose ACLs apply.

| Identity mode | Request failure | Failed write entry | Account to check |
| --- | --- | --- | --- |
| `service` | 500 `backend` | `backend` | Gateway service account (`ANONYMOUS` for plaintext) |
| `user` | 403 `unauthorized` | `unauthorized` | Impersonated Fluss user |

The Gateway logs request-level ACL denials with the effective `fluss_user`
at ERROR in `service` mode and DEBUG in `user` mode.

Fluss uses `User:ANONYMOUS` for plaintext connections. If a verified caller's
name matches that principal under `security.acl.principal.ignore-case`, map
the caller to a distinct Fluss user to keep their ACLs separate.

In `user` mode, each Gateway instance caches one connection per logical cluster
and verified Fluss user. Callers mapped to the same user share its permissions
and connection. Cached connections and pending dials count toward `connection.max`
(default 128 per cluster). The Gateway checks for idle connections every
30 seconds and when a new user needs a slot in a full cache. A connection
is eligible for removal when no request holds it and its last acquisition
was at least `connection.idle-timeout` ago (default 10 minutes). Removed
connections drain in the background. If no slot is available, the new user
receives HTTP 429.

### Health checks

`GET /health` reports process liveness. `GET /ready` reports whether the Gateway
accepts requests; it does not check Fluss connectivity. If Fluss is unavailable,
`/ready` can return HTTP 200 while a metadata, DDL, or write request returns HTTP
503 with `Retry-After`.

See [Health checks and graceful shutdown](../install-deploy/deploying-gateway.md#health-checks-and-graceful-shutdown)
for probe and drain behavior in supervised deployments.

## Create tables and write records

Set the endpoint and resource names used in the examples:

```bash
GATEWAY_URL=http://127.0.0.1:8080
CLUSTER=default
DATABASE=gateway_demo
```

### Create a database

```bash
curl -sS --fail-with-body -X POST \
  -H 'Content-Type: application/json' \
  "$GATEWAY_URL/v1/clusters/$CLUSTER/databases" \
  -d "{\"database\":\"$DATABASE\"}"
```

### Create a log table and append records

Omit `primary_key` to create a log table:

```bash
curl -sS --fail-with-body -X POST \
  -H 'Content-Type: application/json' \
  "$GATEWAY_URL/v1/clusters/$CLUSTER/databases/$DATABASE/tables" \
  -d '{
    "table_name": "events",
    "columns": [
      {"name": "event_id", "data_type": {"type": "BIGINT"}, "nullable": false},
      {"name": "message", "data_type": {"type": "STRING"}, "nullable": false}
    ],
    "distribution": {"bucket_count": 1, "bucket_keys": []}
  }'
```

Append rows whose fields match the table schema:

```bash
curl -sS --fail-with-body -X POST \
  -H 'Content-Type: application/json' \
  "$GATEWAY_URL/v1/clusters/$CLUSTER/databases/$DATABASE/tables/events/records" \
  -d '{
    "entries": [
      {"id": "event-1", "append": {"event_id": "1", "message": "created"}},
      {"id": "event-2", "append": {"event_id": "2", "message": "updated"}}
    ]
  }'
```

Use base-10 strings for `BIGINT` and `DECIMAL` values when JSON number
precision is insufficient.

### Create a primary-key table and modify records

Set `primary_key` to create a primary-key table. Bucket keys must be a subset of
the primary key:

```bash
curl -sS --fail-with-body -X POST \
  -H 'Content-Type: application/json' \
  "$GATEWAY_URL/v1/clusters/$CLUSTER/databases/$DATABASE/tables" \
  -d '{
    "table_name": "users",
    "columns": [
      {"name": "user_id", "data_type": {"type": "INTEGER"}, "nullable": false},
      {"name": "name", "data_type": {"type": "STRING"}, "nullable": true},
      {"name": "note", "data_type": {"type": "STRING"}, "nullable": true}
    ],
    "primary_key": ["user_id"],
    "distribution": {"bucket_count": 1, "bucket_keys": ["user_id"]}
  }'
```

For a primary-key table without an auto-increment column, omitting
`partial_update_columns` makes `upsert` a full write. Omitted nullable columns
are written as null:

```bash
curl -sS --fail-with-body -X POST \
  -H 'Content-Type: application/json' \
  "$GATEWAY_URL/v1/clusters/$CLUSTER/databases/$DATABASE/tables/users/records" \
  -d '{
    "entries": [
      {"id": "user-1", "upsert": {"user_id": 1, "name": "Alice", "note": "active"}},
      {"id": "user-2", "upsert": {"user_id": 2, "name": "Bob", "note": "active"}}
    ]
  }'
```

Tables with an auto-increment column are an exception: `partial_update_columns`
is required, must include every primary-key column, and must not include the
auto-increment column. Omitting `partial_update_columns` or targeting the
auto-increment column returns HTTP 400.

For a partial update, list the primary-key and target columns. Every
non-primary-key, non-auto-increment column in the table must be nullable;
columns outside the list are preserved:

```bash
curl -sS --fail-with-body -X POST \
  -H 'Content-Type: application/json' \
  "$GATEWAY_URL/v1/clusters/$CLUSTER/databases/$DATABASE/tables/users/records" \
  -d '{
    "partial_update_columns": ["user_id", "note"],
    "entries": [
      {"id": "user-1-note", "upsert": {"user_id": 1, "note": "updated"}}
    ]
  }'
```

Delete a row by primary key:

```bash
curl -sS --fail-with-body -X POST \
  -H 'Content-Type: application/json' \
  "$GATEWAY_URL/v1/clusters/$CLUSTER/databases/$DATABASE/tables/users/records" \
  -d '{"entries": [{"id": "delete-user-2", "delete": {"user_id": 2}}]}'
```

### Check write results

A successful two-row batch returns:

```json
{
  "row_count": 2,
  "success_count": 2,
  "error_count": 0,
  "successes": [{"id": "user-1"}, {"id": "user-2"}],
  "failures": []
}
```

- Each entry must contain exactly one of `append`, `upsert`, or `delete`.
- The entry `id` must be unique within a request. It correlates outcomes but is
  not an idempotency key across requests.
- HTTP 200 can contain failed entries, even when all writes were denied.
  Check both `successes` and `failures`.
- A schema validation error rejects the whole batch with HTTP 400 before any
  row is submitted.
- Delivery is at least once from the caller's perspective. Retrying can
  duplicate log appends, and a `timeout` outcome may already be applied.

The defaults are 10,000 rows and 32 MiB per request. The Gateway returns HTTP
413 when either limit is exceeded and HTTP 429 with `Retry-After` when write
admission or rate limits are exhausted.

## Inspect metadata and clean up

Describe the `users` table:

```bash
curl -sS --fail-with-body \
  "$GATEWAY_URL/v1/clusters/$CLUSTER/databases/$DATABASE/tables/users"
```

Gateway metadata APIs return schemas, not table records. Use a native Fluss
client to read records in this release.

Drop the tables before the database:

```bash
curl -sS --fail-with-body -X DELETE \
  "$GATEWAY_URL/v1/clusters/$CLUSTER/databases/$DATABASE/tables/users"
curl -sS --fail-with-body -X DELETE \
  "$GATEWAY_URL/v1/clusters/$CLUSTER/databases/$DATABASE/tables/events"
curl -sS --fail-with-body -X DELETE \
  "$GATEWAY_URL/v1/clusters/$CLUSTER/databases/$DATABASE"
```

Dropping a non-empty database returns HTTP 409.

## API reference

`GET /v1/openapi.json` returns the generated OpenAPI document. See the
[source specification](https://github.com/apache/fluss/blob/main/fluss-gateway/openapi.yaml)
for table alterations, partitions, data types, pagination, and errors.
