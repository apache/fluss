---
title: Upgrade Notes
sidebar_position: 4
---

# Upgrade Notes from v1.0 to v1.1

## Rust SDK: consumer group offsets

Rust log scanners configured with a consumer group now enable automatic commits by default. After five seconds, the next poll queues the current positions without waiting for acknowledgment. If you use explicit commits to track completed work, set `ConsumerGroupOptions::auto_commit_enabled = false` before creating the scanner. In particular, do this if another worker is still processing records when you poll again. Scanners without a group and the existing C++ group scanner factories keep their previous behavior.

## Gateway Authentication Changes

In v1.0, the Gateway ignored `Authorization` headers. In v1.1, the default
`trust` mode returns HTTP 401 for `/v1` requests with a Bearer token, malformed
credentials, or multiple `Authorization` headers. Before upgrading,
[check which headers your ingress forwards](../../install-deploy/deploying-gateway.md#graceful-shutdown-and-upgrades).

## Server Configuration Changes

### Active Segment Retention Rolling Enabled by Default

In v1.1, `log.retention.roll-active-segment.enabled` defaults to `true` instead of `false`.
Eligible expired active segments can now roll without new writes, allowing upload and cleanup
on low-traffic tables.

After upgrading, previously retained expired logs may be cleaned up. Review `table.log.ttl`
and `table.log.local-ttl` to ensure they cover consumer lag and recovery needs. KV row retention
is unchanged.

Explicit settings remain effective. To retain the previous behavior, set
`log.retention.roll-active-segment.enabled: false` before upgrading.

### RocksDB Background Threads Auto-Sized by Default

In v1.1, `kv.rocksdb.thread.num` defaults to `-1` instead of `2`.
TabletServers now auto-size `max_background_jobs` from the CPU count available to the JVM
using `clamp(floor(3 * vCPUs / 4), 2, 16)` (for example, `3` on 4 vCPUs, `6` on 8 vCPUs,
`12` on 16 vCPUs, and `16` on 22 or more vCPUs).

After upgrading, TabletServers with 4 or more vCPUs can run more concurrent RocksDB background
flush and compaction jobs across their shared `Env::Default()` thread pools. This relieves
single-thread compaction bottlenecks under sustained primary-key writes and may increase
background CPU and disk I/O utilization during compaction catch-up. On bandwidth-constrained
storage, use `kv.rocksdb.shared-rate-limiter.bytes-per-sec` to bound background write throughput.

Explicit settings remain effective. To retain the previous behavior, set
`kv.rocksdb.thread.num: 2` in `server.yaml` before upgrading (requires a TabletServer restart).

### Request Queue Capacity Is Now Shared per Listener Resource Group

In v1.1, all workers in a listener resource group share one soft backpressure threshold for
queued requests. Previously, the server divided `netty.server.max-queued-requests` among
workers and applied each worker's threshold independently. The default remains `500`.

When the group reaches the threshold, connections that enqueue requests pause socket reads
until workers free up capacity. Already decoded frames and requests from other readable
connections can temporarily push `requestQueueSize` above the threshold.

On both CoordinatorServer and TabletServer, all external listeners, including Fluss and Kafka
listeners, share one threshold. A separate internal listener has its own threshold.

## Helm Chart Changes

### Readiness Probes Need a Credential When Client SASL Is Enabled

In v1.1, the chart fails to render when `security.client.sasl.mechanism` is set and either
readiness probe has no credential. Previously, the chart rendered without one, and on a cluster
with client SASL the TabletServer probe failed to authenticate until its 20-minute health check
budget ran out. The coordinator readiness probe is new in this release and also authenticates
against the client listener.

Before upgrading the chart, set `coordinator.readinessProbe.healthCheckAuth` and
`tablet.readinessProbe.healthCheckAuth`, or add a `READINESS_HEALTH_CHECK_AUTH` entry to
`secrets.env` to read the credential from a Secret. See
[Coordinator Readiness Probe](../../install-deploy/deploying-with-helm.md#coordinator-readiness-probe).

## Client Configuration Changes

### Variant Storage, Shredding, and Field Projection

Variant storage and shredding introduce reader requirements independently of
FetchLog field projection. Before adding a Variant column, upgrade every reader of
that table to support its Variant physical format. Before enabling
`client.writer.variant.shredding.enabled`, all servers and readers that may handle
the table must also support shredded Arrow batches with an embedded physical schema;
support for unshredded Variant alone is insufficient. Include connector jobs and
lake-tiering readers in this assessment.

Keep shredding disabled while upgrading servers and readers. Enable it on writers
only after all participating components support the format. Disabling it later
only changes new writes: historical shredded batches still need compatible readers.
Disabling the option alone does not make a downgrade safe; incompatible components
must not encounter those batches, including retained remote logs.

Java Variant field projection negotiates FetchLog v1 to prune unrelated shredded
fields on the server. With a v0 server, the client omits field hints, fetches the
complete Variant column, and extracts fields locally. This fallback requires that
the server and client already support the stored physical format; it does not make
Variant or shredded batches readable by older incompatible components. Remote-log
reads also extract fields on the client.

Projection is currently exposed through explicit Java row-based log scans. The
Flink Source does not yet generate field projection hints from SQL expressions;
see [#5568](https://github.com/apache/fluss/issues/5568). Missing fields and failed
casts return SQL NULL; raw JSON null remains a Variant value. See
[Variant field projection](../../table-design/data-types/variant.md#projecting-variant-fields-in-java-log-scans)
for explicit selections, casts, and ownership semantics.

Compatibility tests exercise the current Java scanner against real RPC endpoints
advertising FetchLog v1 and v0, plus remote-file downloads, with mixed shredded and
unshredded batches. They compare values, row ordering and consumed offsets. These
are protocol-capability tests using the current format implementation, not tests
against released older server binaries. Mixed-version leader failover and readers
without Variant physical-format support are not covered by these tests.

### Lookup Retries Back Off by Default

In v1.1, a lookup or prefix lookup that fails with a retriable error, such as
`NOT_LEADER_OR_FOLLOWER`, is retried after an exponential backoff instead of immediately. The
delay starts at `client.lookup.retry-backoff` (default `100ms`) and doubles up to
`client.lookup.retry-backoff-max` (default `1s`). This stops clients from flooding TabletServers
and logs while a bucket has no ready leader, for example during a rolling restart. Lookups for a
bucket that has no leader in the client's metadata back off the same way, per bucket and without
counting toward `client.lookup.max-retries`. As a result, these lookups may resume later after a
new leader is elected than before, unless the client's metadata gets the leader earlier.
`client.lookup.retry-backoff-max` caps only the backoff: batching (`client.lookup.batch-timeout`),
queueing and the metadata request that finds the leader can delay the lookups further.

`client.lookup.queue-size` limits only the initial input queue. Lookups waiting for a leader or for
a retry are outside this limit, so the total number of pending lookups can grow without bound.
Adding a lookup may still block while the input queue is full, but the client no longer blocks on
metadata requests for each lookup of a bucket without a leader, so that queue now fills up less
often while a leader is missing. Applications that issue asynchronous lookups should bound their
outstanding lookups, for example with the capacity of a Flink asynchronous lookup join.

The first retry after a leader change now waits about 100ms. To retain the previous behavior,
set `client.lookup.retry-backoff: 0`.

## Lake Storage Changes

### Duplicate Lake Format Plugins Are Rejected

In v1.1, Fluss fails to load the lake storage for `datalake.format` if more than one plugin
registers that format. Previously, one of them was picked depending on load order. The error
names each plugin class and where it was loaded from.

This affects setups with the same lake jar both in `plugins/` and on the classpath (for example
in `lib/`), or with both `fluss-lake-iceberg` and `fluss-lake-iceberg-1.12` installed. Keep exactly
one plugin per format: the plugin jar under `plugins/<format>/` on servers, and one copy on the
Flink classpath for the tiering service and Flink jobs that read lake data.

### Lance Plugin Is No Longer Bundled in the Binary Distribution

In v1.1, `fluss-lake-lance` is no longer bundled under `plugins/lance/` in the default Fluss
binary distribution. Clusters configured with `datalake.format: lance` fail to load the Lance
lake storage plugin unless the plugin JAR is installed manually.

Before starting v1.1 Fluss servers, download
[fluss-lake-lance-$FLUSS_VERSION$.jar]($FLUSS_MAVEN_REPO_URL$/org/apache/fluss/fluss-lake-lance/$FLUSS_VERSION$/fluss-lake-lance-$FLUSS_VERSION$.jar)
from Maven Central and place it in `${FLUSS_HOME}/plugins/lance/`. See
[Lance](../../streaming-lakehouse/datalake-formats/lance.md#install-the-lance-plugin) for
installation instructions.
