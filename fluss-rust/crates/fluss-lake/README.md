<!--
Licensed to the Apache Software Foundation (ASF) under one
or more contributor license agreements. See the NOTICE file
distributed with this work for additional information
regarding copyright ownership. The ASF licenses this file
to you under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

  http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
-->

# Bounded UnionRead

`fluss-lake` plans and executes bounded Append, PK and lake-only reads. Enable `paimon` or `iceberg` for the default lake source of tables in that format, or supply a custom `LakeSource`.

```rust,no_run
# use std::sync::Arc;
# use fluss::client::FlussConnection;
# use fluss::metadata::TablePath;
# use fluss::predicate::col;
# use fluss_lake::{FlussLakeTable, Result};
# async fn capture(connection: Arc<FlussConnection>, path: &TablePath) -> Result<()> {
let table = FlussLakeTable::new(connection, path);
let context = table.capture_read_context().await?;
let scoped = table.capture_read_context_with_partition_scope(&col("region").ge("US")).await?;
# Ok(())
# }
```

`new()` performs no I/O. Each capture queries current metadata and freezes a new boundary set; reuse the returned context to share boundaries across scans. It contains the table identity, captured schema, partition scope, optional lake mapping/snapshot and concrete half-open log ranges `[start, stop)`. Per-partition bucket counts are preserved. Credentials, projection, row filters and physical file tasks stay outside it. It provides neither a global transactional snapshot nor a retention lease.

## Partition scope

The explicit scope is a core `Predicate` over partition columns. Conditions are evaluated against partition values before offset queries. Safe STRING equalities also narrow the Admin listing; ranges and disjunctions are evaluated locally. The predicate must be exactly encodable by the existing Fluss predicate protocol. Unsupported expressions fail before capture rather than being rounded or silently dropped. The planner extracts safe string equalities from the query filter before capturing boundaries; the full predicate remains for exact evaluation.

Lake planning must apply the same scope, including to lake-only expired partitions. An empty log-range list does not imply an empty lake selection. Scans sharing a scoped context must stay within it; use table-wide capture when sharing across different selections.

Capture rechecks partition IDs after offset queries and excludes confirmed removed or replaced partitions. Lookup failures are suppressed only when the original ID is confirmed absent. A failed recheck does not prove deletion. Capture also rechecks the table identity. This fixes the observed bucket set without claiming atomicity across metadata calls.

## Coordinator and worker boundaries

```rust,no_run
# use fluss::metadata::TableBucket;
# use fluss_lake::{FlussLakeReadContext, FlussLakeTable, Result};
# async fn transfer(context: &FlussLakeReadContext, bucket: &TableBucket, worker: &FlussLakeTable) -> Result<()> {
let selected = context.for_bucket(bucket)?;
let message = selected.to_protobuf()?;
// The engine transports the shared message to its worker.
let restored = worker.import_read_context(&message).await?;
# Ok(())
# }
```

`for_bucket()` retains the captured header and one range. Workers do not need unrelated buckets to validate that range. `is_bucket_scoped()` distinguishes this selection from complete captured partitions: a planner consuming it must restrict both lake and log inputs to that bucket. Backends without a compatible bucket layout must reject this mode. It cannot seed a full-table scan, and lake-only expired partitions require separate tasks. Task allocation and completeness across workers remain the coordinator's responsibility.

`import_read_context()` checks the source table ID and mapping, then resolves the exact schema ID in the message. A later column addition does not invalidate the boundary. When a schema lookup is needed, the table identity is rechecked afterward to detect name reuse. No offsets or snapshot are refreshed. Retain the result per query or worker; this is initialization I/O, not per-record work. Readers must map data by stable field ID into the captured schema. This does not claim support for every schema evolution.

For cached metadata, `FlussLakeReadContext::from_protobuf(message, live_table, captured_schema)` performs the same import without I/O. The caller must resolve that schema from the same table identity. `from_boundary()` and `from_boundary_with_partition_scope()` import structured complete captures; `from_bucket_boundary()` imports a single bucket. Their TableInfo must describe the captured schema/layout. Import validates consistency, not the provenance of independently captured values.

## Shared protocol

`PbUnionReadContext`, `PbUnionReadLake` and `PbUnionReadLogRange` are defined in the canonical `FlussApi.proto` and generated for Java and Rust. Rust exposes them through `fluss::protocol`. The message includes the schema ID, not a serialized Rust schema, and reuses `PbPredicate` with stable field IDs for the partition scope. Java coordinators can use existing snapshot/offset APIs or connector planning and populate this contract. No new Java capture helper or C ABI is included here.

The protocol starts at version 1. Optional additive fields are compatible only when ignoring them preserves the read semantics. Unknown optional fields are accepted; unknown versions, coverage kinds and baseline kinds are rejected. Incompatible semantics require a new version. Rolling upgrades must keep producers within the version and semantic kinds supported by all consumers. KV snapshots use baseline kind 2 and require `kv_snapshot_id`; older consumers reject that kind. Shared historical logs likewise need an explicit semantic kind rather than an optional hint that older consumers silently ignore.

`coverage = 0` means complete captured partitions; `coverage = 1` means one bucket; `coverage = 2` means a lake-only snapshot with no captured log ranges. Log ranges do not enumerate every partition in the lake. The engine owns message transport, scheduling and runtime credentials.

## PK correctness and retained data

| Baseline | Read requirement |
| --- | --- |
| `Lake` | Pinned lake snapshot plus its matching log seam. A seam of zero is valid. |
| `KvSnapshot { snapshot_id }` | Specified persisted bucket snapshot plus its matching log seam. |
| `None`, Append table | Start at the captured earliest retained offset. |
| `None`, PK table | Complete log history from offset zero. Truncated history fails with `DataUnavailable`, even if the retained range is empty. |

Without a baseline, retained PK changes cannot recover keys whose last update has expired. Capture prefers a readable lake baseline, then a persisted KV snapshot, then complete logs. For live PK buckets without a lake seam, union planning ignores lake tasks and preserves the captured KV or complete-log fallback; lake-only scans still use the selected lake snapshot. Planning preserves the KV snapshot ID and seam in a bucket task, including when the log tail is empty. Boundary capture preserves merge-engine metadata. The default PK reader also accepts Fluss `first_row`, `versioned`, and `aggregation` with FULL images. Paimon baseline restrictions are unchanged.

Call `validate_available()` for required ranges after safe pruning. It detects a baseline seam already below the captured retention boundary; execution must also detect later retention or truncation. Missing required data fails the attempt rather than advancing offsets or substituting a newer snapshot. Engines discard partial results before retrying; a fresh context may observe different data and is not guaranteed to recover missing history.

KV capture queries metadata only and does not require the `kv-snapshot` feature or RocksDB. The context holds no lease. With the `fluss-lake/kv-snapshot` feature, the worker opens the specified COMPACTED KV snapshot using the core reader and checks its log seam before merging the bounded tail. If the snapshot has expired, the attempt fails. Engines that need to protect queued tasks must hold a core snapshot lease until download completes. Snapshot leases do not protect the log tail.

## Follow-ups

The captured context stays frozen. The streaming reader tracks later partition assignments and offsets in its checkpoint. Query-filter accepted/remaining negotiation belongs to the adapter layer and is distinct from the exact partition scope.

Tables with `table.datalake.historical-partition.enabled=true` are rejected during boundary capture and import: writes to expired partitions can remain in the shared `__historical__` log before tiering and are missing from ordinary partition ranges and the lake snapshot. Shared historical-log support is tracked in [#5001](https://github.com/apache/fluss/issues/5001). Expired partitions already present in a lake snapshot remain supported when this option is disabled.

## Default planning and lake sources

`table.new_scan().with_lake_source(source).plan().await?` captures bounded inputs and plans tasks. `plan_with_context(&context)` reuses previously captured boundaries. The optional backend and execution capabilities are described below.

Append lake tasks and bucket log tails are independent. PK tasks group a complete lake or KV baseline and log tail by partition and bucket. The source must reconcile lake versions and deletion vectors before returning a PK baseline. Partition and bucket pruning is conservative; execution must apply the exact filter after reconciliation.

`LakePlannerContext` carries the exact partition scope and optional selected bucket to the backend. Sources should prune before expensive planning when supported; returned tasks are also checked against the captured scope. Partition identities use the core Fluss partition encoding. Lake filters may include mutable PK columns, provided the backend preserves its current-view merge/deletion semantics; the complete Fluss tail is folded before final exact filtering.

Engines own scheduling and transport. `split.descriptor()` exports immutable source inputs, and `scan.import_splits(&boundary, &descriptors).await?` restores assigned tasks without replanning. The worker must rebuild the planning filter. Import and execution compare its exact bound predicate with the digest on the task. Replan descriptors created before the digest was recorded. The adapter still supplies the projection, read mode and credentials. Expired lake-only partitions remain discoverable through the pinned snapshot.

## Paimon backend

Enable the `paimon` feature to plan and read pinned Paimon snapshots. The backend owns Paimon version merging, deletion vectors and portable task payloads; a PK baseline returns at most one row per full key. Parquet reads are covered by integration tests; other Paimon file formats have not been validated for UnionRead. Paimon 0.5 and Fluss share Arrow 59. The `fluss-lake` crate requires Rust 1.95; the core client MSRV is unchanged.

The data snapshot stays pinned while output uses the captured Fluss schema. Newly appended nullable columns missing from the snapshot are filled with nulls. This follows Fluss tiering's append-only schema evolution; cross-schema renames and drops are rejected. Paimon and Fluss column IDs belong to separate namespaces.

Fluss evaluates binary range comparisons and timestamp predicates that Paimon cannot represent exactly. Binary equality can still be pushed down. A shared source reuses its catalog and keeps the last few pinned snapshots open; it rejects tables whose properties resolve to a different Paimon catalog. Concurrent tasks for one snapshot share a single open, different snapshots open in parallel, and active streams keep their table after it is evicted.

`PaimonLakeSource::with_baseline_reader` permits replacing baseline reading while retaining Paimon planning. A replacement must preserve the pinned snapshot, file/deletion-vector association and requested PK current-view semantics. UnionRead does not support tables with `query-auth.enabled=true`; the Fluss log tail cannot enforce Paimon row filters or column masks. Primary-key UnionRead also rejects Paimon tables that keep something other than the last write of a key: `sequence.field`, or `ignore-delete=true` while the Fluss table applies deletes.

Paimon task payloads use Paimon's versioned SplitSerializer binary format. Task payloads preserve Paimon's native file paths, including `data-file.external-paths`. They must come from a trusted planner; workers use runtime storage credentials to access those locations. Snapshot, partition and bucket identities are checked when tasks are opened.

Partition scope is passed to Paimon before planning. Paimon 0.5 does not expose a public bucket filter, so selected-bucket planning still scans the selected partitions' manifests and filters the resulting tasks by bucket.

For a PK bucket with multiple independent Paimon splits, pass `("paimon_read_parallelism", "4")` in the overrides to `with_catalog_properties` to run up to four split readers per bucket. The default is one. This applies to bounded reads and streaming bootstrap. Batches may arrive out of split order, but each bucket still replays its log tail once. A single split cannot use extra workers, even if it contains multiple files.

Fluss S3/OSS data requests use rustls and return the stored object bytes without HTTP decompression, independently of reqwest features enabled by Paimon. Paimon 0.5 still enables native TLS, so the combined build retains OpenSSL on Linux. OpenDAL's credential providers use a separate internal HTTP client; their TLS selection also requires an upstream fix.

## Iceberg backend

Enable the `iceberg` feature to plan and read pinned Iceberg snapshots of append-only tables through [iceberg-rust](https://github.com/apache/iceberg-rust). It supports REST catalogs and Parquet files on S3-compatible storage. Primary-key tables, other catalogs, server-side scan planning, encrypted files and other file formats are rejected.

A plan reads exactly the snapshot of the context, with that snapshot's schema, whatever tiering commits meanwhile. A snapshot that has expired fails the query. Each data file is one task that any worker can read alone, and tasks of a table that Fluss created keep their Fluss partition and bucket. A file of a table without the Fluss bucket transform has no bucket, so a scan of selected buckets rejects it. Delete files that belong to the snapshot are applied.

The catalog and storage options of the Fluss server come with the table, except for credentials. Pass those with `FlussLakeTable::with_catalog_properties`, for example `s3.access-key-id` and `s3.secret-access-key`, unless the catalog returns them in the configuration of the table. Prefix-scoped `storage-credentials` of a REST response are not used. The same map overrides options such as `uri` and `s3.endpoint` when the client reaches them at other addresses. Task payloads contain file locations but no credentials, and must come from a trusted planner.

Filters prune partitions, buckets and files, and Fluss applies the exact filter to the rows that are read. Filters are not passed to the Parquet reader, because iceberg-rust 0.11 can drop matching rows inside a file, for example ones that match a string or timestamp filter ([#3617](https://github.com/apache/iceberg-rust/issues/3617), [#3618](https://github.com/apache/iceberg-rust/issues/3618)). Comparisons that Iceberg evaluates differently, such as those on floating point columns, do not prune.

iceberg-rust 0.11 uses Arrow 58. Batches cross to the Arrow version of Fluss through the Arrow C Data Interface, which shares the buffers instead of copying them. Types that the two formats represent differently, such as `TINYINT`, `CHAR` and `BINARY`, are converted afterwards.

## Bounded execution

Create one reader per execution attempt with `scan.new_reader()`. The reader and its clones share the initial table identity lookup and lake source across splits. Create a fresh reader on retry. `read_split(split)` synchronously returns a lazy stream; polling starts I/O. `read_splits(splits)` reads tasks sequentially. Engines control parallelism by scheduling separate streams. Dropping a stream cancels pending work; after an error, discard partial results before retrying the query.

The reader applies the exact filter before removing hidden columns and sizing output batches. Append tasks retain their fixed stop offsets. Lake-only reads use the source's baseline semantics. For a PK table, each bucket's unfiltered changelog tail is folded before the pinned baseline is reconciled. Filtering and output projection happen on the resulting current view. Use `reader.with_memory_budget(...)` to bound retained PK state across tasks; exhaustion fails the attempt without spilling.

Without the `kv-snapshot` feature the reader rejects KV tasks before reading. An empty log tail still returns the snapshot rows.

## Snapshot followed by a live changelog

For an Append table, the bootstrap emits the captured lake and log rows. For a FULL PK table, it emits the reconciled current view. Once all assigned splits finish, the stream emits a single marker and follows each selected bucket from its exclusive stop offset. Writes during bootstrap are picked up from the log, in order within each bucket. Without a filter, PK changes retain the source change types.

```rust,no_run
# use fluss_lake::FlussLakeTable;
# use futures::TryStreamExt;
# async fn import(table: &FlussLakeTable) -> std::result::Result<(), Box<dyn std::error::Error>> {
let context = table.capture_read_context().await?;
let scan = table.new_scan().new_stream();
let mut events = scan.start(&context).await?;
while let Some(event) = events.try_next().await? {
    use fluss_lake::UnionReadEvent::*;
    match event {
        Snapshot { task, batch } => { /* stage rows by task */ }
        SnapshotTaskFinished(task) => { /* persist token with staged rows */ }
        SchemaChanged { captured, observed } => { /* output schema stays fixed */ }
        SnapshotFinished(next) => { /* commit staged rows and offsets together */ }
        Changes { batches, next_offsets } => { /* apply ALL batches and commit their offsets together */ }
        BucketSnapshot { bucket, batch } => { /* stage this new bucket's baseline */ }
        BucketReady { bucket, next_offset } => { /* publish its staging and checkpoint this offset */ }
        PartitionsDropped(positions) => { /* remove these bucket IDs from the checkpoint */ }
        _ => return Err("unknown stream event".into()),
    }
}
# Ok(()) }
```

Bootstrap reads up to two splits concurrently by default. Set `with_bootstrap_concurrency` to limit active splits per reader (one for sequential execution); snapshot batches may interleave across tasks. All tasks share the configured PK overlay memory budget. Queued KV baselines are leased before emitting snapshot rows. Holding a frozen context alone does not protect any input.

| Failure or restart point | Recovery |
| --- | --- |
| Before committing `SnapshotFinished` | Discard unfinished task output. Pass tokens durably staged with their rows to `resume_bootstrap`, or discard all staging and `start` again with the original context. If replanning changed the tasks, old task tokens are rejected. |
| Transient failure after committing the bootstrap | Restore the original context, projection and filter. Call `resume` with the last checkpoint committed with the sink, including advances from filtered batches. |
| Bootstrap PK overlay exceeded its memory budget | Increase the shared budget or reduce bootstrap concurrency, then retry unfinished tasks from the original context. |
| Required snapshot or next log offset expired | The old read cannot be continued. Rebuilding a current view requires a fresh boundary and replacement of the old sink view. Missing change history cannot be recovered by skipping to the earliest retained offset. |
| Context, table identity or query changed | Restore the original inputs if the change was accidental. A different table or view requires a new bootstrap. |

The sink persists checkpoints (for example with serde JSON) atomically with its output. `Changes.next_offsets` covers only buckets that advanced: merge those entries into the last checkpoint, keeping all other positions. A schema notification reports a newer write schema observed in a delivered source batch, even if local filtering removes its rows. It carries no offsets and does not change the output schema. DDL alone is not a notification; after resume a version may be reported again.

By default, a worker follows only its assigned buckets. An empty fixed assignment ends after bootstrap. For a whole partitioned table or a partition predicate, use one discoverer per subscription:

```rust,no_run
# use fluss_lake::{FlussLakeTable, Result};
# async fn start(table: &FlussLakeTable) -> Result<()> {
let context = table.capture_read_context().await?;
let reader = table.new_scan().new_stream()
    .with_partition_discovery(std::time::Duration::from_secs(60));
let events = reader.start(&context).await?;
# Ok(()) }
```

After the initial `SnapshotFinished`, polling the stream checks for matching partitions immediately and then at the chosen interval, even when no buckets are assigned. Already assigned buckets keep streaming while discovery retries. A retriable error while capturing a new partition's read boundary defers only that partition. If a shared preparation step such as acquiring the KV snapshot lease fails with a retriable error, the reader retries the round before emitting any events for its new buckets. A distributed engine that already assigns buckets should leave discovery disabled. The original context, output schema, filter and projection stay fixed.

| Newly discovered bucket | First output and log start |
| --- | --- |
| Append | `BucketReady` with the earliest **retained** offset, followed by the log from that offset. Older, expired records are unavailable. |
| FULL PK, readable KV snapshot (`kv-snapshot` feature) | Stage `BucketSnapshot` batches, then publish those rows and the snapshot's log offset together on `BucketReady`. Changes begin at that offset. |
| FULL PK, no usable KV reader or no snapshot selected | With a complete log, `BucketReady` starts at zero. If the prefix is missing the read fails. A selected snapshot that expires or no longer joins its retained tail also fails. |

If interrupted before `BucketReady` is committed, discard that bucket's staging and resume the last checkpoint; discovery initializes it again. Already committed buckets resume at their stored offsets, even if the polling interval changes. Resume with the same discovery mode. A same-name replacement is a new partition ID and cannot inherit the old cursor. A partition created and deleted entirely between listings cannot be discovered.

Both phases return exactly the requested columns in order. Predicate-only columns are internal. A keyed sink should request its key columns explicitly. Each change batch contains the visible Arrow rows and, for PK tables, one source change type per row. FULL evaluates the predicate on each change image, so an update leaving the result retracts its matching old row. Streaming PK WAL is not supported.

Follow uses the same partition and bucket pruning as bootstrap. When a captured partition is confirmed deleted, the reader reports its last consumed position (not a final log offset) and continues with the remaining IDs. On resume, missing checkpoint buckets are accepted only if the original partition no longer exists. Table replacement and loss of required log offsets still fail the read.
