---
sidebar_position: 6
---

# Upgrade Notes

## Changes since `fluss-rs` 1.0.0

VARIANT support adds `DataType::Variant`, `Datum::Variant`,
`InnerFieldGetter::Variant`, `InnerValueWriter::Variant` and
`LogFormat::COMPACTED`. Update exhaustive matches before recompiling.
Code constructing `Config` with every field listed must also specify the new
`writer_variant_shredding_*` fields or use `..Config::default()`.
Upgrade readers before adding a VARIANT column, even if a reader projects
only older columns. Automatic shredding is disabled by default.

The public `fluss::error::Error` enum has gained variants since `fluss-rs` 1.0.0.
The new variants break exhaustive matches, a compatibility change that requires a major
version bump under Semantic Versioning.

- `Error::LookupClosed` reports lookups rejected during client shutdown or still pending
  when the close times out. Add a match arm for this variant in exhaustive error handlers.
- `Error::LogDecodeError` reports log batch decode failures previously returned as
  `Error::UnexpectedError`. Update scan error handlers to match `LogDecodeError` and use
  its bucket, failure offset and optional verified resume offset.
  See [Undecodable Log Batch](error-handling.md#undecodable-log-batch).
