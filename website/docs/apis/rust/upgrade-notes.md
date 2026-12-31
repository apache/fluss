---
sidebar_position: 6
---

# Upgrade Notes

## Changes since `fluss-rs` 1.0.0

[VARIANT support](data-types.md#variant) adds `DataType::Variant`, `Datum::Variant`,
`InnerFieldGetter::Variant` and `InnerValueWriter::Variant`.
Add match arms for these variants to exhaustive matches.
Upgrade all readers before adding a `VARIANT` column to an Arrow table, even
if they project only existing columns.

The public `fluss::error::Error` enum has gained variants since `fluss-rs` 1.0.0.
The new variants break exhaustive matches, a compatibility change that requires a major
version bump under Semantic Versioning.

- `Error::LookupClosed` reports lookups rejected during client shutdown or still pending
  when the close times out. Add a match arm for this variant in exhaustive error handlers.
- `Error::LogDecodeError` reports log batch decode failures previously returned as
  `Error::UnexpectedError`. Update scan error handlers to match `LogDecodeError` and use
  its bucket, failure offset and optional verified resume offset.
  See [Undecodable Log Batch](error-handling.md#undecodable-log-batch).

`FlussArrayWriter::write_decimal` now returns a `Result`. It rescales the value to the scale
of the element type and returns an error if the value has too many digits. Handle the result
with `?`.
