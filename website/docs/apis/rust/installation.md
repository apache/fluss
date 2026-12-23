---
sidebar_position: 1
---
# Installation

The Fluss Rust client is published to [crates.io](https://crates.io/crates/fluss-rs) as `fluss-rs`. The crate's library name is `fluss`, so you import it with `use fluss::...`.

```toml
[dependencies]
fluss-rs = "1.0.0"
tokio = { version = "1", features = ["full"] }
```

## Feature Flags

In-memory and local filesystem storage are enabled by default. To read remote data,
replace the `fluss-rs` dependency above with **one** entry that enables the needed backends:

```toml
fluss-rs = { version = "1.0.0", features = ["storage-s3", "storage-oss"] }
```

Use `storage-s3` for Amazon S3, `storage-oss` for Alibaba Cloud OSS, or `storage-all` for
all storage backends.

## Git or Path Dependency

For features documented in **Next** but not yet released, replace the registry dependency
with the Git dependency below. To test local changes, use the commented alternative instead.

```toml
[dependencies]
fluss-rs = { git = "https://github.com/apache/fluss.git", branch = "main" }
# fluss-rs = { path = "/path/to/fluss/fluss-rust/crates/fluss" }
tokio = { version = "1", features = ["full"] }
```

## Building from Source

With Rust installed via rustup, run:

```bash
git clone https://github.com/apache/fluss.git
cd fluss/fluss-rust
cargo build --locked -p fluss-rs
```

Try the [write and read example](./example/index.md).
