---
sidebar_position: 1
---
# Example

Use the [Rust client and Tokio](../installation.md) with a running Fluss cluster.
This example creates a single-bucket log table in the `fluss` database. Choose a fresh
table name each time so the first poll reads only this run's data.

```rust
use fluss::client::{EARLIEST_OFFSET, FlussConnection};
use fluss::config::Config;
use fluss::error::Result;
use fluss::metadata::{DataTypes, Schema, TableDescriptor, TablePath};
use fluss::row::{DataGetters, GenericRow};
use std::time::Duration;

#[tokio::main]
async fn main() -> Result<()> {
    // Connect
    let mut config = Config::default();
    config.bootstrap_servers = "127.0.0.1:9123".to_string();
    let conn = FlussConnection::new(config).await?;
    let admin = conn.get_admin()?;

    // Create a log table
    let table_path = TablePath::new("fluss", "quickstart_rust");
    let descriptor = TableDescriptor::builder()
        .schema(
            Schema::builder()
                .column("id", DataTypes::int())
                .column("name", DataTypes::string())
                .build()?,
        )
        .distributed_by(Some(1), vec![])
        .build()?;
    admin.create_table(&table_path, &descriptor, false).await?;

    // Write
    let table = conn.get_table(&table_path).await?;
    let writer = table.new_append()?.create_writer()?;
    let mut row = GenericRow::new(2);
    row.set_field(0, 1);
    row.set_field(1, "hello");
    writer.append(&row)?.await?;

    // Read
    let scanner = table.new_scan().create_log_scanner()?;
    scanner.subscribe(0, EARLIEST_OFFSET).await?;
    let records = scanner.poll(Duration::from_secs(5)).await?;
    for record in records {
        let row = record.row();
        println!("id={}, name={}", row.get_int(0)?, row.get_string(1)?);
    }

    conn.close(Duration::from_secs(5)).await
}
```

The first `?` checks submission. Awaiting the returned future checks the write outcome.
For multiple buckets and continuous reads, see [Log Tables](./log-tables.md) and
[Consumer offsets](../api-reference.md#consumer-offsets).
