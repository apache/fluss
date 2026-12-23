---
sidebar_position: 1
---
# Example

After [building the SDK](../installation.md), run this example against a local cluster.
It creates a single-bucket log table in the `fluss` database. Use a fresh table name on
each run so you only read the record written here.

```cpp
#include <iostream>
#include <stdexcept>
#include "fluss.hpp"

void Check(const fluss::Result& result) {
    if (!result.Ok()) {
        throw std::runtime_error(result.error_message);
    }
}

int main() {
    // Connect
    fluss::Configuration config;
    config.bootstrap_servers = "127.0.0.1:9123";

    fluss::Connection conn;
    Check(fluss::Connection::Create(config, conn));

    fluss::Admin admin;
    Check(conn.GetAdmin(admin));

    // Create a log table
    fluss::TablePath table_path("fluss", "quickstart_cpp");
    auto schema = fluss::Schema::NewBuilder()
        .AddColumn("id", fluss::DataType::Int())
        .AddColumn("name", fluss::DataType::String())
        .Build();
    auto descriptor = fluss::TableDescriptor::NewBuilder()
        .SetSchema(schema)
        .SetBucketCount(1)
        .Build();
    Check(admin.CreateTable(table_path, descriptor, false));

    // Write
    fluss::Table table;
    Check(conn.GetTable(table_path, table));

    fluss::AppendWriter writer;
    Check(table.NewAppend().CreateWriter(writer));

    fluss::GenericRow row;
    row.SetInt32(0, 1);
    row.SetString(1, "hello");
    fluss::WriteResult pending;
    Check(writer.Append(row, pending));
    Check(pending.Wait());

    // Read
    fluss::LogScanner scanner;
    Check(table.NewScan().CreateLogScanner(scanner));
    Check(scanner.Subscribe(0, fluss::EARLIEST_OFFSET));
    fluss::ScanRecords records;
    Check(scanner.Poll(5000, records));
    for (const auto& rec : records) {
        std::cout << "id=" << rec.row.GetInt32(0)
                  << ", name=" << rec.row.GetString(1) << std::endl;
    }

    Check(scanner.Close());
    return 0;
}
```

`Append` checks submission and `Wait` checks the final write result. For many writes,
use [callbacks](../api-reference.md#writecallback) to avoid waiting after each row.
A poll can time out without returning a record. See [Consuming with Consumer Groups](./log-tables.md#consuming-with-consumer-groups)
for a loop that resumes after a restart.
