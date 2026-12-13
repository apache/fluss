---
sidebar_position: 4
---
# Error Handling

All C++ client operations return a `fluss::Result` struct instead of throwing exceptions. This gives you explicit control over error handling.

## The `Result` Struct

```cpp
#include "fluss.hpp"

// All operations return fluss::Result
fluss::Result result = admin.CreateTable(path, descriptor);
if (!result.Ok()) {
    std::cerr << "Error code: " << result.error_code << std::endl;
    std::cerr << "Error message: " << result.error_message << std::endl;
}
```

| Field / Method   | Type          | Description                               |
|------------------|---------------|-------------------------------------------|
| `error_code`     | `int32_t`     | 0 for success, non-zero for errors        |
| `error_message`  | `std::string` | Human-readable error description          |
| `Ok()`           | `bool`        | Returns `true` if the operation succeeded |

## Handling Errors

Check the `Result` after each operation and decide how to respond, e.g. log and continue, retry, or abort:

```cpp
fluss::Connection conn;
fluss::Result result = fluss::Connection::Create(config, conn);
if (!result.Ok()) {
    // Log, retry, or propagate the error as appropriate
    std::cerr << "Connection failed (code " << result.error_code
              << "): " << result.error_message << std::endl;
    return 1;
}
```

## Recovering a consumer group from an expired log position

When a group has no saved offset for a bucket, `SubscribeFromCommitted` defaults to the earliest available record. A saved offset that points to deleted data is different: if the group saved 1 and the log now starts at 4, `Poll()` returns an out-of-range error. The scanner stays open. Polling again or restarting from the same saved offset does not advance that bucket.

1. Log the group ID, `Result::error_code` and `error_message`. On this fetch path, C++ currently returns `ErrorCode::CLIENT_ERROR` (-2); the message includes the requested offset. Other errors also use -2, so do not reset offsets based on that code alone.
2. For the assigned buckets, use `Admin::GetConsumerOffsets` to read the saved next offsets. Compare each with `Admin::ListOffsets` using `OffsetSpec::Earliest()` and `Latest()`; for partitioned tables use `ListPartitionOffsets` with the partition name. A saved offset below the earliest confirms a retention gap. An offset equal to the end is valid: the reader is caught up.
3. If every record is required, pause consumption and backfill the missing range before resuming. If the application can skip the expired records, reposition just the affected bucket on the existing single-table scanner:

   ```cpp
   // bucket is the fluss::TableBucket whose saved offset is below the log start.
   auto status = bucket.partition_id
       ? scanner.SubscribePartitionBuckets(*bucket.partition_id, bucket.bucket_id, fluss::EARLIEST_OFFSET)
       : scanner.Subscribe(bucket.bucket_id, fluss::EARLIEST_OFFSET);
   if (!status.Ok()) {
       return status;
   }
   ```

   Resume polling and commit the next offset according to the application's normal processing policy. Other buckets keep their positions. Choosing `Latest()` instead also skips records that are still available. Authorization failures require fixing permissions; changing the start offset does not resolve them.

## Connection State Checking

Use `Available()` to verify that a connection or object is valid before using it:

```cpp
fluss::Connection conn;
if (!conn.Available()) {
    // Connection not initialized or already moved
}

fluss::Configuration config;
config.bootstrap_servers = "127.0.0.1:9123";
fluss::Result result = fluss::Connection::Create(config, conn);
if (result.Ok() && conn.Available()) {
    // Connection is ready to use
}
```

## Error Codes

Server-side errors carry a specific error code (>0 or -1). Client-side errors (connection failures, type mismatches, etc.) use `ErrorCode::CLIENT_ERROR` (-2). Use `fluss::ErrorCode` to match on specific codes:

```cpp
fluss::Result result = admin.DropTable(table_path);
if (!result.Ok()) {
    if (result.error_code == fluss::ErrorCode::TABLE_NOT_EXIST) {
        std::cerr << "Table does not exist" << std::endl;
    } else if (result.error_code == fluss::ErrorCode::PARTITION_NOT_EXISTS) {
        std::cerr << "Partition does not exist" << std::endl;
    } else if (result.error_code == fluss::ErrorCode::CLIENT_ERROR) {
        std::cerr << "Client-side error: " << result.error_message << std::endl;
    } else {
        std::cerr << "Server error (code " << result.error_code
                  << "): " << result.error_message << std::endl;
    }
}
```

### Common Error Codes

| Constant                                      | Code | Description                         |
|-----------------------------------------------|------|-------------------------------------|
| `ErrorCode::CLIENT_ERROR`                     | -2   | Client-side error (not from server) |
| `ErrorCode::UNKNOWN_SERVER_ERROR`             | -1   | Unexpected server error             |
| `ErrorCode::NETWORK_EXCEPTION`                | 1    | Server disconnected before response |
| `ErrorCode::DATABASE_NOT_EXIST`               | 4    | Database does not exist             |
| `ErrorCode::DATABASE_ALREADY_EXIST`           | 6    | Database already exists             |
| `ErrorCode::TABLE_NOT_EXIST`                  | 7    | Table does not exist                |
| `ErrorCode::TABLE_ALREADY_EXIST`              | 8    | Table already exists                |
| `ErrorCode::INVALID_TABLE_EXCEPTION`          | 15   | Invalid table operation             |
| `ErrorCode::REQUEST_TIME_OUT`                 | 25   | Request timed out                   |
| `ErrorCode::PARTITION_NOT_EXISTS`             | 36   | Partition does not exist            |
| `ErrorCode::PARTITION_ALREADY_EXISTS`         | 42   | Partition already exists            |
| `ErrorCode::PARTITION_SPEC_INVALID_EXCEPTION` | 43   | Invalid partition spec              |
| `ErrorCode::LEADER_NOT_AVAILABLE_EXCEPTION`   | 44   | No leader available for bucket      |
| `ErrorCode::AUTHENTICATE_EXCEPTION`           | 46   | Authentication failed (bad credentials) |

See `fluss::ErrorCode` in `fluss.hpp` for the full list of named constants.

## Retry Logic

Some errors are transient, where the server may be temporarily unavailable, mid-election, or under load. `IsRetriable()` can be used for deciding to to retry an operation rather than treating the error as permanent.

`ErrorCode::IsRetriable(int32_t code)` is a static helper available directly on the error code:

```cpp
fluss::Result result = writer.Append(row);
if (!result.Ok()) {
    if (result.IsRetriable()) {
        // Transient failure — safe to retry 
    } else {
        // Permanent failure — log and abort
        std::cerr << "Fatal error (code " << result.error_code
                  << "): " << result.error_message << std::endl;
    }
}
```

`Result::IsRetriable()` delegates to `ErrorCode::IsRetriable()`, so you can also call it directly on the code:

```cpp
if (fluss::ErrorCode::IsRetriable(result.error_code)) {
    // retry
}
```

### Retriable Error Codes

| Constant                                                    | Code | Reason                                    |
|-------------------------------------------------------------|------|-------------------------------------------|
| `ErrorCode::NETWORK_EXCEPTION`                          | 1    | Server disconnected                       |
| `ErrorCode::CORRUPT_MESSAGE`                            | 3    | CRC or size error                         |
| `ErrorCode::SCHEMA_NOT_EXIST`                           | 9    | Schema may not exist                      |
| `ErrorCode::LOG_STORAGE_EXCEPTION`                      | 10   | Transient log storage error               |
| `ErrorCode::KV_STORAGE_EXCEPTION`                       | 11   | Transient KV storage error                |
| `ErrorCode::NOT_LEADER_OR_FOLLOWER`                     | 12   | Leader election in progress               |
| `ErrorCode::CORRUPT_RECORD_EXCEPTION`                   | 14   | Corrupt record                            |
| `ErrorCode::UNKNOWN_TABLE_OR_BUCKET_EXCEPTION`          | 21   | Metadata not yet available                |
| `ErrorCode::REQUEST_TIME_OUT`                           | 25   | Request timed out                         |
| `ErrorCode::STORAGE_EXCEPTION`                          | 26   | Transient storage error                   |
| `ErrorCode::NOT_ENOUGH_REPLICAS_AFTER_APPEND_EXCEPTION` | 28   | Wrote to server but with low ISR size     |
| `ErrorCode::NOT_ENOUGH_REPLICAS_EXCEPTION`              | 29   | Low ISR size at write time                |
| `ErrorCode::LEADER_NOT_AVAILABLE_EXCEPTION`             | 44   | No leader available for bucket            |
| `ErrorCode::NOT_COORDINATOR_LEADER_EXCEPTION`           | 65   | Coordinator is not the leader             |
| `ErrorCode::DISK_WRITE_LOCKED`                          | 70   | Data disk reached the write limit         |
| `ErrorCode::STORAGE_BACKPRESSURE_EXCEPTION`             | 72   | KV storage engine backpressure            |
| `ErrorCode::HISTORICAL_PARTITION_THROTTLED`             | 73   | Too many historical partition requests    |

Client-side errors (`ErrorCode::CLIENT_ERROR`, code -2) always return `false` from `IsRetriable()`.

## Common Error Scenarios

### Connection Refused

The cluster is not running or the address is incorrect:

```cpp
fluss::Configuration config;
config.bootstrap_servers = "127.0.0.1:9123";
fluss::Connection conn;
fluss::Result result = fluss::Connection::Create(config, conn);
if (!result.Ok()) {
    // "Connection refused" or timeout error
    std::cerr << "Cannot connect to cluster: " << result.error_message << std::endl;
}
```

### Table Not Found

Attempting to access a table that does not exist:

```cpp
fluss::Table table;
fluss::Result result = conn.GetTable(fluss::TablePath("fluss", "nonexistent"), table);
if (!result.Ok()) {
    if (result.error_code == fluss::ErrorCode::TABLE_NOT_EXIST) {
        std::cerr << "Table not found" << std::endl;
    }
}
```

### Partition Not Found

With `writer_dynamic_create_partition_enabled` set to `false`, a write to a partition that doesn't exist fails (except expired partitions on tables with `table.datalake.historical-partition.enabled = true`, which route to `__historical__`). `PARTITION_NOT_EXISTS` is also returned when a partition retires while writes to it are already sent or in flight, or when the `__historical__` target itself does not exist:

```cpp
auto row = table.NewRow();
row.Set("user_id", 1);
row.Set("region", "US");
row.Set("score", static_cast<int64_t>(100));
fluss::WriteResult wr;
fluss::Result result = writer.Upsert(row, wr);
if (result.Ok()) {
    result = wr.Wait();
}
if (!result.Ok() && result.error_code == fluss::ErrorCode::PARTITION_NOT_EXISTS) {
    std::cerr << "Partition not found, create partitions before writing" << std::endl;
}
```

### Authentication Failed

SASL credentials are incorrect or the user does not exist:

```cpp
fluss::Configuration config;
config.bootstrap_servers = "127.0.0.1:9123";
config.security_protocol = "sasl";
config.security_sasl_username = "admin";
config.security_sasl_password = "wrong-password";

fluss::Connection conn;
fluss::Result result = fluss::Connection::Create(config, conn);
if (!result.Ok()) {
    if (result.error_code == fluss::ErrorCode::AUTHENTICATE_EXCEPTION) {
        std::cerr << "Authentication failed: " << result.error_message << std::endl;
    }
}
```

### Schema Mismatch

Using incorrect types or column indices when writing:

```cpp
fluss::GenericRow row;
// Setting wrong type for a column will result in an error
// when the row is sent to the server
row.SetString(0, "not_an_integer");  // Column 0 expects Int
fluss::Result result = writer.Append(row);
if (!result.Ok()) {
    std::cerr << "Schema mismatch: " << result.error_message << std::endl;
}
```

## Best Practices

1. **Always check `Result`**: Never ignore the return value of operations that return `Result`.
2. **Handle errors gracefully**: Log errors and retry or fail gracefully rather than crashing.
3. **Verify connection state**: Use `Available()` to check connection validity before operations.
4. **Create partitions before writing when dynamic creation is off**: With `writer_dynamic_create_partition_enabled` set to `false`, writes to a partition that doesn't exist fail with `PARTITION_NOT_EXISTS` (except expired partitions on tables with `table.datalake.historical-partition.enabled = true`, which route to `__historical__`).
