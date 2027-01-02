/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */

#pragma once

#include <array>
#include <chrono>
#include <cstdint>
#include <functional>
#include <future>
#include <limits>
#include <memory>
#include <optional>
#include <stdexcept>
#include <string>
#include <string_view>
#include <type_traits>
#include <unordered_map>
#include <utility>
#include <variant>
#include <vector>

// Forward declare Arrow classes to avoid including heavy Arrow headers in header
namespace arrow {
class RecordBatch;
class Schema;
class DataType;
}

namespace fluss {

namespace ffi {
struct Connection;
struct Admin;
struct Table;
struct AppendWriter;
struct WriteResult;
struct UnionReader;
class WriteCallback;
class WriteCallbackCapacity;
struct LogScanner;
struct RecordBatchLogReader;
struct BatchScanner;
struct UpsertWriter;
struct Lookuper;
struct PrefixLookuper;
struct PendingLookup;
struct PendingPrefixLookup;
struct LookupCompletion;
struct PrefixLookupCompletion;
struct ScanResultInner;
struct GenericRowInner;
struct LookupResultInner;
struct PrefixLookupResultInner;
struct ArrayWriterInner;
struct MapWriterInner;
struct ValueInner;
enum class FfiPredicateLiteralType : int32_t;
enum class FfiPredicateLeafFunction : int32_t;
}  // namespace ffi

/// Named constants for Fluss API error codes.
///
/// Server API errors have error_code > 0 or == -1.
/// Client-side errors have error_code == CLIENT_ERROR (-2), except for
/// admission failures reported as QUEUE_FULL (-3).
/// These constants match the Rust core FlussError enum and are stable across protocol versions.
/// New server error codes work automatically (error_code is a raw int, not a closed enum) —
/// these constants are convenience names, not an exhaustive list.
struct ErrorCode {
    /// Client-side error (not from server API protocol). Check error_message for details.
    static constexpr int CLIENT_ERROR = -2;
    /// The client-side asynchronous lookup capacity is full.
    static constexpr int QUEUE_FULL = -3;
    /// No error.
    static constexpr int NONE = 0;
    /// The server experienced an unexpected error when processing the request.
    static constexpr int UNKNOWN_SERVER_ERROR = -1;
    /// The server disconnected before a response was received.
    static constexpr int NETWORK_EXCEPTION = 1;
    /// The version of API is not supported.
    static constexpr int UNSUPPORTED_VERSION = 2;
    /// This message has failed its CRC checksum, exceeds the valid size, or is otherwise corrupt.
    static constexpr int CORRUPT_MESSAGE = 3;
    /// The database does not exist.
    static constexpr int DATABASE_NOT_EXIST = 4;
    /// The database is not empty.
    static constexpr int DATABASE_NOT_EMPTY = 5;
    /// The database already exists.
    static constexpr int DATABASE_ALREADY_EXIST = 6;
    /// The table does not exist.
    static constexpr int TABLE_NOT_EXIST = 7;
    /// The table already exists.
    static constexpr int TABLE_ALREADY_EXIST = 8;
    /// The schema does not exist.
    static constexpr int SCHEMA_NOT_EXIST = 9;
    /// Exception occurred while storing data for log in server.
    static constexpr int LOG_STORAGE_EXCEPTION = 10;
    /// Exception occurred while storing data for kv in server.
    static constexpr int KV_STORAGE_EXCEPTION = 11;
    /// Not leader or follower.
    static constexpr int NOT_LEADER_OR_FOLLOWER = 12;
    /// The record is too large.
    static constexpr int RECORD_TOO_LARGE_EXCEPTION = 13;
    /// The record is corrupt.
    static constexpr int CORRUPT_RECORD_EXCEPTION = 14;
    /// The client has attempted to perform an operation on an invalid table.
    static constexpr int INVALID_TABLE_EXCEPTION = 15;
    /// The client has attempted to perform an operation on an invalid database.
    static constexpr int INVALID_DATABASE_EXCEPTION = 16;
    /// The replication factor is larger than the number of available tablet servers.
    static constexpr int INVALID_REPLICATION_FACTOR = 17;
    /// Produce request specified an invalid value for required acks.
    static constexpr int INVALID_REQUIRED_ACKS = 18;
    /// The log offset is out of range.
    static constexpr int LOG_OFFSET_OUT_OF_RANGE_EXCEPTION = 19;
    /// The table is not a primary key table.
    static constexpr int NON_PRIMARY_KEY_TABLE_EXCEPTION = 20;
    /// The table or bucket does not exist.
    static constexpr int UNKNOWN_TABLE_OR_BUCKET_EXCEPTION = 21;
    /// The update version is invalid.
    static constexpr int INVALID_UPDATE_VERSION_EXCEPTION = 22;
    /// The coordinator is invalid.
    static constexpr int INVALID_COORDINATOR_EXCEPTION = 23;
    /// The leader epoch is invalid.
    static constexpr int FENCED_LEADER_EPOCH_EXCEPTION = 24;
    /// The request timed out.
    static constexpr int REQUEST_TIME_OUT = 25;
    /// The general storage exception.
    static constexpr int STORAGE_EXCEPTION = 26;
    /// The server did not attempt to execute this operation.
    static constexpr int OPERATION_NOT_ATTEMPTED_EXCEPTION = 27;
    /// Records are written to the server already, but to fewer in-sync replicas than required.
    static constexpr int NOT_ENOUGH_REPLICAS_AFTER_APPEND_EXCEPTION = 28;
    /// Messages are rejected since there are fewer in-sync replicas than required.
    static constexpr int NOT_ENOUGH_REPLICAS_EXCEPTION = 29;
    /// Get file access security token exception.
    static constexpr int SECURITY_TOKEN_EXCEPTION = 30;
    /// The tablet server received an out of order sequence batch.
    static constexpr int OUT_OF_ORDER_SEQUENCE_EXCEPTION = 31;
    /// The tablet server received a duplicate sequence batch.
    static constexpr int DUPLICATE_SEQUENCE_EXCEPTION = 32;
    /// The tablet server could not locate the writer metadata.
    static constexpr int UNKNOWN_WRITER_ID_EXCEPTION = 33;
    /// The requested column projection is invalid.
    static constexpr int INVALID_COLUMN_PROJECTION = 34;
    /// The requested target column to write is invalid.
    static constexpr int INVALID_TARGET_COLUMN = 35;
    /// The partition does not exist.
    static constexpr int PARTITION_NOT_EXISTS = 36;
    /// The table is not partitioned.
    static constexpr int TABLE_NOT_PARTITIONED_EXCEPTION = 37;
    /// The timestamp is invalid.
    static constexpr int INVALID_TIMESTAMP_EXCEPTION = 38;
    /// The config is invalid.
    static constexpr int INVALID_CONFIG_EXCEPTION = 39;
    /// The lake storage is not configured.
    static constexpr int LAKE_STORAGE_NOT_CONFIGURED_EXCEPTION = 40;
    /// The kv snapshot does not exist.
    static constexpr int KV_SNAPSHOT_NOT_EXIST = 41;
    /// The partition already exists.
    static constexpr int PARTITION_ALREADY_EXISTS = 42;
    /// The partition spec is invalid.
    static constexpr int PARTITION_SPEC_INVALID_EXCEPTION = 43;
    /// There is no currently available leader for the given partition.
    static constexpr int LEADER_NOT_AVAILABLE_EXCEPTION = 44;
    /// Exceed the maximum number of partitions.
    static constexpr int PARTITION_MAX_NUM_EXCEPTION = 45;
    /// Authentication failed.
    static constexpr int AUTHENTICATE_EXCEPTION = 46;
    /// Security is disabled.
    static constexpr int SECURITY_DISABLED_EXCEPTION = 47;
    /// Authorization failed.
    static constexpr int AUTHORIZATION_EXCEPTION = 48;
    /// Exceed the maximum number of buckets.
    static constexpr int BUCKET_MAX_NUM_EXCEPTION = 49;
    /// The tiering epoch is invalid.
    static constexpr int FENCED_TIERING_EPOCH_EXCEPTION = 50;
    /// Authentication failed with retriable exception.
    static constexpr int RETRIABLE_AUTHENTICATE_EXCEPTION = 51;
    /// The server rack info is invalid.
    static constexpr int INVALID_SERVER_RACK_INFO_EXCEPTION = 52;
    /// The lake snapshot does not exist.
    static constexpr int LAKE_SNAPSHOT_NOT_EXIST = 53;
    /// The lake table already exists.
    static constexpr int LAKE_TABLE_ALREADY_EXIST = 54;
    /// The new ISR contains at least one ineligible replica.
    static constexpr int INELIGIBLE_REPLICA_EXCEPTION = 55;
    /// The alter table is invalid.
    static constexpr int INVALID_ALTER_TABLE_EXCEPTION = 56;
    /// Deletion operations are disabled on this table.
    static constexpr int DELETION_DISABLED_EXCEPTION = 57;
    /// The server does not exist.
    static constexpr int SERVER_NOT_EXIST_EXCEPTION = 58;
    /// The server tag already exists.
    static constexpr int SERVER_TAG_ALREADY_EXIST_EXCEPTION = 59;
    /// The server tag does not exist.
    static constexpr int SERVER_TAG_NOT_EXIST_EXCEPTION = 60;
    /// The rebalance task failed.
    static constexpr int REBALANCE_FAILURE_EXCEPTION = 61;
    /// No rebalance task is in progress.
    static constexpr int NO_REBALANCE_IN_PROGRESS_EXCEPTION = 62;
    /// The client used an invalid producer ID.
    static constexpr int INVALID_PRODUCER_ID_EXCEPTION = 63;
    /// A configuration error occurred.
    static constexpr int CONFIG_EXCEPTION = 64;
    /// The coordinator is not the leader and cannot process the request.
    static constexpr int NOT_COORDINATOR_LEADER_EXCEPTION = 65;
    /// The scanner session expired due to inactivity.
    static constexpr int SCANNER_EXPIRED = 66;
    /// The server does not recognize the scanner id.
    static constexpr int UNKNOWN_SCANNER_ID = 67;
    /// The scan request is invalid.
    static constexpr int INVALID_SCAN_REQUEST = 68;
    /// The per-bucket or per-server scanner session limit has been reached.
    static constexpr int TOO_MANY_SCANNERS = 69;
    /// The tablet server rejected writes because its data disk reached the write-limit ratio.
    static constexpr int DISK_WRITE_LOCKED = 70;
    /// The cluster does not have enough KV leader replica capacity.
    static constexpr int INSUFFICIENT_KV_LEADER_REPLICA_CAPACITY = 71;
    /// The server rejected a write due to storage backpressure.
    static constexpr int STORAGE_BACKPRESSURE_EXCEPTION = 72;
    /// The historical partition request was throttled because too many are in flight.
    static constexpr int HISTORICAL_PARTITION_THROTTLED = 73;
    /// The request's bucket routing is missing or stale; refresh metadata and rebuild it.
    static constexpr int INVALID_BUCKET_ROUTING = 74;
    static constexpr int INVALID_CONSUMER_GROUP_ID = 75;
    static constexpr int CONSUMER_GROUP_OWNER_LOADING = 76;
    static constexpr int CONSUMER_GROUP_OWNER_NOT_AVAILABLE = 77;
    static constexpr int NOT_CONSUMER_GROUP_OWNER = 78;
    static constexpr int CONSUMER_GROUP_ID_NOT_FOUND = 79;
    static constexpr int CONSUMER_OFFSET_METADATA_TOO_LARGE = 80;

    /// Returns true if retrying the request may succeed. Mirrors Java's RetriableException hierarchy.
    static constexpr bool IsRetriable(int32_t code) {
        return code == QUEUE_FULL || code == NETWORK_EXCEPTION || code == CORRUPT_MESSAGE ||
               code == SCHEMA_NOT_EXIST || code == LOG_STORAGE_EXCEPTION ||
               code == KV_STORAGE_EXCEPTION || code == NOT_LEADER_OR_FOLLOWER ||
               code == CORRUPT_RECORD_EXCEPTION ||
               code == UNKNOWN_TABLE_OR_BUCKET_EXCEPTION || code == REQUEST_TIME_OUT ||
               code == STORAGE_EXCEPTION || code == NOT_ENOUGH_REPLICAS_AFTER_APPEND_EXCEPTION ||
               code == NOT_ENOUGH_REPLICAS_EXCEPTION || code == LEADER_NOT_AVAILABLE_EXCEPTION ||
               code == NOT_COORDINATOR_LEADER_EXCEPTION || code == STORAGE_BACKPRESSURE_EXCEPTION ||
               code == DISK_WRITE_LOCKED || code == HISTORICAL_PARTITION_THROTTLED ||
               code == CONSUMER_GROUP_OWNER_LOADING || code == CONSUMER_GROUP_OWNER_NOT_AVAILABLE ||
               code == NOT_CONSUMER_GROUP_OWNER;
    }
};

struct Date {
    int32_t days_since_epoch{0};

    static Date FromDays(int32_t days) { return {days}; }
    static Date FromYMD(int year, int month, int day);

    int Year() const;
    int Month() const;
    int Day() const;
};

struct Time {
    static constexpr int32_t kMillisPerSecond = 1000;
    static constexpr int32_t kMillisPerMinute = 60 * kMillisPerSecond;
    static constexpr int32_t kMillisPerHour = 60 * kMillisPerMinute;

    int32_t millis_since_midnight{0};

    static Time FromMillis(int32_t ms) { return {ms}; }
    static Time FromHMS(int hour, int minute, int second, int millis = 0) {
        return {hour * kMillisPerHour + minute * kMillisPerMinute + second * kMillisPerSecond +
                millis};
    }

    int Hour() const { return millis_since_midnight / kMillisPerHour; }
    int Minute() const { return (millis_since_midnight % kMillisPerHour) / kMillisPerMinute; }
    int Second() const { return (millis_since_midnight % kMillisPerMinute) / kMillisPerSecond; }
    int Millis() const { return millis_since_midnight % kMillisPerSecond; }
};

struct Timestamp {
    static constexpr int32_t kMaxNanoOfMillisecond = 999999;
    static constexpr int64_t kNanosPerMilli = 1000000;

    int64_t epoch_millis{0};
    int32_t nano_of_millisecond{0};

    static Timestamp FromMillis(int64_t ms) { return {ms, 0}; }
    static Timestamp FromMillisNanos(int64_t ms, int32_t nanos) {
        if (nanos < 0) nanos = 0;
        if (nanos > kMaxNanoOfMillisecond) nanos = kMaxNanoOfMillisecond;
        return {ms, nanos};
    }
    static Timestamp FromTimePoint(std::chrono::system_clock::time_point tp) {
        auto duration = tp.time_since_epoch();
        auto ns = std::chrono::duration_cast<std::chrono::nanoseconds>(duration).count();
        auto ms = ns / kNanosPerMilli;
        auto nano_of_ms = static_cast<int32_t>(ns % kNanosPerMilli);
        if (nano_of_ms < 0) {
            nano_of_ms += kNanosPerMilli;
            ms -= 1;
        }
        return {ms, nano_of_ms};
    }
};

/// Scalar literal used by a log-scan predicate.
///
/// Integer literals are coerced to the scanned column's integer type by the
/// Rust client, with range checks. Decimal and timestamp literals use the
/// explicit factories below to preserve their Fluss logical type.
class PredicateLiteral {
   public:
    PredicateLiteral(bool value);
    PredicateLiteral(int32_t value);
    PredicateLiteral(int64_t value);
    template <typename T, std::enable_if_t<std::is_integral_v<std::decay_t<T>> &&
                                               !std::is_same_v<std::decay_t<T>, bool> &&
                                               !std::is_same_v<std::decay_t<T>, int32_t> &&
                                               !std::is_same_v<std::decay_t<T>, int64_t>,
                                           int> = 0>
    PredicateLiteral(T value) : PredicateLiteral(ToInt64(value)) {}
    PredicateLiteral(float value);
    PredicateLiteral(double value);
    PredicateLiteral(const char* value);
    PredicateLiteral(std::string value);
    PredicateLiteral(std::vector<uint8_t> value);
    PredicateLiteral(Date value);
    PredicateLiteral(Time value);

    static PredicateLiteral Null();
    static PredicateLiteral Decimal(std::string value);
    static PredicateLiteral TimestampNtz(Timestamp value);
    static PredicateLiteral TimestampLtz(Timestamp value);

   private:
    explicit PredicateLiteral(ffi::FfiPredicateLiteralType literal_type);

    template <typename T>
    static int64_t ToInt64(T value) {
        using ValueType = std::decay_t<T>;
        static_assert(sizeof(ValueType) <= sizeof(int64_t), "Integer literal is wider than INT64");
        if constexpr (std::is_unsigned_v<ValueType>) {
            if (value >
                static_cast<std::make_unsigned_t<int64_t>>(std::numeric_limits<int64_t>::max())) {
                throw std::out_of_range("Unsigned predicate literal does not fit INT64");
            }
        }
        return static_cast<int64_t>(value);
    }

    ffi::FfiPredicateLiteralType literal_type_;
    bool boolean_value_{false};
    int64_t integer_value_{0};
    double floating_value_{0};
    std::string string_value_;
    std::vector<uint8_t> bytes_value_;
    Timestamp timestamp_value_;

    friend class Predicate;
    friend class TableScan;
};

/// Filter expression for server-side Arrow log RecordBatch pruning.
///
/// Filter pushdown is conservative: a returned RecordBatch may still
/// contain non-matching rows, so callers must evaluate the predicate again.
class Predicate {
   public:
    Predicate(const Predicate&) = default;
    Predicate& operator=(const Predicate&) = default;
    Predicate(Predicate&&) noexcept = default;
    Predicate& operator=(Predicate&&) noexcept = default;

    Predicate And(Predicate other) const;
    Predicate Or(Predicate other) const;

   private:
    struct Node;

    explicit Predicate(std::shared_ptr<const Node> root);

    std::shared_ptr<const Node> root_;

    friend class ColumnRef;
    friend class TableScan;
};

/// Column reference used to build a Predicate.
class ColumnRef {
   public:
    explicit ColumnRef(std::string name) : name_(std::move(name)) {}

    Predicate Equal(PredicateLiteral value) const;
    Predicate NotEqual(PredicateLiteral value) const;
    Predicate LessThan(PredicateLiteral value) const;
    Predicate LessOrEqual(PredicateLiteral value) const;
    Predicate GreaterThan(PredicateLiteral value) const;
    Predicate GreaterOrEqual(PredicateLiteral value) const;
    Predicate IsNull() const;
    Predicate IsNotNull() const;
    Predicate StartsWith(std::string prefix) const;
    Predicate Contains(std::string infix) const;
    Predicate EndsWith(std::string suffix) const;
    Predicate In(std::vector<PredicateLiteral> values) const;
    Predicate NotIn(std::vector<PredicateLiteral> values) const;

   private:
    Predicate Leaf(ffi::FfiPredicateLeafFunction function,
                   std::vector<PredicateLiteral> literals) const;

    std::string name_;
};

inline ColumnRef Col(std::string name) { return ColumnRef(std::move(name)); }

enum class ChangeType {
    AppendOnly = 0,
    Insert = 1,
    UpdateBefore = 2,
    UpdateAfter = 3,
    Delete = 4,
};

enum class TypeId {
    Unknown = 0,
    Boolean = 1,
    TinyInt = 2,
    SmallInt = 3,
    Int = 4,
    BigInt = 5,
    Float = 6,
    Double = 7,
    String = 8,
    Bytes = 9,
    Date = 10,
    Time = 11,
    Timestamp = 12,
    TimestampLtz = 13,
    Decimal = 14,
    Char = 15,
    Binary = 16,
    Array = 17,
    Map = 18,
    Row = 19,
    Variant = 20,
};

struct RowField;

class DataType {
   public:
    explicit DataType(TypeId id, int32_t p = 0, int32_t s = 0, bool nullable = true)
        : id_(id), precision_(p), scale_(s), nullable_(nullable) {}

    static DataType Boolean() { return DataType(TypeId::Boolean); }
    static DataType TinyInt() { return DataType(TypeId::TinyInt); }
    static DataType SmallInt() { return DataType(TypeId::SmallInt); }
    static DataType Int() { return DataType(TypeId::Int); }
    static DataType BigInt() { return DataType(TypeId::BigInt); }
    static DataType Float() { return DataType(TypeId::Float); }
    static DataType Double() { return DataType(TypeId::Double); }
    static DataType String() { return DataType(TypeId::String); }
    static DataType Bytes() { return DataType(TypeId::Bytes); }
    static DataType Variant() { return DataType(TypeId::Variant); }
    static DataType Date() { return DataType(TypeId::Date); }
    static DataType Time(int32_t precision = 0) { return DataType(TypeId::Time, precision, 0); }
    static DataType Timestamp(int32_t precision = 6) {
        return DataType(TypeId::Timestamp, precision, 0);
    }
    static DataType TimestampLtz(int32_t precision = 6) {
        return DataType(TypeId::TimestampLtz, precision, 0);
    }
    static DataType Decimal(int32_t precision, int32_t scale) {
        return DataType(TypeId::Decimal, precision, scale);
    }
    static DataType Char(int32_t length) { return DataType(TypeId::Char, length, 0); }
    static DataType Binary(int32_t length) { return DataType(TypeId::Binary, length, 0); }
    /// Constructs an `ARRAY<element>` type. The element DataType (possibly
    /// itself an array) is deep-copied into a shared owning handle so that
    /// copies of the outer DataType remain cheap while the element lives
    /// as long as any reference exists.
    static DataType Array(DataType element) {
        DataType dt(TypeId::Array, 0, 0);
        dt.element_type_ = std::make_shared<DataType>(std::move(element));
        return dt;
    }
    /// Constructs a `MAP<key, value>` type. Either side may itself be complex.
    static DataType Map(DataType key, DataType value);
    /// Constructs a `ROW<name: type, ...>` type from `{name, type}` or
    /// `{name, type, description}` fields.
    static DataType Row(std::vector<RowField> fields);
    /// Accepts a vector of `(name, type)` pairs. A template, so that braced field
    /// lists always select the `RowField` overload instead of being ambiguous.
    template <typename Name>
    static DataType Row(std::vector<std::pair<Name, DataType>> fields);

    TypeId id() const { return id_; }
    int32_t precision() const { return precision_; }
    int32_t scale() const { return scale_; }
    bool nullable() const { return nullable_; }
    /// Returns the element type of an ARRAY. Returns `nullptr` for non-array
    /// types. The returned pointer is valid as long as this DataType (or a
    /// copy holding the same shared element) is alive.
    const DataType* element_type() const { return element_type_.get(); }
    /// MAP key / value types. Return `nullptr` for non-MAP types.
    const DataType* key_type() const { return key_type_.get(); }
    const DataType* value_type() const { return value_type_.get(); }
    /// ROW fields (empty for non-ROW types).
    size_t field_count() const { return row_field_types_.size(); }
    const std::string& field_name(size_t i) const { return row_field_names_.at(i); }
    const DataType* field_type(size_t i) const { return row_field_types_.at(i).get(); }
    /// Description of a ROW field; empty if it has none.
    const std::string& field_description(size_t i) const { return row_field_descriptions_.at(i); }

    /// Returns a copy of this DataType with nullable set to false.
    DataType NotNull() const {
        DataType dt(id_, precision_, scale_, false);
        dt.element_type_ = element_type_;
        dt.key_type_ = key_type_;
        dt.value_type_ = value_type_;
        dt.row_field_names_ = row_field_names_;
        dt.row_field_types_ = row_field_types_;
        dt.row_field_descriptions_ = row_field_descriptions_;
        return dt;
    }

   private:
    TypeId id_;
    int32_t precision_{0};
    int32_t scale_{0};
    bool nullable_{true};
    std::shared_ptr<DataType> element_type_;
    std::shared_ptr<DataType> key_type_;
    std::shared_ptr<DataType> value_type_;
    std::vector<std::string> row_field_names_;
    std::vector<std::shared_ptr<DataType>> row_field_types_;
    std::vector<std::string> row_field_descriptions_;
};

/// A field of a `ROW` type.
struct RowField {
    std::string name;
    DataType type;
    std::string description{};
};

inline DataType DataType::Map(DataType key, DataType value) {
    DataType dt(TypeId::Map, 0, 0);
    dt.key_type_ = std::make_shared<DataType>(std::move(key));
    dt.value_type_ = std::make_shared<DataType>(std::move(value));
    return dt;
}

inline DataType DataType::Row(std::vector<RowField> fields) {
    DataType dt(TypeId::Row, 0, 0);
    dt.row_field_names_.reserve(fields.size());
    dt.row_field_types_.reserve(fields.size());
    dt.row_field_descriptions_.reserve(fields.size());
    for (auto& f : fields) {
        dt.row_field_names_.push_back(std::move(f.name));
        dt.row_field_types_.push_back(std::make_shared<DataType>(std::move(f.type)));
        dt.row_field_descriptions_.push_back(std::move(f.description));
    }
    return dt;
}

template <typename Name>
DataType DataType::Row(std::vector<std::pair<Name, DataType>> fields) {
    std::vector<RowField> row_fields;
    row_fields.reserve(fields.size());
    for (auto& f : fields) {
        row_fields.push_back({std::move(f.first), std::move(f.second)});
    }
    return Row(std::move(row_fields));
}

constexpr int64_t EARLIEST_OFFSET = -2;
/// Resolve the bucket end during poll.
constexpr int64_t LATEST_OFFSET = -1;

enum class OffsetType {
    Earliest = 0,
    Latest = 1,
    Timestamp = 2,
};

struct OffsetSpec {
    OffsetType type;
    int64_t timestamp{0};

    static OffsetSpec Earliest() { return {OffsetType::Earliest, 0}; }
    static OffsetSpec Latest() { return {OffsetType::Latest, 0}; }
    static OffsetSpec Timestamp(int64_t ts) { return {OffsetType::Timestamp, ts}; }
};

struct Result {
    int32_t error_code{0};
    std::string error_message;

    bool Ok() const { return error_code == 0; }

    /// Returns true if retrying the request may succeed. Does not guarantee that a failed
    /// write had no effect or that application resubmission is duplicate-safe.
    /// Client-side errors return false, except QUEUE_FULL.
    bool IsRetriable() const { return ErrorCode::IsRetriable(error_code); }
};

/// Write-specific completion metadata. The reference passed to a callback is valid
/// only for that invocation; copy the result when retaining it for later work.
struct WriteCompletion {
    Result result;
};

/// Per-writer admission control for callback operations, independent of buffer bytes.
struct WriteCallbackOptions {
    // Includes accepted writes awaiting completion and callbacks queued or executing.
    // Must be greater than zero. This is not a byte limit on callback captures.
    size_t max_pending_operations{262144};
};

/// Receives the final outcome of an accepted write. Function pointers and lambdas
/// are supported. An empty callback is rejected before submitting the write.
///
/// During normal operation, the SDK owns the callback until completion and invokes
/// it exactly once on a shared SDK worker; no caller polling or waiting thread
/// is needed. Process exit or a crash can prevent delivery. Callbacks never run
/// inline in the submitting call, but may start before the call returns.
/// Keep callbacks short and synchronize access to shared state, including writers.
/// Callback overloads do not make writers safe for concurrent access. Captured
/// references must remain valid until the callback finishes; capturing shared
/// ownership is recommended. Keep the connection alive until completion.
///
/// Success follows the configured acknowledgment policy. Errors are reported after
/// internal retry handling, but do not guarantee that no data was written.
/// Application resubmission is a new operation and can produce duplicates even
/// with SDK idempotence enabled. Retain input identifiers and recovery state as
/// needed; one callback invocation is not an exactly-once delivery guarantee.
///
/// Callbacks run serially in dispatch order on a single shared worker. There is
/// no cross-bucket submission-order guarantee; late registrations are queued
/// when registered. Do not wait for another callback from a callback: it stalls that
/// worker. Synchronous SDK calls require exclusive writer access. Callback
/// submissions to a full writer fail immediately when called from a callback,
/// instead of blocking the worker. Each writer bounds its outstanding callback
/// operations using WriteCallbackOptions, independently of the write buffer size.
/// Hand off retries or expensive work without blocking; bound application queues
/// and handle overflow without silently discarding failed operations.
///
/// Exceptions thrown by callbacks are caught and reported to stderr; they do not
/// change the write outcome or retry the callback. Stop submissions before Flush().
/// After a successful Rust write flush, Flush() blocks until pending callbacks finish,
/// acting as a barrier, so a callback that never returns hangs it. On error, referenced
/// state may still be in use.
/// Flush() called inside any write callback returns a client error without flushing.
/// Flush() does not wait for work handed to application workers or retry queues.
using WriteCallback = std::function<void(const WriteCompletion&)>;

struct TablePath {
    std::string database_name;
    std::string table_name;

    TablePath() = default;
    TablePath(std::string db, std::string tbl)
        : database_name(std::move(db)), table_name(std::move(tbl)) {}

    std::string ToString() const { return database_name + "." + table_name; }
};

struct Column {
    std::string name;
    DataType data_type;
    std::string comment;
};

struct Schema {
    std::vector<Column> columns;
    std::vector<std::string> primary_keys;
    std::vector<std::string> auto_increment_columns;

    class Builder {
       public:
        Builder& AddColumn(std::string name, DataType type, std::string comment = "") {
            columns_.push_back({std::move(name), std::move(type), std::move(comment)});
            return *this;
        }

        Builder& SetPrimaryKeys(std::vector<std::string> keys) {
            primary_keys_ = std::move(keys);
            return *this;
        }

        Builder& SetAutoIncrementColumn(std::string column) {
            auto_increment_columns_ = {std::move(column)};
            return *this;
        }

        Schema Build() {
            return Schema{std::move(columns_), std::move(primary_keys_),
                          std::move(auto_increment_columns_)};
        }

       private:
        std::vector<Column> columns_;
        std::vector<std::string> primary_keys_;
        std::vector<std::string> auto_increment_columns_;
    };

    static Builder NewBuilder() { return Builder(); }
};

struct TableDescriptor {
    Schema schema;
    std::vector<std::string> partition_keys;
    int32_t bucket_count{0};
    std::vector<std::string> bucket_keys;
    std::unordered_map<std::string, std::string> properties;
    std::unordered_map<std::string, std::string> custom_properties;
    std::string comment;

    class Builder {
       public:
        Builder& SetSchema(Schema s) {
            schema_ = std::move(s);
            return *this;
        }

        Builder& SetPartitionKeys(std::vector<std::string> keys) {
            partition_keys_ = std::move(keys);
            return *this;
        }

        Builder& SetBucketCount(int32_t count) {
            bucket_count_ = count;
            return *this;
        }

        Builder& SetBucketKeys(std::vector<std::string> keys) {
            bucket_keys_ = std::move(keys);
            return *this;
        }

        Builder& SetProperty(std::string key, std::string value) {
            properties_[std::move(key)] = std::move(value);
            return *this;
        }

        Builder& SetCustomProperty(std::string key, std::string value) {
            custom_properties_[std::move(key)] = std::move(value);
            return *this;
        }

        Builder& SetLogFormat(std::string format) {
            return SetProperty("table.log.format", std::move(format));
        }

        Builder& SetKvFormat(std::string format) {
            return SetProperty("table.kv.format", std::move(format));
        }

        Builder& SetComment(std::string comment) {
            comment_ = std::move(comment);
            return *this;
        }

        TableDescriptor Build() {
            return TableDescriptor{std::move(schema_),     std::move(partition_keys_),
                                   bucket_count_,          std::move(bucket_keys_),
                                   std::move(properties_), std::move(custom_properties_),
                                   std::move(comment_)};
        }

       private:
        Schema schema_;
        std::vector<std::string> partition_keys_;
        int32_t bucket_count_{0};
        std::vector<std::string> bucket_keys_;
        std::unordered_map<std::string, std::string> properties_;
        std::unordered_map<std::string, std::string> custom_properties_;
        std::string comment_;
    };

    static Builder NewBuilder() { return Builder(); }
};

struct TableInfo {
    int64_t table_id;
    int32_t schema_id;
    TablePath table_path;
    int64_t created_time;
    int64_t modified_time;
    std::vector<std::string> primary_keys;
    std::vector<std::string> bucket_keys;
    std::vector<std::string> partition_keys;
    int32_t num_buckets;
    bool has_primary_key;
    bool is_partitioned;
    std::unordered_map<std::string, std::string> properties;
    std::unordered_map<std::string, std::string> custom_properties;
    std::string comment;
    Schema schema;
};

namespace detail {
struct ColumnInfo {
    static constexpr size_t kAmbiguousIndex = std::numeric_limits<size_t>::max();
    size_t index;
    TypeId type_id;
};
using ColumnMap = std::unordered_map<std::string, ColumnInfo>;

inline size_t ResolveColumn(const ColumnMap& map, const std::string& name) {
    auto it = map.find(name);
    if (it == map.end()) {
        throw std::runtime_error("Unknown column '" + name + "'");
    }
    if (it->second.index == ColumnInfo::kAmbiguousIndex) {
        throw std::runtime_error("Ambiguous column '" + name + "'; use a column index");
    }
    return it->second.index;
}

}  // namespace detail
class Value;
class GenericRow;
class ArrayWriter;
class MapWriter;
namespace detail {

/// CRTP mixin that adds name-based getters to any class with index-based getters.
/// Derived must provide: `size_t Resolve(const std::string&) const`
/// and all the index-based getters (IsNull(idx), GetBool(idx), etc.).
template <typename Derived>
struct NamedGetters {
    bool IsNull(const std::string& n) const { return Self().IsNull(Self().Resolve(n)); }
    bool GetBool(const std::string& n) const { return Self().GetBool(Self().Resolve(n)); }
    int32_t GetInt32(const std::string& n) const { return Self().GetInt32(Self().Resolve(n)); }
    int64_t GetInt64(const std::string& n) const { return Self().GetInt64(Self().Resolve(n)); }
    float GetFloat32(const std::string& n) const { return Self().GetFloat32(Self().Resolve(n)); }
    double GetFloat64(const std::string& n) const { return Self().GetFloat64(Self().Resolve(n)); }
    std::string_view GetString(const std::string& n) const {
        return Self().GetString(Self().Resolve(n));
    }
    std::pair<const uint8_t*, size_t> GetBytes(const std::string& n) const {
        return Self().GetBytes(Self().Resolve(n));
    }
    auto GetVariant(const std::string& n) const { return Self().GetVariant(Self().Resolve(n)); }
    fluss::Date GetDate(const std::string& n) const { return Self().GetDate(Self().Resolve(n)); }
    fluss::Time GetTime(const std::string& n) const { return Self().GetTime(Self().Resolve(n)); }
    fluss::Timestamp GetTimestamp(const std::string& n) const {
        return Self().GetTimestamp(Self().Resolve(n));
    }
    std::string GetDecimalString(const std::string& n) const {
        return Self().GetDecimalString(Self().Resolve(n));
    }

   private:
    const Derived& Self() const { return static_cast<const Derived&>(*this); }
};

struct ScanData {
    ffi::ScanResultInner* raw;
    ColumnMap columns;

    ScanData(ffi::ScanResultInner* r, ColumnMap cols) : raw(r), columns(std::move(cols)) {}
    ~ScanData();

    ScanData(const ScanData&) = delete;
    ScanData& operator=(const ScanData&) = delete;
};

/// Backing store for a prefix lookup result; mirrors ScanData.
struct PrefixData {
    ffi::PrefixLookupResultInner* raw;
    ColumnMap columns;

    PrefixData(ffi::PrefixLookupResultInner* r, ColumnMap cols)
        : raw(r), columns(std::move(cols)) {}
    ~PrefixData();

    PrefixData(const PrefixData&) = delete;
    PrefixData& operator=(const PrefixData&) = delete;
};
}  // namespace detail

struct Variant;

/// Borrowed Parquet Variant bytes. Both fields are binary and may contain zero bytes.
struct VariantView {
    std::string_view metadata;
    std::string_view value;

    /// Return an owned child. A missing key or a non-object yields std::nullopt;
    /// a JSON null is a present value. Invalid encodings throw.
    std::optional<Variant> GetField(std::string_view name) const;
    /// Non-arrays and out-of-bounds indices yield std::nullopt.
    std::optional<Variant> GetElement(size_t index) const;
    /// Serialize a complete Variant; throws for an invalid encoding.
    std::string ToJson() const;
};

/// An owned Parquet Variant. Use IsNull on the row for SQL NULL.
struct Variant {
    std::string metadata;
    std::string value;

    VariantView View() const& { return {metadata, value}; }
    VariantView View() const&& = delete;
    std::string ToJson() const { return View().ToJson(); }
};

/// One recursive handle for reading a complex (ARRAY / MAP / ROW) column value.
/// `Navigate` with At/KeyAt/ValueAt/Field — each returns a child `Value`; read a
/// leaf with the Get* methods (no index — the handle points at one value).
/// Obtained from LookupResult::GetValue() / RowView::GetValue(). Move-only;
/// owns an opaque Rust handle released on destruction.
class Value {
   public:
    ~Value() noexcept;
    Value(const Value&) = delete;
    Value& operator=(const Value&) = delete;
    Value(Value&& other) noexcept;
    Value& operator=(Value&& other) noexcept;

    TypeId Type() const noexcept;
    bool IsNull() const noexcept;

    // ── Leaf reads ──
    bool GetBool() const;
    int32_t GetInt32() const;
    int64_t GetInt64() const;
    float GetFloat32() const;
    double GetFloat64() const;
    std::string GetString() const;
    std::vector<uint8_t> GetBytes() const;
    /// Borrows both buffers from this Value. Check IsNull() for SQL NULL first.
    VariantView GetVariant() const&;
    VariantView GetVariant() const&& = delete;
    fluss::Date GetDate() const;
    fluss::Time GetTime() const;
    fluss::Timestamp GetTimestamp() const;
    std::string GetDecimalString() const;

    // ── Navigation ──
    size_t Size() const;             // ARRAY / MAP entry count
    size_t FieldCount() const;       // ROW
    Value At(size_t i) const;        // ARRAY element
    Value KeyAt(size_t i) const;     // MAP key
    Value ValueAt(size_t i) const;   // MAP value
    Value Field(size_t i) const;     // ROW field
    Value Field(const std::string& name) const;  // ROW field by name

   private:
    friend class LookupResult;
    friend class RowView;
    friend class PrefixRowView;
    explicit Value(ffi::ValueInner* inner) : inner_(inner) {}
    void Destroy() noexcept;
    ffi::ValueInner* inner_{nullptr};
};

class ArrayWriter {
   public:
    ArrayWriter(size_t size, DataType element_type);
    /// Builds an array whose element is a ROW / MAP (which DataType can't
    /// express). Pass the element type as an Arrow type, e.g.
    /// `arrow::struct_({...})` or `arrow::map(...)`.
    ArrayWriter(size_t size, std::shared_ptr<arrow::DataType> element_type);
    ~ArrayWriter() noexcept;

    ArrayWriter(const ArrayWriter&) = delete;
    ArrayWriter& operator=(const ArrayWriter&) = delete;
    ArrayWriter(ArrayWriter&& other) noexcept;
    ArrayWriter& operator=(ArrayWriter&& other) noexcept;

    bool Available() const;
    size_t Size() const noexcept;

    void SetNull(size_t idx);
    void SetBool(size_t idx, bool v);
    void SetInt32(size_t idx, int32_t v);
    void SetInt64(size_t idx, int64_t v);
    void SetFloat32(size_t idx, float v);
    void SetFloat64(size_t idx, double v);
    void SetString(size_t idx, const std::string& v);
    void SetBytes(size_t idx, const std::vector<uint8_t>& v);
    void SetDate(size_t idx, fluss::Date d);
    void SetTime(size_t idx, fluss::Time t);
    void SetTimestampNtz(size_t idx, fluss::Timestamp ts);
    void SetTimestampLtz(size_t idx, fluss::Timestamp ts);
    void SetDecimal(size_t idx, const std::string& value);
    void SetArray(size_t idx, ArrayWriter&& nested);
    /// Sets a ROW / MAP element. The nested row/map is consumed (moved-from).
    void SetRow(size_t idx, GenericRow&& row);
    void SetMap(size_t idx, MapWriter&& map);

   private:
    friend class GenericRow;
    friend class MapWriter;
    void Destroy() noexcept;
    ffi::ArrayWriterInner* inner_{nullptr};
    DataType element_type_;
};

/// Builder for a MAP column value. Construct with the key/value types, then for
/// each entry set the key and value and call Commit(). Keys cannot be null.
/// Move-only; consumed by GenericRow::SetMap / Set(name, MapWriter&&).
class MapWriter {
   public:
    MapWriter(size_t capacity, DataType key_type, DataType value_type);
    /// Builds a map whose key/value is a ROW / MAP / ARRAY (which DataType
    /// can't express). Pass the key and value types as Arrow types.
    MapWriter(size_t capacity, std::shared_ptr<arrow::DataType> key_type,
              std::shared_ptr<arrow::DataType> value_type);
    ~MapWriter() noexcept;

    MapWriter(const MapWriter&) = delete;
    MapWriter& operator=(const MapWriter&) = delete;
    MapWriter(MapWriter&& other) noexcept;
    MapWriter& operator=(MapWriter&& other) noexcept;

    bool Available() const;

    // ── Key setters ──────────────────────────────────────────────────────
    void SetKeyBool(bool k);
    void SetKeyInt32(int32_t k);
    void SetKeyInt64(int64_t k);
    void SetKeyFloat32(float k);
    void SetKeyFloat64(double k);
    void SetKeyString(const std::string& k);
    void SetKeyBytes(const std::vector<uint8_t>& k);
    void SetKeyDate(fluss::Date k);
    void SetKeyTime(fluss::Time k);
    /// NTZ vs LTZ is chosen from the map's declared key type.
    void SetKeyTimestamp(fluss::Timestamp k);
    void SetKeyDecimal(const std::string& k);

    // ── Value setters ──────────────────────────────────────────────────────
    void SetValueNull();
    void SetValueBool(bool v);
    void SetValueInt32(int32_t v);
    void SetValueInt64(int64_t v);
    void SetValueFloat32(float v);
    void SetValueFloat64(double v);
    void SetValueString(const std::string& v);
    void SetValueBytes(const std::vector<uint8_t>& v);
    void SetValueDate(fluss::Date v);
    void SetValueTime(fluss::Time v);
    /// NTZ vs LTZ is chosen from the map's declared value type.
    void SetValueTimestamp(fluss::Timestamp v);
    void SetValueDecimal(const std::string& v);
    // Compound values: the writer/row is consumed (moved-from).
    void SetValueRow(GenericRow&& v);
    void SetValueMap(MapWriter&& v);
    void SetValueArray(ArrayWriter&& v);

    void Commit();

   private:
    friend class GenericRow;
    friend class ArrayWriter;
    void Destroy() noexcept;
    ffi::MapWriterInner* inner_{nullptr};
    DataType key_type_;
    DataType value_type_;
};

class GenericRow {
   public:
    GenericRow();
    explicit GenericRow(size_t field_count);
    ~GenericRow() noexcept;

    GenericRow(const GenericRow&) = delete;
    GenericRow& operator=(const GenericRow&) = delete;
    GenericRow(GenericRow&& other) noexcept;
    GenericRow& operator=(GenericRow&& other) noexcept;

    bool Available() const;
    void Reset();

    // ── Index-based setters ──────────────────────────────────────────
    void SetNull(size_t idx);
    void SetBool(size_t idx, bool v);
    void SetInt32(size_t idx, int32_t v);
    void SetInt64(size_t idx, int64_t v);
    void SetFloat32(size_t idx, float v);
    void SetFloat64(size_t idx, double v);
    void SetString(size_t idx, std::string v);
    void SetBytes(size_t idx, std::vector<uint8_t> v);
    void SetDate(size_t idx, fluss::Date d);
    void SetTime(size_t idx, fluss::Time t);
    void SetTimestampNtz(size_t idx, fluss::Timestamp ts);
    void SetTimestampLtz(size_t idx, fluss::Timestamp ts);
    void SetDecimal(size_t idx, const std::string& value);
    void SetArray(size_t idx, ArrayWriter&& writer);
    void SetMap(size_t idx, MapWriter&& writer);
    /// Sets a ROW-typed field from a nested row built with GenericRow. The
    /// nested row is consumed (moved-from) by this call.
    void SetRow(size_t idx, GenericRow&& nested);

    // ── Name-based setters (require schema — see Table::NewRow()) ───
    void Set(const std::string& name, std::nullptr_t) { SetNull(Resolve(name)); }
    void Set(const std::string& name, bool v) { SetBool(Resolve(name), v); }
    void Set(const std::string& name, int32_t v) { SetInt32(Resolve(name), v); }
    void Set(const std::string& name, int64_t v) { SetInt64(Resolve(name), v); }
    void Set(const std::string& name, float v) { SetFloat32(Resolve(name), v); }
    void Set(const std::string& name, double v) { SetFloat64(Resolve(name), v); }
    // const char* overload to prevent "string literal" -> bool conversion
    void Set(const std::string& name, const char* v) {
        auto [idx, type] = ResolveColumn(name);
        if (type == TypeId::Decimal) {
            SetDecimal(idx, v);
        } else if (type == TypeId::String) {
            SetString(idx, v);
        } else {
            throw std::runtime_error("GenericRow::Set: column '" + name +
                                     "' is not a string or decimal column");
        }
    }
    void Set(const std::string& name, std::string v) {
        auto [idx, type] = ResolveColumn(name);
        if (type == TypeId::Decimal) {
            SetDecimal(idx, v);
        } else if (type == TypeId::String) {
            SetString(idx, std::move(v));
        } else {
            throw std::runtime_error("GenericRow::Set: column '" + name +
                                     "' is not a string or decimal column");
        }
    }
    void Set(const std::string& name, std::vector<uint8_t> v) {
        SetBytes(Resolve(name), std::move(v));
    }
    void Set(const std::string& name, fluss::Date d) { SetDate(Resolve(name), d); }
    void Set(const std::string& name, fluss::Time t) { SetTime(Resolve(name), t); }
    void Set(const std::string& name, fluss::Timestamp ts) {
        auto [idx, type] = ResolveColumn(name);
        if (type == TypeId::TimestampLtz) {
            SetTimestampLtz(idx, ts);
        } else if (type == TypeId::Timestamp) {
            SetTimestampNtz(idx, ts);
        } else {
            throw std::runtime_error("GenericRow::Set: column '" + name +
                                     "' is not a timestamp column");
        }
    }
    void Set(const std::string& name, ArrayWriter&& writer) { SetArray(Resolve(name), std::move(writer)); }
    void Set(const std::string& name, MapWriter&& writer) { SetMap(Resolve(name), std::move(writer)); }
    void Set(const std::string& name, GenericRow&& nested) { SetRow(Resolve(name), std::move(nested)); }

   private:
    friend class Table;
    friend class AppendWriter;
    friend class UpsertWriter;
    friend class Lookuper;
    friend class PrefixLookuper;
    friend class ArrayWriter;
    friend class MapWriter;

    using ColumnInfo = detail::ColumnInfo;
    using ColumnMap = detail::ColumnMap;

    size_t Resolve(const std::string& name) const { return ResolveColumn(name).index; }

    const ColumnInfo& ResolveColumn(const std::string& name) const {
        if (!column_map_) {
            throw std::runtime_error(
                "GenericRow: name-based Set() requires a schema. "
                "Use Table::NewRow() to create a schema-aware row.");
        }
        auto it = column_map_->find(name);
        if (it == column_map_->end()) {
            throw std::runtime_error("GenericRow: unknown column '" + name + "'");
        }
        return it->second;
    }

    void Destroy() noexcept;

    ffi::GenericRowInner* inner_{nullptr};
    std::shared_ptr<ColumnMap> column_map_;
};

/// Read-only row view for scan results. Zero-copy access to string and bytes data.
///
/// RowView shares ownership of the underlying scan data via reference counting,
/// so it can safely outlive the ScanRecords that produced it.
class RowView : public detail::NamedGetters<RowView> {
    friend struct detail::NamedGetters<RowView>;

   public:
    RowView(std::shared_ptr<const detail::ScanData> data, size_t bucket_idx, size_t rec_idx)
        : data_(std::move(data)), bucket_idx_(bucket_idx), rec_idx_(rec_idx) {}

    // ── Index-based getters ──────────────────────────────────────────
    size_t FieldCount() const;
    TypeId GetType(size_t idx) const;
    bool IsNull(size_t idx) const;
    bool GetBool(size_t idx) const;
    int32_t GetInt32(size_t idx) const;
    int64_t GetInt64(size_t idx) const;
    float GetFloat32(size_t idx) const;
    double GetFloat64(size_t idx) const;
    std::string_view GetString(size_t idx) const;
    std::pair<const uint8_t*, size_t> GetBytes(size_t idx) const;
    /// Borrows from the scan data retained by this row. Check IsNull first;
    /// JSON null is a valid encoded value. Throws on SQL NULL or a type mismatch.
    VariantView GetVariant(size_t idx) const;
    fluss::Date GetDate(size_t idx) const;
    fluss::Time GetTime(size_t idx) const;
    fluss::Timestamp GetTimestamp(size_t idx) const;
    bool IsDecimal(size_t idx) const;
    std::string GetDecimalString(size_t idx) const;

    /// One recursive handle for any complex (ARRAY/MAP/ROW) column.
    Value GetValue(size_t idx) const;
    Value GetValue(const std::string& name) const;

    // Name-based getters inherited from detail::NamedGetters<RowView>
    using detail::NamedGetters<RowView>::IsNull;
    using detail::NamedGetters<RowView>::GetBool;
    using detail::NamedGetters<RowView>::GetInt32;
    using detail::NamedGetters<RowView>::GetInt64;
    using detail::NamedGetters<RowView>::GetFloat32;
    using detail::NamedGetters<RowView>::GetFloat64;
    using detail::NamedGetters<RowView>::GetString;
    using detail::NamedGetters<RowView>::GetBytes;
    using detail::NamedGetters<RowView>::GetVariant;
    using detail::NamedGetters<RowView>::GetDate;
    using detail::NamedGetters<RowView>::GetTime;
    using detail::NamedGetters<RowView>::GetTimestamp;
    using detail::NamedGetters<RowView>::GetDecimalString;

   private:
    size_t Resolve(const std::string& name) const {
        if (!data_) {
            throw std::runtime_error("RowView: name-based access not available");
        }
        return detail::ResolveColumn(data_->columns, name);
    }
    std::shared_ptr<const detail::ScanData> data_;
    size_t bucket_idx_;
    size_t rec_idx_;
};

/// Read-only view over one row of a prefix lookup result.
///
/// Like RowView, but backed by PrefixData (a prefix lookup result) rather than
/// scan data. Shares ownership of the underlying handle via reference counting,
/// so it can safely outlive the PrefixLookupResult that produced it.
class PrefixRowView : public detail::NamedGetters<PrefixRowView> {
    friend struct detail::NamedGetters<PrefixRowView>;

   public:
    PrefixRowView(std::shared_ptr<const detail::PrefixData> data, size_t rec_idx)
        : data_(std::move(data)), rec_idx_(rec_idx) {}

    // ── Index-based getters ──────────────────────────────────────────
    size_t FieldCount() const;
    TypeId GetType(size_t idx) const;
    bool IsNull(size_t idx) const;
    bool GetBool(size_t idx) const;
    int32_t GetInt32(size_t idx) const;
    int64_t GetInt64(size_t idx) const;
    float GetFloat32(size_t idx) const;
    double GetFloat64(size_t idx) const;
    std::string_view GetString(size_t idx) const;
    std::pair<const uint8_t*, size_t> GetBytes(size_t idx) const;
    /// Borrows this result's buffers; check IsNull first for SQL NULL.
    VariantView GetVariant(size_t idx) const;
    fluss::Date GetDate(size_t idx) const;
    fluss::Time GetTime(size_t idx) const;
    fluss::Timestamp GetTimestamp(size_t idx) const;
    bool IsDecimal(size_t idx) const;
    std::string GetDecimalString(size_t idx) const;

    /// One recursive handle for any complex (ARRAY/MAP/ROW) column, by index or name.
    Value GetValue(size_t idx) const;
    Value GetValue(const std::string& name) const;

    // Name-based getters inherited from detail::NamedGetters<PrefixRowView>
    using detail::NamedGetters<PrefixRowView>::IsNull;
    using detail::NamedGetters<PrefixRowView>::GetBool;
    using detail::NamedGetters<PrefixRowView>::GetInt32;
    using detail::NamedGetters<PrefixRowView>::GetInt64;
    using detail::NamedGetters<PrefixRowView>::GetFloat32;
    using detail::NamedGetters<PrefixRowView>::GetFloat64;
    using detail::NamedGetters<PrefixRowView>::GetString;
    using detail::NamedGetters<PrefixRowView>::GetBytes;
    using detail::NamedGetters<PrefixRowView>::GetVariant;
    using detail::NamedGetters<PrefixRowView>::GetDate;
    using detail::NamedGetters<PrefixRowView>::GetTime;
    using detail::NamedGetters<PrefixRowView>::GetTimestamp;
    using detail::NamedGetters<PrefixRowView>::GetDecimalString;

   private:
    size_t Resolve(const std::string& name) const {
        if (!data_) {
            throw std::runtime_error("PrefixRowView: name-based access not available");
        }
        return detail::ResolveColumn(data_->columns, name);
    }
    std::shared_ptr<const detail::PrefixData> data_;
    size_t rec_idx_;
};

/// Read-only result of a prefix lookup: zero-or-more matched rows, via Size()/GetRow(i).
class PrefixLookupResult {
   public:
    PrefixLookupResult() = default;

    /// Number of matched rows.
    size_t Size() const;
    bool IsEmpty() const { return Size() == 0; }

    /// Returns a view over the row at `index`. Throws std::out_of_range if
    /// `index >= Size()`.
    PrefixRowView GetRow(size_t index) const {
        if (!data_) {
            throw std::logic_error("PrefixLookupResult: not available (moved-from or null)");
        }
        if (index >= Size()) {
            throw std::out_of_range("PrefixLookupResult::GetRow: index out of range");
        }
        return PrefixRowView(data_, index);
    }

   private:
    friend class PrefixLookuper;
    friend class PendingPrefixLookup;
    /// Takes ownership of `inner`, or returns its error.
    Result Adopt(ffi::PrefixLookupResultInner* inner);
    std::shared_ptr<const detail::PrefixData> data_;
};

/// Identifies a specific bucket, optionally within a partition.
struct TableBucket {
    int64_t table_id;
    int32_t bucket_id;
    std::optional<int64_t> partition_id;

    bool operator==(const TableBucket& other) const {
        return table_id == other.table_id && bucket_id == other.bucket_id &&
               partition_id == other.partition_id;
    }

    bool operator!=(const TableBucket& other) const { return !(*this == other); }
};

/// Persisted next offset, with null metadata distinct from an empty string.
struct OffsetAndMetadata {
    int64_t offset;
    std::optional<std::string> metadata;
};

struct ConsumerGroupOptions {
    std::string group_id;
    uint64_t timeout_ms{30000};
};

/// Options for restoring and committing offsets on a group scanner.
struct ConsumerOffsetOptions {
    bool auto_commit_enabled{false};
    /// Must be positive when enabled; ignored when disabled.
    uint64_t auto_commit_interval_ms{5000};
    /// Start for buckets without a commit: earliest, latest or none (poll error).
    std::string auto_offset_reset{"earliest"};
};

struct ConsumerOffset {
    TableBucket bucket;
    OffsetAndMetadata value;
};

struct CommittedOffset {
    TableBucket bucket;
    /// Absent means this group currently has no saved offset for the bucket.
    std::optional<OffsetAndMetadata> value;
};

struct BucketOffsetCommitResult {
    TableBucket bucket;
    Result result;
    bool outcome_unknown{false};
};

/// Inspect both the request result and every bucket outcome.
struct OffsetCommitResult {
    Result result;
    bool outcome_unknown{false};
    std::vector<BucketOffsetCommitResult> buckets;

    bool Ok() const {
        if (!result.Ok() || outcome_unknown) return false;
        for (const auto& bucket : buckets) {
            if (!bucket.result.Ok() || bucket.outcome_unknown) return false;
        }
        return true;
    }
};

using OffsetCommitCallback = std::function<void(const OffsetCommitResult&)>;

struct ConsumerGroupDeleteResult {
    std::string group_id;
    Result result;
    bool outcome_unknown{false};
};

/// A single scan record. Contains metadata and a RowView for field access.
///
/// ScanRecord is a value type that can be freely copied, stored, and
/// accumulated across multiple Poll() calls.
struct ScanRecord {
    int64_t offset;
    int64_t timestamp;
    ChangeType change_type;
    RowView row;
};

/// A bundle of scan records belonging to a single bucket.
///
/// BucketRecords is a value type — it shares ownership of the underlying scan data
/// via reference counting, so it can safely outlive the ScanRecords that produced it.
class BucketRecords {
   public:
    BucketRecords(std::shared_ptr<const detail::ScanData> data, TableBucket bucket,
                  size_t bucket_idx, size_t count)
        : data_(std::move(data)),
          bucket_(std::move(bucket)),
          bucket_idx_(bucket_idx),
          count_(count) {}

    /// The bucket these records belong to.
    const TableBucket& Bucket() const { return bucket_; }

    /// Number of records in this bucket.
    size_t Size() const { return count_; }
    bool Empty() const { return count_ == 0; }

    /// Access a record by its position within this bucket (0-based).
    ScanRecord operator[](size_t idx) const;

    class Iterator {
       public:
        ScanRecord operator*() const;
        Iterator& operator++() {
            ++idx_;
            return *this;
        }
        bool operator!=(const Iterator& other) const { return idx_ != other.idx_; }

       private:
        friend class BucketRecords;
        Iterator(const BucketRecords* owner, size_t idx) : owner_(owner), idx_(idx) {}
        const BucketRecords* owner_;
        size_t idx_;
    };

    Iterator begin() const { return Iterator(this, 0); }
    Iterator end() const { return Iterator(this, count_); }

   private:
    std::shared_ptr<const detail::ScanData> data_;
    TableBucket bucket_;
    size_t bucket_idx_;
    size_t count_;
};

class ScanRecords {
   public:
    ScanRecords() noexcept = default;
    ~ScanRecords() noexcept = default;

    ScanRecords(const ScanRecords&) = delete;
    ScanRecords& operator=(const ScanRecords&) = delete;
    ScanRecords(ScanRecords&&) noexcept = default;
    ScanRecords& operator=(ScanRecords&&) noexcept = default;

    /// Total number of records across all buckets.
    size_t Count() const;
    bool IsEmpty() const;

    /// Number of distinct buckets with records.
    size_t BucketCount() const;

    /// List of distinct buckets that have records.
    std::vector<TableBucket> Buckets() const;

    /// Get records for a specific bucket.
    ///
    /// Returns an empty BucketRecords if the bucket is not present (matches Rust/Java).
    /// Note: O(B) linear scan. For iteration over all buckets, prefer BucketAt(idx).
    BucketRecords Records(const TableBucket& bucket) const;

    /// Get records by bucket index (0-based). O(1).
    ///
    /// Throws std::out_of_range if idx >= BucketCount().
    BucketRecords BucketAt(size_t idx) const;

    /// Flat iterator over all records across all buckets (matches Java Iterable<ScanRecord>).
    class Iterator {
       public:
        ScanRecord operator*() const;
        Iterator& operator++();
        bool operator!=(const Iterator& other) const {
            return bucket_idx_ != other.bucket_idx_ || rec_idx_ != other.rec_idx_;
        }

       private:
        friend class ScanRecords;
        Iterator(const ScanRecords* owner, size_t bucket_idx, size_t rec_idx)
            : owner_(owner), bucket_idx_(bucket_idx), rec_idx_(rec_idx) {}
        const ScanRecords* owner_;
        size_t bucket_idx_;
        size_t rec_idx_;
    };

    Iterator begin() const;
    Iterator end() const { return Iterator(this, BucketCount(), 0); }

   private:
    friend class LogScanner;
    ScanRecord RecordAt(size_t bucket, size_t rec_idx) const;
    std::shared_ptr<const detail::ScanData> data_;
};

namespace detail {
// Defined in table.cpp; builds ArrowRecordBatch wrappers from FFI Arrow batches.
struct ArrowBatchImporter;
}  // namespace detail

class ArrowRecordBatch {
   public:
    // Reported by GetCommitTimestamp() when the batch carries no single commit
    // timestamp, which is the case for a limit scan because it merges several
    // log batches into one Arrow batch.
    static constexpr int64_t NO_COMMIT_TIMESTAMP = -1;
    // No single source schema ID, including results of a limit scan.
    static constexpr int32_t NO_SCHEMA_ID = -1;

    std::shared_ptr<arrow::RecordBatch> GetArrowRecordBatch() const { return batch_; }

    bool Available() const;

    // Get number of rows in the batch
    int64_t NumRows() const;

    // Get ScanBatch metadata
    int64_t GetTableId() const;
    int64_t GetPartitionId() const;
    int32_t GetBucketId() const;
    int64_t GetBaseOffset() const;
    int64_t GetLastOffset() const;
    // Epoch milliseconds, or NO_COMMIT_TIMESTAMP when unavailable.
    int64_t GetCommitTimestamp() const;
    // Source log batch schema ID, or NO_SCHEMA_ID when unavailable.
    int32_t GetSchemaId() const;

   private:
    friend class LogScanner;
    friend struct detail::ArrowBatchImporter;
    explicit ArrowRecordBatch(std::shared_ptr<arrow::RecordBatch> batch, int64_t table_id,
                              int64_t partition_id, int32_t bucket_id,
                              int64_t base_offset, int64_t commit_timestamp,
                              int32_t schema_id) noexcept;

    std::shared_ptr<arrow::RecordBatch> batch_{nullptr};

    int64_t table_id_;
    int64_t partition_id_;
    int32_t bucket_id_;
    int64_t base_offset_;
    // Defaults to the sentinel so any future construction path that forgets to
    // set it reports "unknown" rather than an arbitrary value.
    int64_t commit_timestamp_{NO_COMMIT_TIMESTAMP};
    int32_t schema_id_{NO_SCHEMA_ID};
};

struct ArrowRecordBatches {
    std::vector<std::unique_ptr<ArrowRecordBatch>> batches;

    size_t Size() const { return batches.size(); }
    bool Empty() const { return batches.empty(); }
    const std::unique_ptr<ArrowRecordBatch>& operator[](size_t idx) const { return batches[idx]; }

    auto begin() const { return batches.begin(); }
    auto end() const { return batches.end(); }
};

struct BucketOffset {
    int64_t table_id;
    int64_t partition_id;
    int32_t bucket_id;
    int64_t offset;
};

struct BucketSubscription {
    int32_t bucket_id;
    int64_t offset;
};

struct PartitionBucketSubscription {
    int64_t partition_id;
    int32_t bucket_id;
    int64_t offset;
};

/// Stopping offset for one bucket subscribed on a record-batch log scanner.
struct ReaderStopOffset {
    TableBucket bucket;
    int64_t offset;
};

/// One bounded log range. Records are returned for
/// [starting_offset, stopping_offset). `stopping_offset` must be non-negative,
/// `starting_offset` must be non-negative or `EARLIEST_OFFSET`, and the bucket
/// id must be within the table's configured bucket count.
struct RecordBatchLogReadRange {
    TableBucket bucket;
    int64_t starting_offset;
    int64_t stopping_offset;
};

/// A half-open log timestamp range [starting_timestamp_ms,
/// stopping_timestamp_ms) in epoch milliseconds. Each requested bucket
/// resolves the two timestamps to offsets before the reader is created.
struct TimestampRange {
    int64_t starting_timestamp_ms;
    int64_t stopping_timestamp_ms;
};

/// Outcome of a bounded record-batch read.
enum class BoundedReadStatus {
    BatchAvailable = 0,
    TimedOut = 1,
    Finished = 2,
};

/// Outcome of one bounded record-batch read. Meaningful only when the
/// accompanying `Result` is `Ok()`; on a non-Ok `Result` the status is reset to
/// `Finished` so callers that skip the error check terminate instead of
/// retrying a failed read forever.
struct RecordBatchReadResult {
    BoundedReadStatus status{BoundedReadStatus::Finished};
    std::unique_ptr<ArrowRecordBatch> batch;
};

struct LakeSnapshot {
    int64_t snapshot_id;
    std::vector<BucketOffset> bucket_offsets;
};

struct PartitionInfo {
    int64_t partition_id;
    std::string partition_name;
    int32_t bucket_count{0};
};

struct ServerNode {
    int32_t id;
    std::string host;
    uint32_t port;
    std::string server_type;
    std::string uid;
};

/// Descriptor for create_database (optional). Leave comment and properties empty for default.
struct DatabaseDescriptor {
    std::string comment;
    std::unordered_map<std::string, std::string> properties;
};

/// Metadata returned by GetDatabaseInfo.
struct DatabaseInfo {
    std::string database_name;
    std::string comment;
    std::unordered_map<std::string, std::string> properties;
    int64_t created_time{0};
    int64_t modified_time{0};
};

/// Read-only result for lookup operations.
class LookupResult : public detail::NamedGetters<LookupResult> {
    friend struct detail::NamedGetters<LookupResult>;

   public:
    LookupResult() noexcept;
    ~LookupResult() noexcept;

    LookupResult(const LookupResult&) = delete;
    LookupResult& operator=(const LookupResult&) = delete;
    LookupResult(LookupResult&& other) noexcept;
    LookupResult& operator=(LookupResult&& other) noexcept;

    bool Found() const;
    size_t FieldCount() const;

    // ── Index-based getters ──────────────────────────────────────────
    TypeId GetType(size_t idx) const;
    bool IsNull(size_t idx) const;
    bool GetBool(size_t idx) const;
    int32_t GetInt32(size_t idx) const;
    int64_t GetInt64(size_t idx) const;
    float GetFloat32(size_t idx) const;
    double GetFloat64(size_t idx) const;
    std::string_view GetString(size_t idx) const;
    std::pair<const uint8_t*, size_t> GetBytes(size_t idx) const;
    /// Borrows this result's buffers; check IsNull first for SQL NULL.
    VariantView GetVariant(size_t idx) const;
    fluss::Date GetDate(size_t idx) const;
    fluss::Time GetTime(size_t idx) const;
    fluss::Timestamp GetTimestamp(size_t idx) const;
    bool IsDecimal(size_t idx) const;
    std::string GetDecimalString(size_t idx) const;

    /// One recursive handle for any complex (ARRAY/MAP/ROW) column, by index or name.
    Value GetValue(size_t idx) const;
    Value GetValue(const std::string& name) const;

    // Name-based getters inherited from detail::NamedGetters<LookupResult>
    using detail::NamedGetters<LookupResult>::IsNull;
    using detail::NamedGetters<LookupResult>::GetBool;
    using detail::NamedGetters<LookupResult>::GetInt32;
    using detail::NamedGetters<LookupResult>::GetInt64;
    using detail::NamedGetters<LookupResult>::GetFloat32;
    using detail::NamedGetters<LookupResult>::GetFloat64;
    using detail::NamedGetters<LookupResult>::GetString;
    using detail::NamedGetters<LookupResult>::GetBytes;
    using detail::NamedGetters<LookupResult>::GetVariant;
    using detail::NamedGetters<LookupResult>::GetDate;
    using detail::NamedGetters<LookupResult>::GetTime;
    using detail::NamedGetters<LookupResult>::GetTimestamp;
    using detail::NamedGetters<LookupResult>::GetDecimalString;

   private:
    friend class Lookuper;
    friend class PendingLookup;
    size_t Resolve(const std::string& name) const {
        if (!column_map_) {
            BuildColumnMap();
        }
        return detail::ResolveColumn(*column_map_, name);
    }
    /// Takes ownership of `inner`, or returns its error.
    Result Adopt(ffi::LookupResultInner* inner);
    void Destroy() noexcept;
    void BuildColumnMap() const;
    ffi::LookupResultInner* inner_{nullptr};
    mutable std::shared_ptr<detail::ColumnMap> column_map_;
};

class AppendWriter;
class UpsertWriter;
class Lookuper;
class PrefixLookuper;
class WriteResult;
class LogScanner;
class RecordBatchLogScanner;
class RecordBatchLogReader;
class BatchScanner;
class Admin;
class Table;
class TableAppend;
class TableUpsert;
class TableLookup;
class TableScan;

struct Configuration {
    // Coordinator server address
    std::string bootstrap_servers{"127.0.0.1:9123"};
    // Max request size in bytes (10 MB)
    int32_t writer_request_max_size{10 * 1024 * 1024};
    // Writer acknowledgment mode: "all", "0", "1", or "-1"
    std::string writer_acks{"all"};
    // Max number of writer retries
    int32_t writer_retries{std::numeric_limits<int32_t>::max()};
    // Writer batch size in bytes (2 MB), also the upper bound when dynamic sizing is on
    int32_t writer_batch_size{2 * 1024 * 1024};
    // Tune the per-table writer batch size from observed fill ratios
    bool writer_dynamic_batch_size_enabled{true};
    // Lower bound (256 KB) for the dynamic batch size estimator
    int32_t writer_dynamic_batch_size_min{256 * 1024};
    // Bucket assigner for tables without bucket keys: "sticky" or "round_robin"
    std::string writer_bucket_no_key_assigner{"sticky"};
    // Create a missing partition on write; if false, such writes fail with PARTITION_NOT_EXISTS
    bool writer_dynamic_create_partition_enabled{true};
    // Number of remote log batches to prefetch during scanning
    size_t scanner_remote_log_prefetch_num{4};
    // Number of threads for downloading remote log data
    size_t remote_file_download_thread_num{3};
    // Remote log read concurrency within one file (streaming read path)
    size_t scanner_remote_log_read_concurrency{4};
    // Parent directory for downloaded remote logs; empty uses the OS temporary directory plus `/fluss`
    std::string scanner_io_tmp_dir;
    // Maximum number of records returned in a single call to Poll() for LogScanner
    size_t scanner_log_max_poll_records{500};
    // Maximum bytes per fetch response for LogScanner (16 MB)
    int32_t scanner_log_fetch_max_bytes{16 * 1024 * 1024};
    // Minimum bytes to accumulate before server returns a fetch response
    int32_t scanner_log_fetch_min_bytes{1};
    // Maximum time (ms) the server may wait to satisfy min bytes
    int32_t scanner_log_fetch_wait_max_time_ms{500};
    // Maximum bytes per fetch response per bucket for LogScanner (1 MB)
    int32_t scanner_log_fetch_max_bytes_for_bucket{1024 * 1024};
    // Whether to check the CRC of fetched log batches
    bool scanner_log_check_crc{true};
    int64_t writer_batch_timeout_ms{100};
    // Whether to enable idempotent writes
    bool writer_enable_idempotence{true};
    // Maximum number of in-flight requests per bucket for idempotent writes
    size_t writer_max_inflight_requests_per_bucket{5};
    // Shared write-batch memory budget per Connection, across its tables and writers
    // (default 64 MiB). Not a process RSS limit or a callback-capture memory budget.
    size_t writer_buffer_memory_size{64 * 1024 * 1024};
    // Shared wait budget in milliseconds for buffer memory and callback capacity.
    // Does not bound data conversion, scheduling, ACKs, or callback execution.
    // UINT64_MAX waits indefinitely; zero fails fast when capacity or memory is unavailable.
    uint64_t writer_buffer_wait_timeout_ms{std::numeric_limits<uint64_t>::max()};
    // Maximum KV backpressure throttle in milliseconds
    uint64_t writer_kv_backpressure_max_throttle_ms{3000};
    // Base delay (ms) before resending a batch the server rejected with a retriable error
    uint64_t writer_retry_backoff_ms{100};
    // Maximum writer retry backoff (ms) after exponential growth
    uint64_t writer_retry_max_backoff_ms{1000};
    // Connection establishment timeout in milliseconds, including TCP connect,
    // API negotiation and SASL authentication
    uint64_t connect_timeout_ms{15000};
    // Close cached connections without reads or writes for this long (ms), failing the requests
    // still waiting on them with a retriable error. 0 disables closing idle connections
    uint64_t connection_max_idle_time_ms{600000};
    // Security protocol: "PLAINTEXT" (default, no auth) or "sasl" (SASL auth)
    std::string security_protocol{"PLAINTEXT"};
    // SASL mechanism (only "PLAIN" is supported)
    std::string security_sasl_mechanism{"PLAIN"};
    // SASL username (required when security_protocol is "sasl")
    std::string security_sasl_username;
    // SASL password (required when security_protocol is "sasl")
    std::string security_sasl_password;
    // Capacity of the send queue; new lookups wait when it is full.
    // Each bucket also holds up to this many lookups while waiting for a leader.
    // Additional lookups for that bucket fail immediately with a buffer exhaustion error
    size_t lookup_queue_size{25600};
    // Maximum number of async lookups per lookuper not yet returned by Poll
    size_t lookup_max_pending_operations{25600};
    // Maximum batch size of merging lookup operations to one lookup request
    size_t lookup_max_batch_size{128};
    // Maximum time to wait for the lookup batch to fill (in milliseconds)
    uint64_t lookup_batch_timeout_ms{100};
    // Maximum number of unacknowledged lookup requests
    size_t lookup_max_inflight_requests{128};
    // Maximum number of times a lookup is resent after a retriable error. Waiting for a bucket's
    // leader is not a retry, so this does not bound how long a lookup waits for one
    int32_t lookup_max_retries{std::numeric_limits<int32_t>::max()};
    // Base delay (ms) before resending a lookup that failed with a retriable error, growing per
    // retry of that lookup, and before refreshing a bucket without a known leader again, growing
    // per refresh of that bucket and shared by its lookups
    uint64_t lookup_retry_backoff_ms{100};
    // Cap (ms) for the delays of lookup_retry_backoff_ms after exponential growth, before +/-20%
    // jitter; must be >= lookup_retry_backoff_ms
    uint64_t lookup_retry_max_backoff_ms{1000};
    // Positive retry delay (ms) for failed filesystem token renewals, capped at 5000 ms
    // until the first token is obtained.
    uint64_t filesystem_security_token_renewal_backoff_ms{30000};
};

class Connection {
   public:
    Connection() noexcept;
    ~Connection() noexcept;

    Connection(const Connection&) = delete;
    Connection& operator=(const Connection&) = delete;
    Connection(Connection&& other) noexcept;
    Connection& operator=(Connection&& other) noexcept;

    static Result Create(const Configuration& config, Connection& out);

    bool Available() const;

    Result GetAdmin(Admin& out);
    /// Creates a handle with a positive deadline for consumer offset and group operations.
    Result GetAdmin(uint64_t request_timeout_ms, Admin& out);
    Result GetTable(const TablePath& table_path, Table& out);

   private:
    Result GetAdminImpl(uint64_t request_timeout_ms, Admin& out);
    void Destroy() noexcept;
    ffi::Connection* conn_{nullptr};
};

class Admin {
   public:
    Admin() noexcept;
    ~Admin() noexcept;

    Admin(const Admin&) = delete;
    Admin& operator=(const Admin&) = delete;
    Admin(Admin&& other) noexcept;
    Admin& operator=(Admin&& other) noexcept;

    bool Available() const;

    /// Creates a table. Column types — including nested ARRAY/MAP/ROW built
    /// with `DataType::Array`/`Map`/`Row` — are carried to the server exactly
    /// as declared (precision, scale, length, nullability, and field names).
    Result CreateTable(const TablePath& table_path, const TableDescriptor& descriptor,
                       bool ignore_if_exists = false);

    Result DropTable(const TablePath& table_path, bool ignore_if_not_exists = false);

    Result GetTableInfo(const TablePath& table_path, TableInfo& out);

    /// Queries all visible saved offsets; unauthorized source tables are omitted.
    Result ListConsumerGroupOffsets(const std::string& group_id, std::vector<CommittedOffset>& out);
    /// Stop consumers before altering/deleting offsets; unknown outcomes must not be retried
    /// blindly.
    OffsetCommitResult AlterConsumerGroupOffsets(const std::string& group_id,
                                                 const std::vector<ConsumerOffset>& offsets);
    /// Any bucket failure fails the aggregate result; buckets retains every individual outcome.
    OffsetCommitResult DeleteConsumerGroupOffsets(const std::string& group_id,
                                                  const std::vector<TableBucket>& buckets);
    Result ListConsumerGroups(std::vector<std::string>& out);
    /// Returns an error if any group fails; out retains the individual group results.
    Result DeleteConsumerGroups(const std::vector<std::string>& groups,
                                std::vector<ConsumerGroupDeleteResult>& out);
    /// Queries saved next offsets across tables without moving a scanner. Missing commits
    /// have no value. Any bucket error fails the query; the Admin timeout includes retries (default 30 seconds).
    Result GetConsumerOffsets(const std::string& group_id, const std::vector<TableBucket>& buckets,
                              std::vector<CommittedOffset>& out);

    Result GetLatestLakeSnapshot(const TablePath& table_path, LakeSnapshot& out);

    Result ListOffsets(const TablePath& table_path, const std::vector<int32_t>& bucket_ids,
                       const OffsetSpec& offset_spec, std::unordered_map<int32_t, int64_t>& out);

    Result ListPartitionOffsets(const TablePath& table_path, const std::string& partition_name,
                                const std::vector<int32_t>& bucket_ids,
                                const OffsetSpec& offset_spec,
                                std::unordered_map<int32_t, int64_t>& out);

    Result ListPartitionInfos(const TablePath& table_path, std::vector<PartitionInfo>& out);

    Result ListPartitionInfos(const TablePath& table_path,
                              const std::unordered_map<std::string, std::string>& partition_spec,
                              std::vector<PartitionInfo>& out);

    Result CreatePartition(const TablePath& table_path,
                           const std::unordered_map<std::string, std::string>& partition_spec,
                           bool ignore_if_exists = false);

    Result DropPartition(const TablePath& table_path,
                         const std::unordered_map<std::string, std::string>& partition_spec,
                         bool ignore_if_not_exists = false);

    Result CreateDatabase(const std::string& database_name, const DatabaseDescriptor& descriptor,
                          bool ignore_if_exists = false);

    Result DropDatabase(const std::string& database_name, bool ignore_if_not_exists = false,
                        bool cascade = true);

    Result ListDatabases(std::vector<std::string>& out);

    Result DatabaseExists(const std::string& database_name, bool& out);

    Result GetDatabaseInfo(const std::string& database_name, DatabaseInfo& out);

    Result ListTables(const std::string& database_name, std::vector<std::string>& out);

    Result TableExists(const TablePath& table_path, bool& out);

    Result GetServerNodes(std::vector<ServerNode>& out);

   private:
    Result DoListOffsets(const TablePath& table_path, const std::vector<int32_t>& bucket_ids,
                         const OffsetSpec& offset_spec, std::unordered_map<int32_t, int64_t>& out,
                         const std::string* partition_name = nullptr);

    friend class Connection;
    friend class LogScanner;
    Admin(ffi::Admin* admin) noexcept;

    void Destroy() noexcept;
    ffi::Admin* admin_{nullptr};
};

class Table {
   public:
    Table() noexcept;
    ~Table() noexcept;

    Table(const Table&) = delete;
    Table& operator=(const Table&) = delete;
    Table(Table&& other) noexcept;
    Table& operator=(Table&& other) noexcept;

    bool Available() const;

    GenericRow NewRow() const;

    TableAppend NewAppend();
    TableUpsert NewUpsert();
    TableLookup NewLookup();
    TableScan NewScan();
#ifdef FLUSS_ENABLE_UNION_READ
    /// Capture the bounded snapshot and per-bucket stops as a portable PbUnionReadContext.
    Result CaptureUnionReadContext(std::vector<uint8_t>& out) const;
#endif

    /// Creates a prefix lookuper. `lookup_columns` must be the table's bucket-key
    /// columns (a strict prefix of the primary key); fails otherwise.
    Result NewPrefixLookup(std::vector<std::string> lookup_columns, PrefixLookuper& out);

    TableInfo GetTableInfo() const;

    /// The table's Arrow schema. `AppendWriter::AppendArrowBatch` requires a
    /// batch whose column types match it, so this is what to build or cast
    /// against.
    Result GetArrowSchema(std::shared_ptr<arrow::Schema>& out) const;

    TablePath GetTablePath() const;
    bool HasPrimaryKey() const;

   private:
    friend class Connection;
    friend class TableAppend;
    friend class TableUpsert;
    friend class TableLookup;
    friend class TableScan;
    Table(ffi::Table* table) noexcept;

    void Destroy() noexcept;
    const std::shared_ptr<GenericRow::ColumnMap>& GetColumnMap() const;

    ffi::Table* table_{nullptr};
    mutable std::shared_ptr<GenericRow::ColumnMap> column_map_;
};

class TableAppend {
   public:
    TableAppend(const TableAppend&) = delete;
    TableAppend& operator=(const TableAppend&) = delete;
    TableAppend(TableAppend&&) noexcept = default;
    TableAppend& operator=(TableAppend&&) noexcept = default;

    Result CreateWriter(AppendWriter& out);
    /// Create a writer with an independent, positive callback operation limit.
    Result CreateWriter(AppendWriter& out, const WriteCallbackOptions& options);

   private:
    friend class Table;
    explicit TableAppend(ffi::Table* table) noexcept;

    ffi::Table* table_{nullptr};
};

class TableUpsert {
   public:
    TableUpsert(const TableUpsert&) = delete;
    TableUpsert& operator=(const TableUpsert&) = delete;
    TableUpsert(TableUpsert&&) noexcept = default;
    TableUpsert& operator=(TableUpsert&&) noexcept = default;

    TableUpsert& PartialUpdateByIndex(std::vector<size_t> column_indices);
    TableUpsert& PartialUpdateByName(std::vector<std::string> column_names);

    Result CreateWriter(UpsertWriter& out);
    /// Create a writer sharing one callback operation limit across upserts and deletes.
    Result CreateWriter(UpsertWriter& out, const WriteCallbackOptions& options);

   private:
    friend class Table;
    explicit TableUpsert(ffi::Table* table) noexcept;

    std::vector<size_t> ResolveNameProjection() const;

    ffi::Table* table_{nullptr};
    std::vector<size_t> column_indices_;
    std::vector<std::string> column_names_;
};

class TableLookup {
   public:
    TableLookup(const TableLookup&) = delete;
    TableLookup& operator=(const TableLookup&) = delete;
    TableLookup(TableLookup&&) noexcept = default;
    TableLookup& operator=(TableLookup&&) noexcept = default;

    Result CreateLookuper(Lookuper& out);

   private:
    friend class Table;
    explicit TableLookup(ffi::Table* table) noexcept;

    ffi::Table* table_{nullptr};
};

#ifdef FLUSS_ENABLE_UNION_READ
/// Runtime settings are not part of a persisted read boundary.
struct UnionReadOptions {
    std::unordered_map<std::string, std::string> catalog_properties;
    std::optional<size_t> pk_memory_budget_bytes;
    /// Streaming only. Unset uses the Rust reader default (two active bootstrap tasks).
    std::optional<size_t> bootstrap_concurrency;
    /// Streaming only. Unset keeps the bucket assignment fixed.
    std::optional<int64_t> partition_discovery_interval_ms;
};

enum class UnionReadKind : int32_t {
    Snapshot,
    SnapshotTaskFinished,
    BucketSnapshot,
    BucketReady,
    SchemaChanged,
    SnapshotFinished,
    Changes,
    PartitionsDropped,
    TimedOut,
    Finished
};

struct UnionReadCheckpoint {
    std::array<uint8_t, 32> view_digest{};
    std::vector<ReaderStopOffset> next_offsets;
};
struct UnionReadChangeBatch {
    TableBucket bucket;
    std::shared_ptr<arrow::RecordBatch> batch;
    /// Empty for append; otherwise one kind per row, in order.
    std::vector<ChangeType> change_types;
};
struct UnionReadEvent {
    UnionReadKind kind{UnionReadKind::Finished};
    std::shared_ptr<arrow::RecordBatch> snapshot;
    std::vector<UnionReadChangeBatch> changes;
    /// Opaque task token on streaming Snapshot and SnapshotTaskFinished.
    std::string task_token;
    /// Identifies the staged rows on BucketSnapshot. BucketReady carries one next_offset.
    std::optional<TableBucket> bucket;
    /// Valid on SchemaChanged. Output continues to use the captured schema.
    int32_t captured_schema_id{};
    int32_t observed_schema_id{};
    /// Full checkpoint on SnapshotFinished.
    std::optional<UnionReadCheckpoint> checkpoint;
    /// Advances on Changes, initial cursor on BucketReady, retired cursors on PartitionsDropped.
    std::vector<ReaderStopOffset> next_offsets;
};

/// Single-consumer cursor. Drop it to release the stream; previously returned rows stay valid.
class UnionReadReader {
   public:
    /// A timeout does not end or restart the read. On error, discard this attempt.
    Result Next(int64_t timeout_ms, UnionReadEvent& out);

   private:
    friend class TableScan;
    struct Deleter {
        void operator()(ffi::UnionReader*) const noexcept;
    };
    std::unique_ptr<ffi::UnionReader, Deleter> reader_;
};
#endif

/// Select literal columns and top-level VARIANT fields without name ambiguity.
class ScanProjection {
   public:
    static ScanProjection Column(std::string column) {
        return ScanProjection(std::move(column), std::nullopt, std::nullopt);
    }
    /// Missing fields and failed casts yield SQL NULL. Without a target,
    /// an explicit JSON null remains a non-null VARIANT.
    static ScanProjection VariantField(std::string column, std::string field,
                                       std::optional<DataType> target = std::nullopt) {
        return ScanProjection(std::move(column), std::move(field), std::move(target));
    }

   private:
    friend class TableScan;
    ScanProjection(std::string column, std::optional<std::string> field,
                   std::optional<DataType> target)
        : column_(std::move(column)), field_(std::move(field)), target_(std::move(target)) {}
    std::string column_;
    std::optional<std::string> field_;
    std::optional<DataType> target_;
};

class TableScan {
   public:
    TableScan(const TableScan&) = delete;
    TableScan& operator=(const TableScan&) = delete;
    TableScan(TableScan&&) noexcept = default;
    TableScan& operator=(TableScan&&) noexcept = default;

    /// Omit projection to read all columns. An empty list preserves row counts in
    /// UnionRead but is rejected when creating a log or bucket scanner.
    TableScan& ProjectByIndex(std::vector<size_t> column_indices);
    /// Replaces the projection by name, with the same empty-list semantics as ProjectByIndex.
    TableScan& ProjectByName(std::vector<std::string> column_names);

    /// Replaces the projection with literal columns and top-level VARIANT fields.
    /// VARIANT fields require CreateLogScanner. Use indexes for duplicate output names.
    TableScan& ProjectFields(std::vector<ScanProjection> fields);

    /// Replaces the scan predicate. Use Filter(a.And(b)) to require both conditions.
    /// Arrow log scans may return non-matching rows; UnionRead returns exact matches.
    TableScan& Filter(Predicate predicate);

    TableScan& Limit(int32_t row_number);

    /// Creates a record-mode log scanner, polled for individual `ScanRecord`s.
    ///
    /// Works on log tables and on primary-key (KV) tables. For a primary-key
    /// table this subscribes to its CDC changelog: each `ScanRecord` carries a
    /// `ChangeType` -- `+I` (insert), `-U` (update-before), `+U` (update-after)
    /// or `-D` (delete). A log table yields `+A` (append-only). Requires the
    /// ARROW log format.
    Result CreateLogScanner(LogScanner& out);
    /// Creates a scanner with persisted group offsets. Use SubscribeFromCommitted to resume.
    Result CreateLogScanner(const ConsumerGroupOptions& group, LogScanner& out);
    Result CreateLogScanner(const ConsumerGroupOptions& group, const ConsumerOffsetOptions& options,
                            LogScanner& out);

    /// Creates a batch-mode log scanner that yields Arrow record batches.
    ///
    /// Log tables only. Primary-key tables are rejected because the Arrow batch
    /// path carries no per-record change types; read a primary-key table's
    /// changelog with `CreateLogScanner()` instead. Requires the ARROW log
    /// format.
    Result CreateRecordBatchLogScanner(RecordBatchLogScanner& out);
    /// Creates a scanner with persisted group offsets. Use SubscribeFromCommitted to resume.
    Result CreateRecordBatchLogScanner(const ConsumerGroupOptions& group, RecordBatchLogScanner& out);
    Result CreateRecordBatchLogScanner(const ConsumerGroupOptions& group,
                                       const ConsumerOffsetOptions& options,
                                       RecordBatchLogScanner& out);

    /// Legacy overload. Prefer the strongly typed RecordBatchLogScanner.
    Result CreateRecordBatchLogScanner(LogScanner& out);

    /// Creates a bounded reader directly from per-bucket offset ranges.
    ///
    /// This is the preferred API for query engines: it subscribes every bucket
    /// at its starting offset, installs the corresponding stopping offset, and
    /// transfers scanner ownership to the returned reader.
    Result CreateRecordBatchLogReader(const std::vector<RecordBatchLogReadRange>& ranges,
                                      RecordBatchLogReader& out);

    /// Creates a bounded reader for a timestamp range over requested buckets.
    ///
    /// The timestamps are resolved independently for every requested bucket,
    /// then read with [starting_offset, stopping_offset) semantics.
    Result CreateRecordBatchLogReader(Admin& admin, const std::vector<TableBucket>& buckets,
                                      const TimestampRange& range, RecordBatchLogReader& out);

#ifdef FLUSS_ENABLE_UNION_READ
    /// Read the filtered snapshot as Arrow batches until Finished.
    Result CreateBoundedUnionReader(const std::vector<uint8_t>& context, UnionReadReader& out,
                                    const UnionReadOptions& options = {}) const;
    /// Bootstrap then follow changes. Set a discovery interval to include new partitions.
    Result CreateStreamingUnionReader(const std::vector<uint8_t>& context, UnionReadReader& out,
                                      const UnionReadOptions& options = {}) const;
    /// Retry bootstrap using only tokens committed with the corresponding staged task output.
    Result ResumeUnionReadBootstrap(const std::vector<uint8_t>& context,
                                    const std::vector<std::string>& completed_tasks,
                                    UnionReadReader& out,
                                    const UnionReadOptions& options = {}) const;
    /// Resume the original query from the last committed checkpoint.
    Result ResumeStreamingUnionReader(const std::vector<uint8_t>& context,
                                      const UnionReadCheckpoint& checkpoint, UnionReadReader& out,
                                      const UnionReadOptions& options = {}) const;
#endif

    Result CreateBucketBatchScanner(const TableBucket& bucket, BatchScanner& out);

   private:
    friend class Table;
    explicit TableScan(ffi::Table* table) noexcept;

    using Projection = std::variant<std::monostate, std::vector<size_t>, std::vector<std::string>,
                                    std::vector<ScanProjection>>;
    std::vector<std::string_view> ProjectionNames() const;
    std::vector<size_t> ResolveProjection() const;
    Result DoCreateBatchScanner(RecordBatchLogScanner& out, const ConsumerGroupOptions* group,
                                const ConsumerOffsetOptions& options = {});
    Result DoCreateScanner(LogScanner& out, bool is_record_batch,
                           const ConsumerGroupOptions* group = nullptr,
                           const ConsumerOffsetOptions& options = {});
    struct EncodedPredicate;
    EncodedPredicate EncodePredicate() const;
#ifdef FLUSS_ENABLE_UNION_READ
    Result OpenUnionReader(const std::vector<uint8_t>&, bool streaming, const UnionReadCheckpoint*,
                           UnionReadReader&, const UnionReadOptions&,
                           const std::vector<std::string>& completed_tasks = {}) const;
#endif

    ffi::Table* table_{nullptr};
    Projection projection_;
    std::optional<Predicate> predicate_;
    std::optional<int32_t> limit_;
};

class WriteResult {
   public:
    WriteResult() noexcept;
    ~WriteResult() noexcept;

    WriteResult(const WriteResult&) = delete;
    WriteResult& operator=(const WriteResult&) = delete;
    WriteResult(WriteResult&& other) noexcept;
    WriteResult& operator=(WriteResult&& other) noexcept;

    bool Available() const;

    /// Wait for server acknowledgment of the write.
    /// For fire-and-forget, simply let the WriteResult go out of scope.
    /// Flush() doesn't return the error of such a write.
    Result Wait();

   private:
    friend class AppendWriter;
    friend class UpsertWriter;
    WriteResult(ffi::WriteResult* inner) noexcept;

    Result Notify(std::unique_ptr<ffi::WriteCallback> callback);
    void Destroy() noexcept;
    ffi::WriteResult* inner_{nullptr};
};

class AppendWriter {
   public:
    AppendWriter() noexcept;
    ~AppendWriter() noexcept;

    AppendWriter(const AppendWriter&) = delete;
    AppendWriter& operator=(const AppendWriter&) = delete;
    AppendWriter(AppendWriter&& other) noexcept;
    AppendWriter& operator=(AppendWriter&& other) noexcept;

    bool Available() const;

    Result Append(const GenericRow& row);
    Result Append(const GenericRow& row, WriteResult& out);
    /// Submit a row and notify callback of its final outcome without waiting for
    /// acknowledgment. Callback capacity and buffer waits share the budget from
    /// client.writer.buffer.wait-timeout. Ok means the write was accepted and the
    /// callback fires exactly once during normal operation; an error means
    /// submission failed and no callback runs. A zero timeout makes admission
    /// fail fast when callback capacity or buffer memory is unavailable.
    Result Append(const GenericRow& row, WriteCallback callback);
    Result AppendArrowBatch(const std::shared_ptr<arrow::RecordBatch>& batch);
    Result AppendArrowBatch(const std::shared_ptr<arrow::RecordBatch>& batch, WriteResult& out);
    /// Like the callback Append overload, but notifies once for the entire batch.
    Result AppendArrowBatch(const std::shared_ptr<arrow::RecordBatch>& batch,
                            WriteCallback callback);
    /// Waits for all queued writes. The error of a failed write goes only to its
    /// WriteResult or callback.
    Result Flush();

   private:
    friend class Table;
    friend class TableAppend;
    AppendWriter(ffi::AppendWriter* writer,
                 std::shared_ptr<ffi::WriteCallbackCapacity> callback_capacity) noexcept;

    // Submit through FFI bounding the buffer-backpressure wait by submit_budget_ms
    // (Kafka max.block.ms style): negative uses the writer's configured buffer wait
    // timeout, >= 0 caps the wait at that many ms (0 = fail fast when the buffer is
    // full). Only the callback path passes a budget; the public overloads pass -1.
    Result AppendWithBudget(const GenericRow& row, WriteResult& out, int64_t submit_budget_ms);
    Result AppendArrowBatchWithBudget(const std::shared_ptr<arrow::RecordBatch>& batch,
                                      WriteResult& out, int64_t submit_budget_ms);

    void Destroy() noexcept;
    ffi::AppendWriter* writer_{nullptr};
    std::shared_ptr<ffi::WriteCallbackCapacity> callback_capacity_;
};

class UpsertWriter {
   public:
    UpsertWriter() noexcept;
    ~UpsertWriter() noexcept;

    UpsertWriter(const UpsertWriter&) = delete;
    UpsertWriter& operator=(const UpsertWriter&) = delete;
    UpsertWriter(UpsertWriter&& other) noexcept;
    UpsertWriter& operator=(UpsertWriter&& other) noexcept;

    bool Available() const;

    Result Upsert(const GenericRow& row);
    Result Upsert(const GenericRow& row, WriteResult& out);
    /// Submit an upsert and notify callback of its final outcome without waiting
    /// for acknowledgment. Callback capacity and buffer waits share the budget from
    /// client.writer.buffer.wait-timeout. Ok means the write was accepted and the
    /// callback fires exactly once during normal operation; an error means
    /// submission failed and no callback runs. A zero timeout makes admission
    /// fail fast when callback capacity or buffer memory is unavailable.
    Result Upsert(const GenericRow& row, WriteCallback callback);
    Result Delete(const GenericRow& row);
    Result Delete(const GenericRow& row, WriteResult& out);
    /// Like the callback Upsert overload, but deletes a row by primary key.
    Result Delete(const GenericRow& row, WriteCallback callback);
    /// Waits for all queued writes. The error of a failed write goes only to its
    /// WriteResult or callback.
    Result Flush();

   private:
    friend class Table;
    friend class TableUpsert;
    UpsertWriter(ffi::UpsertWriter* writer,
                 std::shared_ptr<ffi::WriteCallbackCapacity> callback_capacity) noexcept;

    // See AppendWriter::AppendWithBudget for submit_budget_ms semantics. Only the
    // callback path passes a budget; the public overloads pass -1.
    Result UpsertWithBudget(const GenericRow& row, WriteResult& out, int64_t submit_budget_ms);
    Result DeleteWithBudget(const GenericRow& row, WriteResult& out, int64_t submit_budget_ms);

    void Destroy() noexcept;
    ffi::UpsertWriter* writer_{nullptr};
    std::shared_ptr<ffi::WriteCallbackCapacity> callback_capacity_;
};

/// A lookup started by Lookuper::Lookup(pk_row, PendingLookup&). Move-only. Destroying it
/// before Wait() returns abandons the lookup.
class PendingLookup {
   public:
    PendingLookup() noexcept;
    ~PendingLookup() noexcept;

    PendingLookup(const PendingLookup&) = delete;
    PendingLookup& operator=(const PendingLookup&) = delete;
    PendingLookup(PendingLookup&& other) noexcept;
    PendingLookup& operator=(PendingLookup&& other) noexcept;

    /// True while the lookup is running. False once Wait() has returned its outcome, which can
    /// be an error with any code, REQUEST_TIME_OUT included.
    bool Available() const;

    /// Blocks until the row arrives.
    Result Wait(LookupResult& out);

    /// Blocks for at most `timeout_ms`. If the wait runs out, it returns REQUEST_TIME_OUT and
    /// the lookup keeps running. The lookup itself can also fail with REQUEST_TIME_OUT, which
    /// ends it, so check Available() before waiting again.
    Result Wait(LookupResult& out, int64_t timeout_ms);

   private:
    friend class Lookuper;
    explicit PendingLookup(ffi::PendingLookup* pending) noexcept;
    // A negative timeout_ms waits without limit.
    Result DoWait(LookupResult& out, int64_t timeout_ms);
    void Destroy() noexcept;
    ffi::PendingLookup* pending_{nullptr};
};

/// A prefix lookup started by PrefixLookuper::PrefixLookup(prefix_row, PendingPrefixLookup&).
/// Behaves like PendingLookup.
class PendingPrefixLookup {
   public:
    PendingPrefixLookup() noexcept;
    ~PendingPrefixLookup() noexcept;

    PendingPrefixLookup(const PendingPrefixLookup&) = delete;
    PendingPrefixLookup& operator=(const PendingPrefixLookup&) = delete;
    PendingPrefixLookup(PendingPrefixLookup&& other) noexcept;
    PendingPrefixLookup& operator=(PendingPrefixLookup&& other) noexcept;

    /// True while the lookup is running, like PendingLookup::Available.
    bool Available() const;

    /// Blocks until the rows arrive.
    Result Wait(PrefixLookupResult& out);

    /// Blocks for at most `timeout_ms`, like PendingLookup::Wait.
    Result Wait(PrefixLookupResult& out, int64_t timeout_ms);

   private:
    friend class PrefixLookuper;
    explicit PendingPrefixLookup(ffi::PendingPrefixLookup* pending) noexcept;
    // A negative timeout_ms waits without limit.
    Result DoWait(PrefixLookupResult& out, int64_t timeout_ms);
    void Destroy() noexcept;
    ffi::PendingPrefixLookup* pending_{nullptr};
};

struct LookupCompletion {
    LookupCompletion() = default;
    ~LookupCompletion();
    LookupCompletion(LookupCompletion&&) noexcept;
    LookupCompletion& operator=(LookupCompletion&&) noexcept;
    LookupCompletion(const LookupCompletion&) = delete;
    LookupCompletion& operator=(const LookupCompletion&) = delete;

    uint64_t request_id{0};
    Result result;
    LookupResult lookup;
};

struct PrefixLookupCompletion {
    PrefixLookupCompletion() = default;
    ~PrefixLookupCompletion();
    PrefixLookupCompletion(PrefixLookupCompletion&&) noexcept;
    PrefixLookupCompletion& operator=(PrefixLookupCompletion&&) noexcept;
    PrefixLookupCompletion(const PrefixLookupCompletion&) = delete;
    PrefixLookupCompletion& operator=(const PrefixLookupCompletion&) = delete;

    uint64_t request_id{0};
    Result result;
    PrefixLookupResult lookup;
};

class Lookuper {
   public:
    Lookuper() noexcept;
    ~Lookuper() noexcept;

    Lookuper(const Lookuper&) = delete;
    Lookuper& operator=(const Lookuper&) = delete;
    Lookuper(Lookuper&& other) noexcept;
    Lookuper& operator=(Lookuper&& other) noexcept;

    bool Available() const;

    /// Looks up the row with the primary key set on `pk_row`, blocking until the result
    /// arrives. Thread-safe: threads may share one Lookuper, and their concurrent lookups
    /// go out in the same batches.
    Result Lookup(const GenericRow& pk_row, LookupResult& out) const;

    /// Starts the lookup without blocking; `out` waits for its row. Lookups started this way
    /// share batches too, so one thread can keep many in flight.
    Result Lookup(const GenericRow& pk_row, PendingLookup& out) const;

    /// Starts a lookup and reports its completion through Poll(). The request ID is returned
    /// unchanged in the corresponding LookupCompletion.
    Result LookupAsync(const GenericRow& pk_row, uint64_t request_id) const;

    /// Waits up to `timeout_ms` (including lock acquisition) for one completion, then drains
    /// up to `max_results` completions already available. Replaces `out`. A timeout is
    /// successful and leaves unfinished lookups active.
    Result Poll(int64_t timeout_ms, std::vector<LookupCompletion>& out,
                size_t max_results = 1024) const;

   private:
    friend class Table;
    friend class TableLookup;
    Lookuper(ffi::Lookuper* lookuper) noexcept;
    void Destroy() noexcept;
    ffi::Lookuper* lookuper_{nullptr};
};

/// Performs bucket-key prefix lookups; create via Table::NewPrefixLookup(). Move-only.
class PrefixLookuper {
   public:
    PrefixLookuper() noexcept;
    ~PrefixLookuper() noexcept;

    PrefixLookuper(const PrefixLookuper&) = delete;
    PrefixLookuper& operator=(const PrefixLookuper&) = delete;
    PrefixLookuper(PrefixLookuper&& other) noexcept;
    PrefixLookuper& operator=(PrefixLookuper&& other) noexcept;

    bool Available() const;

    /// Looks up all rows matching the prefix columns set on `prefix_row`, blocking until the
    /// result arrives. Thread-safe, like Lookuper::Lookup.
    Result PrefixLookup(const GenericRow& prefix_row, PrefixLookupResult& out) const;

    /// Starts the lookup without blocking, like Lookuper::Lookup(pk_row, PendingLookup&).
    Result PrefixLookup(const GenericRow& prefix_row, PendingPrefixLookup& out) const;

    /// Starts a prefix lookup and reports its completion through Poll(). The request ID is
    /// returned unchanged in the corresponding PrefixLookupCompletion.
    Result PrefixLookupAsync(const GenericRow& prefix_row, uint64_t request_id) const;

    /// Waits up to `timeout_ms` (including lock acquisition) for one completion, then drains
    /// up to `max_results` completions already available. Replaces `out`. A timeout is
    /// successful and leaves unfinished lookups active.
    Result Poll(int64_t timeout_ms, std::vector<PrefixLookupCompletion>& out,
                size_t max_results = 1024) const;

   private:
    friend class Table;
    PrefixLookuper(ffi::PrefixLookuper* lookuper) noexcept;
    void Destroy() noexcept;
    ffi::PrefixLookuper* lookuper_{nullptr};
};

class LogScanner {
   public:
    LogScanner() noexcept;
    ~LogScanner() noexcept;

    LogScanner(const LogScanner&) = delete;
    LogScanner& operator=(const LogScanner&) = delete;
    LogScanner(LogScanner&& other) noexcept;
    LogScanner& operator=(LogScanner&& other) noexcept;

    bool Available() const;

    /// Commits current next positions. Process all returned records first.
    OffsetCommitResult CommitSync();
    /// Resolves this group's positions on poll. Buckets without a commit use the group's
    /// auto_offset_reset policy.
    Result SubscribeFromCommitted(const std::vector<TableBucket>& buckets);
    /// Submits an automatic commit if due and waits for pending commits up to the group timeout.
    /// Use CommitSync() before Close() to confirm the final positions.
    Result Close();
    /// Commits explicit next offsets, allowing partially processed poll results.
    OffsetCommitResult CommitSync(const std::vector<ConsumerOffset>& offsets);
    /// Enqueues a snapshot now. Calls on one scanner execute in invocation order.
    /// Ready callbacks run on a subsequent Poll, commit or Close. Keep them short.
    /// An enqueue error is returned directly and does not invoke the callback.
    /// Even after a successful retry, a delayed earlier request can overwrite a later commit.
    /// Drive polls, subscriptions and commit initiation from one consumer thread.
    Result CommitAsync(OffsetCommitCallback callback);
    Result CommitAsync(const std::vector<ConsumerOffset>& offsets, OffsetCommitCallback callback);

    Result Subscribe(int32_t bucket_id, int64_t start_offset);
    Result Subscribe(const std::vector<BucketSubscription>& bucket_offsets);
    Result SubscribePartitionBuckets(int64_t partition_id, int32_t bucket_id, int64_t start_offset);
    Result SubscribePartitionBuckets(const std::vector<PartitionBucketSubscription>& subscriptions);
    Result Unsubscribe(int32_t bucket_id);
    Result UnsubscribePartition(int64_t partition_id, int32_t bucket_id);
    Result Poll(int64_t timeout_ms, ScanRecords& out);
    Result PollRecordBatch(int64_t timeout_ms, ArrowRecordBatches& out);

   private:
    friend class Table;
    friend class TableScan;
    friend class RecordBatchLogScanner;
    LogScanner(ffi::LogScanner* scanner) noexcept;

    void Destroy() noexcept;

    /// Creates a bounded reader using the latest offsets observed during this call.
    /// Subscribe the record-batch scanner at the desired starting offsets before
    /// calling this method.
    Result CreateRecordBatchLogReaderUntilLatest(const Admin& admin, RecordBatchLogReader& out);

    /// Creates a bounded reader using explicit stopping offsets.
    /// Starting offsets come from the scanner subscriptions. Every stopping
    /// offset must correspond to a bucket already subscribed on this scanner.
    Result CreateRecordBatchLogReaderUntilOffsets(const std::vector<ReaderStopOffset>& offsets,
                                                  RecordBatchLogReader& out);

    /// Creates a bounded reader from per-bucket offset ranges, subscribing
    /// every non-empty range. Range validation happens in the SDK.
    Result CreateRecordBatchLogReaderFromRanges(const std::vector<RecordBatchLogReadRange>& ranges,
                                                RecordBatchLogReader& out);

    /// Creates a bounded reader for a timestamp range over the given buckets.
    /// The SDK resolves both timestamps to per-bucket offsets.
    Result CreateRecordBatchLogReaderBetweenTimestamps(const Admin& admin,
                                                       const std::vector<TableBucket>& buckets,
                                                       const TimestampRange& range,
                                                       RecordBatchLogReader& out);

    ffi::LogScanner* scanner_{nullptr};
};

/// Strongly typed Arrow record-batch log scanner.
///
/// Use this type for unbounded batch polling, or move it into a bounded reader.
class RecordBatchLogScanner {
   public:
    RecordBatchLogScanner() noexcept;
    ~RecordBatchLogScanner() noexcept;

    RecordBatchLogScanner(const RecordBatchLogScanner&) = delete;
    RecordBatchLogScanner& operator=(const RecordBatchLogScanner&) = delete;
    RecordBatchLogScanner(RecordBatchLogScanner&& other) noexcept;
    RecordBatchLogScanner& operator=(RecordBatchLogScanner&& other) noexcept;

    bool Available() const;

    /// Consumer offset methods have the same contracts as LogScanner's methods.
    /// Process all batches returned by Poll before calling no-argument CommitSync/Async.
    /// Use explicit offsets for partially processed batches. Drive the scanner from one
    /// consumer thread; the scanner submits commits in order.
    OffsetCommitResult CommitSync();
    /// Resolves this group's positions on poll. Buckets without a commit use the group's
    /// auto_offset_reset policy.
    Result SubscribeFromCommitted(const std::vector<TableBucket>& buckets);
    /// Submits an automatic commit if due and waits for pending commits up to the group timeout.
    /// Use CommitSync() before Close() to confirm the final positions.
    Result Close();
    OffsetCommitResult CommitSync(const std::vector<ConsumerOffset>& offsets);
    Result CommitAsync(OffsetCommitCallback callback);
    Result CommitAsync(const std::vector<ConsumerOffset>& offsets, OffsetCommitCallback callback);

    Result Subscribe(int32_t bucket_id, int64_t start_offset);
    Result Subscribe(const std::vector<BucketSubscription>& bucket_offsets);
    Result SubscribePartitionBuckets(int64_t partition_id, int32_t bucket_id, int64_t start_offset);
    Result SubscribePartitionBuckets(const std::vector<PartitionBucketSubscription>& subscriptions);
    Result Unsubscribe(int32_t bucket_id);
    Result UnsubscribePartition(int64_t partition_id, int32_t bucket_id);
    Result Poll(int64_t timeout_ms, ArrowRecordBatches& out);

    /// Transfers this scanner into a reader bounded by the latest offsets
    /// observed during the call. The scanner becomes unavailable on success.
    Result CreateRecordBatchLogReaderUntilLatest(const Admin& admin, RecordBatchLogReader& out) &&;

    /// Transfers this scanner into a reader with explicit stopping offsets.
    /// The scanner becomes unavailable on success.
    Result CreateRecordBatchLogReaderUntilOffsets(const std::vector<ReaderStopOffset>& offsets,
                                                  RecordBatchLogReader& out) &&;

   private:
    friend class TableScan;
    explicit RecordBatchLogScanner(ffi::LogScanner* scanner) noexcept;

    /// Transfers this scanner into a reader bounded by per-bucket offset ranges,
    /// subscribing every non-empty range. The scanner becomes unavailable on
    /// success.
    Result CreateRecordBatchLogReaderFromRanges(const std::vector<RecordBatchLogReadRange>& ranges,
                                                RecordBatchLogReader& out) &&;

    /// Transfers this scanner into a reader bounded by a timestamp range over
    /// the given buckets. The scanner becomes unavailable on success.
    Result CreateRecordBatchLogReaderBetweenTimestamps(const Admin& admin,
                                                       const std::vector<TableBucket>& buckets,
                                                       const TimestampRange& range,
                                                       RecordBatchLogReader& out) &&;

    LogScanner scanner_;
};

/// Bounded Arrow batch reader created from a subscribed record-batch log scanner.
/// Only one reader or polling operation may consume the scanner at a time.
class RecordBatchLogReader {
   public:
    RecordBatchLogReader() noexcept;
    ~RecordBatchLogReader() noexcept;

    RecordBatchLogReader(const RecordBatchLogReader&) = delete;
    RecordBatchLogReader& operator=(const RecordBatchLogReader&) = delete;
    RecordBatchLogReader(RecordBatchLogReader&& other) noexcept;
    RecordBatchLogReader& operator=(RecordBatchLogReader&& other) noexcept;

    bool Available() const;

    /// Waits up to timeout_ms for the next batch. With a non-positive
    /// timeout_ms, the method returns a buffered batch or reports Finished if
    /// already complete; otherwise it reports TimedOut without polling the
    /// scanner.
    /// Read `out.status` only when the returned `Result` is `Ok()`.
    /// TimedOut leaves the reader valid for a later retry; Finished means every
    /// subscribed bucket reached its stopping offset.
    Result NextBatch(int64_t timeout_ms, RecordBatchReadResult& out);

    /// Drains remaining batches using timeout_ms as the total execution budget
    /// for this invocation. Callers should normally pass the query's remaining
    /// execution time and invoke this method once.
    /// Batches are *appended* to `out`. If the budget expires before every
    /// stopping offset is reached, the method stops collecting and returns a
    /// retriable REQUEST_TIME_OUT; `out` may then contain a partial set of
    /// complete batches. Only an `Ok()` result means the bounded result is
    /// complete. Once the budget is exhausted, the reader does not wait for
    /// additional scanner data, but it still returns buffered batches and
    /// observes completion before reporting REQUEST_TIME_OUT. Consequently, a
    /// non-positive timeout_ms returns Ok for an already-complete reader and
    /// REQUEST_TIME_OUT when unread work remains.
    /// The reader remains valid after timeout, but retrying is an explicit caller
    /// policy rather than part of this operation; callers should not retry
    /// indefinitely.
    Result CollectAllBatches(int64_t timeout_ms, ArrowRecordBatches& out);

   private:
    friend class LogScanner;
    friend class RecordBatchLogScanner;
    friend class TableScan;
    explicit RecordBatchLogReader(ffi::RecordBatchLogReader* reader) noexcept;

    void Destroy() noexcept;
    ffi::RecordBatchLogReader* reader_{nullptr};
};

// One-shot bounded scan of a single bucket, from TableScan::CreateBucketBatchScanner.
class BatchScanner {
   public:
    BatchScanner() noexcept;
    ~BatchScanner() noexcept;

    BatchScanner(const BatchScanner&) = delete;
    BatchScanner& operator=(const BatchScanner&) = delete;
    BatchScanner(BatchScanner&& other) noexcept;
    BatchScanner& operator=(BatchScanner&& other) noexcept;

    bool Available() const;
    const TableBucket& Bucket() const { return bucket_; }

    Result NextBatch(ArrowRecordBatches& out);
    Result CollectAllBatches(ArrowRecordBatches& out);

   private:
    friend class TableScan;
    explicit BatchScanner(ffi::BatchScanner* scanner) noexcept;

    void Destroy() noexcept;
    ffi::BatchScanner* scanner_{nullptr};
    TableBucket bucket_{};
};

}  // namespace fluss
