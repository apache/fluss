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

#include <gtest/gtest.h>

#include <stdexcept>

#include "ffi_converter.hpp"

namespace {

using fluss::Column;
using fluss::DataType;
using fluss::TypeId;

// Encode a column to the FFI node arena and decode it back, exercising the
// full create-table / get-table-info type transport.
Column RoundTrip(const Column& col) {
    auto ffi_col = fluss::utils::to_ffi_column(col);
    return fluss::utils::from_ffi_column(ffi_col);
}

fluss::ffi::FfiTypeNode Node(int32_t type_id, uint32_t child_count = 0, bool nullable = true,
                             int32_t precision = 0, int32_t scale = 0,
                             const char* field_name = "") {
    fluss::ffi::FfiTypeNode n;
    n.type_id = type_id;
    n.nullable = nullable;
    n.precision = precision;
    n.scale = scale;
    n.field_name = rust::String(field_name);
    n.child_count = child_count;
    return n;
}

}  // namespace

TEST(FfiConverterTest, KvBackpressureConfiguration) {
    fluss::Configuration config;
    EXPECT_EQ(config.writer_kv_backpressure_max_throttle_ms, 3000u);

    config.writer_kv_backpressure_max_throttle_ms = 1500;
    auto ffi_config = fluss::utils::to_ffi_config(config);
    EXPECT_EQ(ffi_config.writer_kv_backpressure_max_throttle_ms, 1500u);
    EXPECT_EQ(fluss::ErrorCode::STORAGE_BACKPRESSURE_EXCEPTION, 72);
    EXPECT_TRUE(fluss::ErrorCode::IsRetriable(72));
}

TEST(FfiConverterTest, ScannerLogCheckCrcConfiguration) {
    fluss::Configuration config;
    EXPECT_TRUE(config.scanner_log_check_crc);
    EXPECT_TRUE(fluss::utils::to_ffi_config(config).scanner_log_check_crc);
    config.scanner_log_check_crc = false;
    EXPECT_FALSE(fluss::utils::to_ffi_config(config).scanner_log_check_crc);
}

TEST(FfiConverterTest, RemoteLogDirectoryConfiguration) {
    fluss::Configuration config;
    EXPECT_TRUE(config.scanner_io_tmp_dir.empty());
    EXPECT_TRUE(fluss::utils::to_ffi_config(config).scanner_io_tmp_dir.empty());
    config.scanner_io_tmp_dir = "/tmp/fluss logs";
    auto ffi_config = fluss::utils::to_ffi_config(config);
    EXPECT_EQ(std::string(ffi_config.scanner_io_tmp_dir), "/tmp/fluss logs");
}

TEST(FfiConverterTest, FilesystemSecurityTokenRenewalBackoffConfiguration) {
    fluss::Configuration config;
    EXPECT_EQ(config.filesystem_security_token_renewal_backoff_ms, 30000u);

    config.filesystem_security_token_renewal_backoff_ms = 2500;
    auto ffi_config = fluss::utils::to_ffi_config(config);
    EXPECT_EQ(ffi_config.filesystem_security_token_renewal_backoff_ms, 2500u);
}

TEST(FfiConverterTest, WriterRetryBackoffConfiguration) {
    fluss::Configuration config;
    EXPECT_EQ(config.writer_retry_backoff_ms, 100u);
    EXPECT_EQ(config.writer_retry_max_backoff_ms, 1000u);

    config.writer_retry_backoff_ms = 250;
    config.writer_retry_max_backoff_ms = 5000;
    auto ffi_config = fluss::utils::to_ffi_config(config);
    EXPECT_EQ(ffi_config.writer_retry_backoff_ms, 250u);
    EXPECT_EQ(ffi_config.writer_retry_max_backoff_ms, 5000u);
}

TEST(FfiConverterTest, ConnectionMaxIdleTimeConfiguration) {
    fluss::Configuration config;
    EXPECT_EQ(fluss::utils::to_ffi_config(config).connection_max_idle_time_ms, 600000u);

    config.connection_max_idle_time_ms = 60000;
    EXPECT_EQ(fluss::utils::to_ffi_config(config).connection_max_idle_time_ms, 60000u);

    config.connection_max_idle_time_ms = 0;
    EXPECT_EQ(fluss::utils::to_ffi_config(config).connection_max_idle_time_ms, 0u);
}

TEST(FfiConverterTest, LookupRetryBackoffConfiguration) {
    fluss::Configuration config;
    EXPECT_EQ(config.lookup_retry_backoff_ms, 100u);
    EXPECT_EQ(config.lookup_retry_max_backoff_ms, 1000u);

    config.lookup_retry_backoff_ms = 250;
    config.lookup_retry_max_backoff_ms = 5000;
    auto ffi_config = fluss::utils::to_ffi_config(config);
    EXPECT_EQ(ffi_config.lookup_retry_backoff_ms, 250u);
    EXPECT_EQ(ffi_config.lookup_retry_max_backoff_ms, 5000u);
}

TEST(FfiConverterTest, LookupPendingOperationsConfiguration) {
    fluss::Configuration config;
    EXPECT_EQ(config.lookup_max_pending_operations, 25600u);
    config.lookup_max_pending_operations = 64;
    EXPECT_EQ(fluss::utils::to_ffi_config(config).lookup_max_pending_operations, 64u);
}

TEST(FfiConverterTest, WriterDynamicCreatePartitionConfiguration) {
    fluss::Configuration config;
    EXPECT_TRUE(config.writer_dynamic_create_partition_enabled);
    EXPECT_TRUE(fluss::utils::to_ffi_config(config).writer_dynamic_create_partition_enabled);

    config.writer_dynamic_create_partition_enabled = false;
    EXPECT_FALSE(fluss::utils::to_ffi_config(config).writer_dynamic_create_partition_enabled);
}

// --- DataType value semantics ---

TEST(DataTypeTest, DefaultNullable) { EXPECT_TRUE(DataType::Int().nullable()); }

TEST(DataTypeTest, NotNullMethod) {
    auto dt = DataType::Int().NotNull();
    EXPECT_FALSE(dt.nullable());
    EXPECT_EQ(dt.id(), TypeId::Int);
}

TEST(DataTypeTest, NotNullPreservesPrecisionScale) {
    auto dt = DataType::Decimal(10, 2).NotNull();
    EXPECT_FALSE(dt.nullable());
    EXPECT_EQ(dt.precision(), 10);
    EXPECT_EQ(dt.scale(), 2);
}

// --- Node-arena round trips ---

TEST(FfiConverterTest, SchemaAutoIncrementColumnRoundTrip) {
    auto schema = fluss::Schema::NewBuilder()
                      .AddColumn("id", DataType::Int())
                      .AddColumn("seq", DataType::BigInt())
                      .SetPrimaryKeys({"id"})
                      .SetAutoIncrementColumn("seq")
                      .Build();
    ASSERT_EQ(schema.auto_increment_columns.size(), 1u);
    EXPECT_EQ(schema.auto_increment_columns[0], "seq");

    auto back = fluss::utils::from_ffi_schema(fluss::utils::to_ffi_schema(schema));
    ASSERT_EQ(back.auto_increment_columns.size(), 1u);
    EXPECT_EQ(back.auto_increment_columns[0], "seq");
    EXPECT_EQ(back.primary_keys, schema.primary_keys);
}

TEST(FfiConverterTest, SchemaWithoutAutoIncrementColumnRoundTrip) {
    auto schema = fluss::Schema::NewBuilder()
                      .AddColumn("id", DataType::Int())
                      .SetPrimaryKeys({"id"})
                      .Build();
    EXPECT_TRUE(schema.auto_increment_columns.empty());

    auto back = fluss::utils::from_ffi_schema(fluss::utils::to_ffi_schema(schema));
    EXPECT_TRUE(back.auto_increment_columns.empty());
}

TEST(FfiConverterTest, ScalarRoundTrip) {
    Column col{"id", DataType::Int(), "primary id"};
    auto back = RoundTrip(col);
    EXPECT_EQ(back.name, "id");
    EXPECT_EQ(back.comment, "primary id");
    EXPECT_EQ(back.data_type.id(), TypeId::Int);
    EXPECT_TRUE(back.data_type.nullable());
}

TEST(FfiConverterTest, ScalarNotNullRoundTrip) {
    auto back = RoundTrip(Column{"id", DataType::Int().NotNull(), ""});
    EXPECT_EQ(back.data_type.id(), TypeId::Int);
    EXPECT_FALSE(back.data_type.nullable());
}

TEST(FfiConverterTest, DecimalPrecisionScalePreserved) {
    auto back = RoundTrip(Column{"amount", DataType::Decimal(18, 4), ""});
    EXPECT_EQ(back.data_type.id(), TypeId::Decimal);
    EXPECT_EQ(back.data_type.precision(), 18);
    EXPECT_EQ(back.data_type.scale(), 4);
}

// Non-canonical precisions are exactly what the old Arrow-schema path quantized;
// the node arena must preserve them.
TEST(FfiConverterTest, TimestampPrecisionPreserved) {
    auto back = RoundTrip(Column{"ts", DataType::Timestamp(2), ""});
    EXPECT_EQ(back.data_type.id(), TypeId::Timestamp);
    EXPECT_EQ(back.data_type.precision(), 2);

    auto ltz = RoundTrip(Column{"ts_ltz", DataType::TimestampLtz(9), ""});
    EXPECT_EQ(ltz.data_type.id(), TypeId::TimestampLtz);
    EXPECT_EQ(ltz.data_type.precision(), 9);
}

TEST(FfiConverterTest, TimePrecisionPreserved) {
    auto back = RoundTrip(Column{"t", DataType::Time(3), ""});
    EXPECT_EQ(back.data_type.id(), TypeId::Time);
    EXPECT_EQ(back.data_type.precision(), 3);
}

TEST(FfiConverterTest, CharBinaryLengthPreserved) {
    auto ch = RoundTrip(Column{"code", DataType::Char(12), ""});
    EXPECT_EQ(ch.data_type.id(), TypeId::Char);
    EXPECT_EQ(ch.data_type.precision(), 12);

    auto bin = RoundTrip(Column{"hash", DataType::Binary(32), ""});
    EXPECT_EQ(bin.data_type.id(), TypeId::Binary);
    EXPECT_EQ(bin.data_type.precision(), 32);
}

TEST(FfiConverterTest, ArrayRoundTrip) {
    auto back = RoundTrip(Column{"tags", DataType::Array(DataType::String()), ""});
    EXPECT_EQ(back.data_type.id(), TypeId::Array);
    ASSERT_NE(back.data_type.element_type(), nullptr);
    EXPECT_EQ(back.data_type.element_type()->id(), TypeId::String);
}

TEST(FfiConverterTest, NestedArrayPerLevelNullabilityRoundTrip) {
    // array<array<int NOT NULL> NOT NULL> (outer nullable)
    Column col{"nested",
               DataType::Array(DataType::Array(DataType::Int().NotNull()).NotNull()), ""};
    auto back = RoundTrip(col);
    EXPECT_TRUE(back.data_type.nullable());
    ASSERT_NE(back.data_type.element_type(), nullptr);
    EXPECT_FALSE(back.data_type.element_type()->nullable());
    ASSERT_NE(back.data_type.element_type()->element_type(), nullptr);
    EXPECT_EQ(back.data_type.element_type()->element_type()->id(), TypeId::Int);
    EXPECT_FALSE(back.data_type.element_type()->element_type()->nullable());
}

TEST(FfiConverterTest, MapRoundTrip) {
    Column col{"attrs", DataType::Map(DataType::String(), DataType::Int().NotNull()), ""};
    auto back = RoundTrip(col);
    EXPECT_EQ(back.data_type.id(), TypeId::Map);
    ASSERT_NE(back.data_type.key_type(), nullptr);
    ASSERT_NE(back.data_type.value_type(), nullptr);
    EXPECT_EQ(back.data_type.key_type()->id(), TypeId::String);
    EXPECT_EQ(back.data_type.value_type()->id(), TypeId::Int);
    EXPECT_FALSE(back.data_type.value_type()->nullable());
}

TEST(FfiConverterTest, RowRoundTrip) {
    Column col{"profile",
               DataType::Row({{"age", DataType::Int().NotNull()}, {"city", DataType::String()}}),
               "user profile"};
    auto back = RoundTrip(col);
    EXPECT_EQ(back.comment, "user profile");
    EXPECT_EQ(back.data_type.id(), TypeId::Row);
    ASSERT_EQ(back.data_type.field_count(), 2u);
    EXPECT_EQ(back.data_type.field_name(0), "age");
    ASSERT_NE(back.data_type.field_type(0), nullptr);
    EXPECT_EQ(back.data_type.field_type(0)->id(), TypeId::Int);
    EXPECT_FALSE(back.data_type.field_type(0)->nullable());
    EXPECT_EQ(back.data_type.field_name(1), "city");
    EXPECT_EQ(back.data_type.field_type(1)->id(), TypeId::String);
    EXPECT_TRUE(back.data_type.field_type(1)->nullable());
}

// array<map<string, row<amount: decimal(18,4), ts: timestamp(3)>>> — every kind
// of nesting plus precision-bearing leaves, round-tripped exactly.
TEST(FfiConverterTest, DeeplyNestedRoundTrip) {
    auto row = DataType::Row({{"amount", DataType::Decimal(18, 4)}, {"ts", DataType::Timestamp(3)}});
    Column col{"events", DataType::Array(DataType::Map(DataType::String(), std::move(row))), ""};
    auto back = RoundTrip(col);

    ASSERT_EQ(back.data_type.id(), TypeId::Array);
    const DataType* map = back.data_type.element_type();
    ASSERT_NE(map, nullptr);
    ASSERT_EQ(map->id(), TypeId::Map);
    EXPECT_EQ(map->key_type()->id(), TypeId::String);
    const DataType* inner = map->value_type();
    ASSERT_NE(inner, nullptr);
    ASSERT_EQ(inner->id(), TypeId::Row);
    ASSERT_EQ(inner->field_count(), 2u);
    EXPECT_EQ(inner->field_name(0), "amount");
    EXPECT_EQ(inner->field_type(0)->precision(), 18);
    EXPECT_EQ(inner->field_type(0)->scale(), 4);
    EXPECT_EQ(inner->field_name(1), "ts");
    EXPECT_EQ(inner->field_type(1)->precision(), 3);
}

TEST(FfiConverterTest, NodeArenaShape) {
    EXPECT_EQ(fluss::utils::to_ffi_column(Column{"a", DataType::Int(), ""}).type_nodes.size(), 1u);
    EXPECT_EQ(
        fluss::utils::to_ffi_column(Column{"a", DataType::Array(DataType::Int()), ""}).type_nodes.size(),
        2u);
    EXPECT_EQ(fluss::utils::to_ffi_column(
                  Column{"a", DataType::Map(DataType::String(), DataType::Int()), ""})
                  .type_nodes.size(),
              3u);
    EXPECT_EQ(fluss::utils::to_ffi_column(
                  Column{"a", DataType::Row({{"x", DataType::Int()}, {"y", DataType::String()}}), ""})
                  .type_nodes.size(),
              3u);
}

// --- Decoder rejects malformed arenas ---

TEST(FfiConverterTest, RejectsEmptyTypeTree) {
    fluss::ffi::FfiColumn col;
    col.name = rust::String("broken");
    col.comment = rust::String("");
    EXPECT_THROW((void)fluss::utils::from_ffi_column(col), std::runtime_error);
}

TEST(FfiConverterTest, RejectsUnknownTypeId) {
    fluss::ffi::FfiColumn col;
    col.name = rust::String("broken");
    col.comment = rust::String("");
    col.type_nodes.push_back(Node(999));
    EXPECT_THROW((void)fluss::utils::from_ffi_column(col), std::runtime_error);
}

TEST(FfiConverterTest, RejectsTrailingNodes) {
    fluss::ffi::FfiColumn col;
    col.name = rust::String("broken");
    col.comment = rust::String("");
    col.type_nodes.push_back(Node(static_cast<int32_t>(TypeId::Int)));
    col.type_nodes.push_back(Node(static_cast<int32_t>(TypeId::Int)));
    EXPECT_THROW((void)fluss::utils::from_ffi_column(col), std::runtime_error);
}

TEST(FfiConverterTest, RejectsRowMissingField) {
    fluss::ffi::FfiColumn col;
    col.name = rust::String("broken");
    col.comment = rust::String("");
    // ROW claims two fields but only one follows.
    col.type_nodes.push_back(Node(static_cast<int32_t>(TypeId::Row), /*child_count=*/2));
    col.type_nodes.push_back(Node(static_cast<int32_t>(TypeId::Int), 0, true, 0, 0, "x"));
    EXPECT_THROW((void)fluss::utils::from_ffi_column(col), std::runtime_error);
}

TEST(NestedWriterTest, AcceptsMatchingTypes) {
    auto row = DataType::Row({{"a", DataType::Int()}});
    fluss::ArrayWriter rows(1, DataType::Array(row));
    EXPECT_NO_THROW(rows.SetArray(0, fluss::ArrayWriter(1, row)));

    auto map = DataType::Map(DataType::String(), DataType::Int());
    fluss::ArrayWriter maps(1, DataType::Array(map));
    EXPECT_NO_THROW(maps.SetArray(0, fluss::ArrayWriter(1, map)));

    // The outer type goes through Arrow, the inner one doesn't.
    for (const auto& type : {DataType::Char(5), DataType::Timestamp(4), DataType::TimestampLtz(1),
                             DataType::Binary(4), DataType::Int().NotNull()}) {
        fluss::MapWriter outer(1, DataType::String(), DataType::Map(DataType::String(), type));
        EXPECT_NO_THROW(outer.SetValueMap(fluss::MapWriter(1, DataType::String(), type)));
    }
}

TEST(NestedWriterTest, RejectsOtherTypes) {
    fluss::ArrayWriter ints(2, DataType::Int());
    ints.SetInt32(0, 1);
    ints.SetInt32(1, 2);
    fluss::MapWriter arrays(1, DataType::String(), DataType::Array(DataType::BigInt()));
    EXPECT_THROW(arrays.SetValueArray(std::move(ints)), std::exception);

    auto map = DataType::Map(DataType::String(), DataType::BigInt());
    fluss::ArrayWriter array_of_maps(1, map);
    EXPECT_THROW(array_of_maps.SetMap(0, fluss::MapWriter(1, DataType::String(), DataType::Int())),
                 std::exception);
    fluss::MapWriter map_of_maps(1, DataType::String(), map);
    EXPECT_THROW(
        map_of_maps.SetValueMap(fluss::MapWriter(1, DataType::String(), DataType::Int())),
        std::exception);
}
