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

#include <arrow/c/bridge.h>
#include <arrow/type.h>
#include <arrow/util/key_value_metadata.h>

#include <memory>
#include <stdexcept>
#include <string>
#include <vector>

#include "fluss.hpp"

namespace fluss {
namespace detail {

inline arrow::TimeUnit::type arrow_time_unit(int32_t precision) {
    if (precision <= 0) return arrow::TimeUnit::SECOND;
    if (precision <= 3) return arrow::TimeUnit::MILLI;
    if (precision <= 6) return arrow::TimeUnit::MICRO;
    return arrow::TimeUnit::NANO;
}

inline std::shared_ptr<arrow::Field> to_arrow_field(const std::string& name, const DataType& dt);

inline std::shared_ptr<arrow::DataType> to_arrow_type(const DataType& dt) {
    switch (dt.id()) {
        case TypeId::Boolean:
            return arrow::boolean();
        case TypeId::TinyInt:
            return arrow::int8();
        case TypeId::SmallInt:
            return arrow::int16();
        case TypeId::Int:
            return arrow::int32();
        case TypeId::BigInt:
            return arrow::int64();
        case TypeId::Float:
            return arrow::float32();
        case TypeId::Double:
            return arrow::float64();
        case TypeId::String:
        case TypeId::Char:
            return arrow::utf8();
        case TypeId::Bytes:
            return arrow::binary();
        case TypeId::Variant:
            return arrow::struct_({arrow::field("metadata", arrow::binary(), false),
                                   arrow::field("value", arrow::binary(), true)});
        case TypeId::Binary:
            return arrow::fixed_size_binary(dt.precision());
        case TypeId::Decimal:
            return arrow::decimal128(dt.precision(), dt.scale());
        case TypeId::Date:
            return arrow::date32();
        case TypeId::Time: {
            auto unit = arrow_time_unit(dt.precision());
            return (unit == arrow::TimeUnit::SECOND || unit == arrow::TimeUnit::MILLI)
                       ? arrow::time32(unit)
                       : arrow::time64(unit);
        }
        case TypeId::Timestamp:
            return arrow::timestamp(arrow_time_unit(dt.precision()));
        case TypeId::TimestampLtz:
            return arrow::timestamp(arrow_time_unit(dt.precision()), "UTC");
        case TypeId::Array: {
            const DataType* elem = dt.element_type();
            if (!elem) throw std::runtime_error("ARRAY DataType is missing its element type");
            return arrow::list(to_arrow_field("element", *elem));
        }
        case TypeId::Map: {
            const DataType* k = dt.key_type();
            const DataType* v = dt.value_type();
            if (!k || !v) throw std::runtime_error("MAP DataType is missing its key/value type");
            return std::make_shared<arrow::MapType>(to_arrow_field("key", k->NotNull()),
                                                    to_arrow_field("value", *v));
        }
        case TypeId::Row: {
            std::vector<std::shared_ptr<arrow::Field>> fields;
            fields.reserve(dt.field_count());
            for (size_t i = 0; i < dt.field_count(); i++) {
                const DataType* ft = dt.field_type(i);
                fields.push_back(to_arrow_field(dt.field_name(i), *ft));
            }
            return arrow::struct_(std::move(fields));
        }
        default:
            throw std::runtime_error("Unsupported DataType for Arrow lowering");
    }
}

/// Arrow attaches extension metadata to the field, including nested array and map children.
inline std::shared_ptr<arrow::Field> to_arrow_field(const std::string& name, const DataType& dt) {
    auto field = arrow::field(name, to_arrow_type(dt), dt.nullable());
    if (dt.id() != TypeId::Variant) return field;
    return field->WithMetadata(arrow::key_value_metadata(
        {"ARROW:extension:name", "ARROW:extension:metadata"}, {"arrow.parquet.variant", ""}));
}

/// True if the type is (or nests) a MAP/ROW. The data-writer path uses this to
/// route compound element/key/value types through Arrow; array-of-scalar uses
/// the flat writer path.
inline bool is_compound(const DataType& dt) {
    switch (dt.id()) {
        case TypeId::Map:
        case TypeId::Row:
            return true;
        case TypeId::Array: {
            const DataType* elem = dt.element_type();
            return elem != nullptr && is_compound(*elem);
        }
        default:
            return false;
    }
}

/// Exports an Arrow schema to a heap FFI_ArrowSchema; the Rust bridge takes
/// ownership of the returned pointer. Throws on failure.
inline size_t export_arrow_schema(const arrow::Schema& schema) {
    ArrowSchema c_schema;
    auto status = arrow::ExportSchema(schema, &c_schema);
    if (!status.ok()) {
        throw std::runtime_error("Failed to export Arrow schema: " + status.ToString());
    }
    return reinterpret_cast<size_t>(new ArrowSchema(std::move(c_schema)));
}

}  // namespace detail
}  // namespace fluss
