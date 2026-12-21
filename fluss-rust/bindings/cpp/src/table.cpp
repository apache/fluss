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

#include <arrow/c/bridge.h>

#include <algorithm>
#include <cassert>
#include <cstdio>
#include <ctime>
#include <deque>
#include <functional>

#include "ffi_converter.hpp"
#include "fluss.hpp"
#include "lib.rs.h"
#include "rust/cxx.h"
#include "type_lowering.hpp"
// todo:  bindings/cpp/BUILD.bazel still doesn't declare Arrow include/link dependencies.
// In environments where Bazel does not already have Arrow available, this will fail at compile/link
// time.
#include <arrow/record_batch.h>
#include <arrow/type.h>

namespace fluss {

LookupCompletion::~LookupCompletion() = default;
LookupCompletion::LookupCompletion(LookupCompletion&&) noexcept = default;
LookupCompletion& LookupCompletion::operator=(LookupCompletion&&) noexcept = default;

PrefixLookupCompletion::~PrefixLookupCompletion() = default;
PrefixLookupCompletion::PrefixLookupCompletion(PrefixLookupCompletion&&) noexcept = default;
PrefixLookupCompletion& PrefixLookupCompletion::operator=(PrefixLookupCompletion&&) noexcept =
    default;

static constexpr int kSecondsPerDay = 24 * 60 * 60;

static std::time_t timegm_utc(std::tm* tm) {
#if defined(_WIN32)
    return _mkgmtime(tm);
#else
    return ::timegm(tm);
#endif
}

static std::tm gmtime_utc(std::time_t epoch_seconds) {
    std::tm tm{};
#if defined(_WIN32)
    gmtime_s(&tm, &epoch_seconds);
#else
    ::gmtime_r(&epoch_seconds, &tm);
#endif
    return tm;
}

Date Date::FromYMD(int year, int month, int day) {
    std::tm tm{};
    tm.tm_year = year - 1900;
    tm.tm_mon = month - 1;
    tm.tm_mday = day;
    std::time_t epoch_seconds = timegm_utc(&tm);
    return {static_cast<int32_t>(epoch_seconds / kSecondsPerDay)};
}

int Date::Year() const {
    std::time_t epoch_seconds = static_cast<std::time_t>(days_since_epoch) * kSecondsPerDay;
    std::tm tm = gmtime_utc(epoch_seconds);
    return tm.tm_year + 1900;
}

int Date::Month() const {
    std::time_t epoch_seconds = static_cast<std::time_t>(days_since_epoch) * kSecondsPerDay;
    std::tm tm = gmtime_utc(epoch_seconds);
    return tm.tm_mon + 1;
}

int Date::Day() const {
    std::time_t epoch_seconds = static_cast<std::time_t>(days_since_epoch) * kSecondsPerDay;
    std::tm tm = gmtime_utc(epoch_seconds);
    return tm.tm_mday;
}

PredicateLiteral::PredicateLiteral(bool value)
    : literal_type_(ffi::FfiPredicateLiteralType::Boolean), boolean_value_(value) {}

PredicateLiteral::PredicateLiteral(int32_t value)
    : literal_type_(ffi::FfiPredicateLiteralType::Int32), integer_value_(value) {}

PredicateLiteral::PredicateLiteral(int64_t value)
    : literal_type_(ffi::FfiPredicateLiteralType::Int64), integer_value_(value) {}

PredicateLiteral::PredicateLiteral(float value)
    : literal_type_(ffi::FfiPredicateLiteralType::Float32), floating_value_(value) {}

PredicateLiteral::PredicateLiteral(double value)
    : literal_type_(ffi::FfiPredicateLiteralType::Float64), floating_value_(value) {}

PredicateLiteral::PredicateLiteral(const char* value) : PredicateLiteral(std::string(value)) {}

PredicateLiteral::PredicateLiteral(std::string value)
    : literal_type_(ffi::FfiPredicateLiteralType::String), string_value_(std::move(value)) {}

PredicateLiteral::PredicateLiteral(std::vector<uint8_t> value)
    : literal_type_(ffi::FfiPredicateLiteralType::Bytes), bytes_value_(std::move(value)) {}

PredicateLiteral::PredicateLiteral(Date value)
    : literal_type_(ffi::FfiPredicateLiteralType::Date), integer_value_(value.days_since_epoch) {}

PredicateLiteral::PredicateLiteral(Time value)
    : literal_type_(ffi::FfiPredicateLiteralType::Time),
      integer_value_(value.millis_since_midnight) {}

PredicateLiteral::PredicateLiteral(ffi::FfiPredicateLiteralType literal_type)
    : literal_type_(literal_type) {}

PredicateLiteral PredicateLiteral::Null() {
    return PredicateLiteral(ffi::FfiPredicateLiteralType::Null);
}

PredicateLiteral PredicateLiteral::Decimal(std::string value) {
    PredicateLiteral literal(ffi::FfiPredicateLiteralType::Decimal);
    literal.string_value_ = std::move(value);
    return literal;
}

PredicateLiteral PredicateLiteral::TimestampNtz(Timestamp value) {
    PredicateLiteral literal(ffi::FfiPredicateLiteralType::TimestampNtz);
    literal.timestamp_value_ = value;
    return literal;
}

PredicateLiteral PredicateLiteral::TimestampLtz(Timestamp value) {
    PredicateLiteral literal(ffi::FfiPredicateLiteralType::TimestampLtz);
    literal.timestamp_value_ = value;
    return literal;
}

struct Predicate::Node {
    ffi::FfiPredicateNodeType node_type{ffi::FfiPredicateNodeType::Leaf};
    ffi::FfiPredicateLeafFunction leaf_function{ffi::FfiPredicateLeafFunction::Equal};
    ffi::FfiPredicateCompoundFunction compound_function{ffi::FfiPredicateCompoundFunction::And};
    std::string field;
    std::vector<PredicateLiteral> literals;
    std::vector<std::shared_ptr<const Node>> children;
};

Predicate::Predicate(std::shared_ptr<const Node> root) : root_(std::move(root)) {}

Predicate Predicate::And(Predicate other) const {
    auto node = std::make_shared<Node>();
    node->node_type = ffi::FfiPredicateNodeType::Compound;
    node->compound_function = ffi::FfiPredicateCompoundFunction::And;
    if (root_->node_type == ffi::FfiPredicateNodeType::Compound &&
        root_->compound_function == node->compound_function) {
        node->children = root_->children;
    } else {
        node->children.push_back(root_);
    }
    node->children.push_back(std::move(other.root_));
    return Predicate(std::move(node));
}

Predicate Predicate::Or(Predicate other) const {
    auto node = std::make_shared<Node>();
    node->node_type = ffi::FfiPredicateNodeType::Compound;
    node->compound_function = ffi::FfiPredicateCompoundFunction::Or;
    if (root_->node_type == ffi::FfiPredicateNodeType::Compound &&
        root_->compound_function == node->compound_function) {
        node->children = root_->children;
    } else {
        node->children.push_back(root_);
    }
    node->children.push_back(std::move(other.root_));
    return Predicate(std::move(node));
}

Predicate ColumnRef::Leaf(ffi::FfiPredicateLeafFunction function,
                          std::vector<PredicateLiteral> literals) const {
    auto node = std::make_shared<Predicate::Node>();
    node->node_type = ffi::FfiPredicateNodeType::Leaf;
    node->leaf_function = function;
    node->field = name_;
    node->literals = std::move(literals);
    return Predicate(std::move(node));
}

Predicate ColumnRef::Equal(PredicateLiteral value) const {
    return Leaf(ffi::FfiPredicateLeafFunction::Equal, {std::move(value)});
}

Predicate ColumnRef::NotEqual(PredicateLiteral value) const {
    return Leaf(ffi::FfiPredicateLeafFunction::NotEqual, {std::move(value)});
}

Predicate ColumnRef::LessThan(PredicateLiteral value) const {
    return Leaf(ffi::FfiPredicateLeafFunction::LessThan, {std::move(value)});
}

Predicate ColumnRef::LessOrEqual(PredicateLiteral value) const {
    return Leaf(ffi::FfiPredicateLeafFunction::LessOrEqual, {std::move(value)});
}

Predicate ColumnRef::GreaterThan(PredicateLiteral value) const {
    return Leaf(ffi::FfiPredicateLeafFunction::GreaterThan, {std::move(value)});
}

Predicate ColumnRef::GreaterOrEqual(PredicateLiteral value) const {
    return Leaf(ffi::FfiPredicateLeafFunction::GreaterOrEqual, {std::move(value)});
}

Predicate ColumnRef::IsNull() const { return Leaf(ffi::FfiPredicateLeafFunction::IsNull, {}); }

Predicate ColumnRef::IsNotNull() const {
    return Leaf(ffi::FfiPredicateLeafFunction::IsNotNull, {});
}

Predicate ColumnRef::StartsWith(std::string prefix) const {
    return Leaf(ffi::FfiPredicateLeafFunction::StartsWith, {PredicateLiteral(std::move(prefix))});
}

Predicate ColumnRef::Contains(std::string infix) const {
    return Leaf(ffi::FfiPredicateLeafFunction::Contains, {PredicateLiteral(std::move(infix))});
}

Predicate ColumnRef::EndsWith(std::string suffix) const {
    return Leaf(ffi::FfiPredicateLeafFunction::EndsWith, {PredicateLiteral(std::move(suffix))});
}

Predicate ColumnRef::In(std::vector<PredicateLiteral> values) const {
    return Leaf(ffi::FfiPredicateLeafFunction::In, std::move(values));
}

Predicate ColumnRef::NotIn(std::vector<PredicateLiteral> values) const {
    return Leaf(ffi::FfiPredicateLeafFunction::NotIn, std::move(values));
}

// NOLINTNEXTLINE(cppcoreguidelines-macro-usage)
#define CHECK_INNER(name)                                                                 \
    do {                                                                                  \
        if (!inner_) throw std::logic_error(name ": not available (moved-from or null)"); \
    } while (0)

namespace {

ffi::ArrayWriterInner* make_array_writer_arrow(size_t size, std::shared_ptr<arrow::Field> element) {
    auto schema = arrow::schema({std::move(element)});
    return ffi::new_array_writer_arrow(size, detail::export_arrow_schema(*schema)).into_raw();
}

ffi::MapWriterInner* make_map_writer_arrow(size_t capacity, std::shared_ptr<arrow::Field> key,
                                           std::shared_ptr<arrow::Field> value) {
    auto schema = arrow::schema({std::move(key), std::move(value)});
    return ffi::new_map_writer_arrow(capacity, detail::export_arrow_schema(*schema)).into_raw();
}

}  // namespace

// ============================================================================
// ArrayWriter — builder for array values backed by Rust ArrayWriterInner
// ============================================================================

ArrayWriter::ArrayWriter(size_t size, DataType element_type) : element_type_(std::move(element_type)) {
    if (detail::is_compound(element_type_)) {
        inner_ = make_array_writer_arrow(size, detail::to_arrow_field("element", element_type_));
        return;
    }

    auto flat = utils::flatten_array_type(element_type_);
    int32_t leaf_type_id = flat.nesting > 0 ? flat.leaf_type : static_cast<int32_t>(element_type_.id());
    uint32_t leaf_precision = static_cast<uint32_t>(flat.nesting > 0 ? flat.leaf_precision
                                                                      : element_type_.precision());
    uint32_t leaf_scale = static_cast<uint32_t>(flat.nesting > 0 ? flat.leaf_scale : element_type_.scale());
    uint32_t array_nesting = static_cast<uint32_t>(flat.nesting);

    auto box = ffi::new_array_writer(size, leaf_type_id, leaf_precision, leaf_scale, array_nesting);
    inner_ = box.into_raw();
}

ArrayWriter::ArrayWriter(size_t size, std::shared_ptr<arrow::DataType> element_type)
    : element_type_(DataType::Int()) {  // placeholder; Rust holds the real element type
    inner_ = make_array_writer_arrow(size, arrow::field("element", std::move(element_type)));
}

ArrayWriter::~ArrayWriter() noexcept { Destroy(); }

void ArrayWriter::Destroy() noexcept {
    if (inner_) {
        rust::Box<ffi::ArrayWriterInner>::from_raw(inner_);
        inner_ = nullptr;
    }
}

ArrayWriter::ArrayWriter(ArrayWriter&& other) noexcept
    : inner_(other.inner_), element_type_(std::move(other.element_type_)) {
    other.inner_ = nullptr;
}

ArrayWriter& ArrayWriter::operator=(ArrayWriter&& other) noexcept {
    if (this != &other) {
        Destroy();
        inner_ = other.inner_;
        element_type_ = std::move(other.element_type_);
        other.inner_ = nullptr;
    }
    return *this;
}

bool ArrayWriter::Available() const { return inner_ != nullptr; }

size_t ArrayWriter::Size() const noexcept {
    assert(inner_ && "ArrayWriter::Size called on moved-from instance");
    return inner_->aw_size();
}

// NOLINTNEXTLINE(cppcoreguidelines-macro-usage)
#define CHECK_AW(name)                                                                    \
    do {                                                                                  \
        if (!inner_) throw std::logic_error(name ": not available (moved-from or null)"); \
    } while (0)

void ArrayWriter::SetNull(size_t idx) { CHECK_AW("ArrayWriter"); inner_->aw_set_null(idx); }
void ArrayWriter::SetBool(size_t idx, bool v) { CHECK_AW("ArrayWriter"); inner_->aw_set_bool(idx, v); }
void ArrayWriter::SetInt32(size_t idx, int32_t v) { CHECK_AW("ArrayWriter"); inner_->aw_set_i32(idx, v); }
void ArrayWriter::SetInt64(size_t idx, int64_t v) { CHECK_AW("ArrayWriter"); inner_->aw_set_i64(idx, v); }
void ArrayWriter::SetFloat32(size_t idx, float v) { CHECK_AW("ArrayWriter"); inner_->aw_set_f32(idx, v); }
void ArrayWriter::SetFloat64(size_t idx, double v) { CHECK_AW("ArrayWriter"); inner_->aw_set_f64(idx, v); }

void ArrayWriter::SetString(size_t idx, const std::string& v) {
    CHECK_AW("ArrayWriter");
    inner_->aw_set_str(idx, v);
}

static ffi::FfiVariantView ffi_variant(VariantView v) {
    return {{reinterpret_cast<const uint8_t*>(v.metadata.data()), v.metadata.size()},
            {reinterpret_cast<const uint8_t*>(v.value.data()), v.value.size()}};
}

static Variant owned_variant(const ffi::FfiVariant& v) {
    return {{reinterpret_cast<const char*>(v.metadata.data()), v.metadata.size()},
            {reinterpret_cast<const char*>(v.value.data()), v.value.size()}};
}

Variant Variant::FromJson(std::string_view json) {
    return owned_variant(ffi::variant_from_json(rust::Str(json.data(), json.size())));
}

std::optional<Variant> VariantView::GetField(std::string_view name) const {
    auto child = ffi::variant_field(ffi_variant(*this), rust::Str(name.data(), name.size()));
    if (child.value.empty()) return std::nullopt;
    return owned_variant(child);
}

std::optional<Variant> VariantView::GetElement(size_t index) const {
    auto child = ffi::variant_element(ffi_variant(*this), index);
    if (child.value.empty()) return std::nullopt;
    return owned_variant(child);
}

std::string VariantView::ToJson() const {
    return std::string(ffi::variant_to_json(ffi_variant(*this)));
}

void ArrayWriter::SetVariant(size_t idx, VariantView v) {
    CHECK_AW("ArrayWriter");
    inner_->aw_set_variant(idx, ffi_variant(v));
}

void ArrayWriter::SetBytes(size_t idx, const std::vector<uint8_t>& v) {
    CHECK_AW("ArrayWriter");
    inner_->aw_set_bytes(idx, rust::Slice<const uint8_t>(v.data(), v.size()));
}

void ArrayWriter::SetDate(size_t idx, fluss::Date d) {
    CHECK_AW("ArrayWriter");
    inner_->aw_set_date(idx, d.days_since_epoch);
}

void ArrayWriter::SetTime(size_t idx, fluss::Time t) {
    CHECK_AW("ArrayWriter");
    inner_->aw_set_time(idx, t.millis_since_midnight);
}

void ArrayWriter::SetTimestampNtz(size_t idx, fluss::Timestamp ts) {
    CHECK_AW("ArrayWriter");
    inner_->aw_set_ts_ntz(idx, ts.epoch_millis, ts.nano_of_millisecond);
}

void ArrayWriter::SetTimestampLtz(size_t idx, fluss::Timestamp ts) {
    CHECK_AW("ArrayWriter");
    inner_->aw_set_ts_ltz(idx, ts.epoch_millis, ts.nano_of_millisecond);
}

void ArrayWriter::SetDecimal(size_t idx, const std::string& value) {
    CHECK_AW("ArrayWriter");
    inner_->aw_set_decimal_str(idx, value);
}

void ArrayWriter::SetArray(size_t idx, ArrayWriter&& nested) {
    CHECK_AW("ArrayWriter");
    if (!nested.inner_) {
        throw std::logic_error("ArrayWriter::SetArray: nested writer not available");
    }
    inner_->aw_set_array(idx, *nested.inner_);
    nested.Destroy();
}

void ArrayWriter::SetRow(size_t idx, GenericRow&& row) {
    CHECK_AW("ArrayWriter");
    if (!row.inner_) {
        throw std::logic_error("ArrayWriter::SetRow: nested row not available");
    }
    inner_->aw_set_row(idx, *row.inner_);
}

void ArrayWriter::SetMap(size_t idx, MapWriter&& map) {
    CHECK_AW("ArrayWriter");
    if (!map.inner_) {
        throw std::logic_error("ArrayWriter::SetMap: nested map not available");
    }
    inner_->aw_set_map(idx, *map.inner_);
    map.Destroy();
}

// ============================================================================
// MapWriter — builder for map values backed by Rust MapWriterInner
// ============================================================================

MapWriter::MapWriter(size_t capacity, DataType key_type, DataType value_type)
    : key_type_(std::move(key_type)), value_type_(std::move(value_type)) {
    if (detail::is_compound(key_type_) || detail::is_compound(value_type_)) {
        inner_ = make_map_writer_arrow(capacity, detail::to_arrow_field("key", key_type_.NotNull()),
                                       detail::to_arrow_field("value", value_type_));
        return;
    }

    // Keys are scalar; values may be a (possibly nested) ARRAY, so flatten them.
    auto value_flat = utils::flatten_array_type(value_type_);
    int32_t value_leaf = value_flat.nesting > 0 ? value_flat.leaf_type
                                                : static_cast<int32_t>(value_type_.id());
    uint32_t value_precision = static_cast<uint32_t>(
        value_flat.nesting > 0 ? value_flat.leaf_precision : value_type_.precision());
    uint32_t value_scale = static_cast<uint32_t>(
        value_flat.nesting > 0 ? value_flat.leaf_scale : value_type_.scale());
    uint32_t value_nesting = static_cast<uint32_t>(value_flat.nesting);

    auto box = ffi::new_map_writer(capacity,
                                   static_cast<int32_t>(key_type_.id()),
                                   static_cast<uint32_t>(key_type_.precision()),
                                   static_cast<uint32_t>(key_type_.scale()),
                                   value_leaf, value_precision, value_scale, value_nesting);
    inner_ = box.into_raw();
}

MapWriter::MapWriter(size_t capacity, std::shared_ptr<arrow::DataType> key_type,
                     std::shared_ptr<arrow::DataType> value_type)
    : key_type_(DataType::Int()), value_type_(DataType::Int()) {
    // Placeholders above; Rust holds the real key/value types.
    inner_ = make_map_writer_arrow(capacity, arrow::field("key", std::move(key_type), false),
                                   arrow::field("value", std::move(value_type)));
}

MapWriter::~MapWriter() noexcept { Destroy(); }

void MapWriter::Destroy() noexcept {
    if (inner_) {
        rust::Box<ffi::MapWriterInner>::from_raw(inner_);
        inner_ = nullptr;
    }
}

MapWriter::MapWriter(MapWriter&& other) noexcept
    : inner_(other.inner_),
      key_type_(std::move(other.key_type_)),
      value_type_(std::move(other.value_type_)) {
    other.inner_ = nullptr;
}

MapWriter& MapWriter::operator=(MapWriter&& other) noexcept {
    if (this != &other) {
        Destroy();
        inner_ = other.inner_;
        key_type_ = std::move(other.key_type_);
        value_type_ = std::move(other.value_type_);
        other.inner_ = nullptr;
    }
    return *this;
}

bool MapWriter::Available() const { return inner_ != nullptr; }

void MapWriter::SetKeyBool(bool k) { CHECK_AW("MapWriter"); inner_->mw_key_bool(k); }
void MapWriter::SetKeyInt32(int32_t k) { CHECK_AW("MapWriter"); inner_->mw_key_i32(k); }
void MapWriter::SetKeyInt64(int64_t k) { CHECK_AW("MapWriter"); inner_->mw_key_i64(k); }
void MapWriter::SetKeyFloat32(float k) { CHECK_AW("MapWriter"); inner_->mw_key_f32(k); }
void MapWriter::SetKeyFloat64(double k) { CHECK_AW("MapWriter"); inner_->mw_key_f64(k); }
void MapWriter::SetKeyString(const std::string& k) { CHECK_AW("MapWriter"); inner_->mw_key_str(k); }
void MapWriter::SetKeyVariant(VariantView v) {
    CHECK_AW("MapWriter");
    inner_->mw_key_variant(ffi_variant(v));
}

void MapWriter::SetValueVariant(VariantView v) {
    CHECK_AW("MapWriter");
    inner_->mw_value_variant(ffi_variant(v));
}

void MapWriter::SetKeyBytes(const std::vector<uint8_t>& k) {
    CHECK_AW("MapWriter");
    inner_->mw_key_bytes(rust::Slice<const uint8_t>(k.data(), k.size()));
}
void MapWriter::SetKeyDate(fluss::Date k) { CHECK_AW("MapWriter"); inner_->mw_key_date(k.days_since_epoch); }
void MapWriter::SetKeyTime(fluss::Time k) {
    CHECK_AW("MapWriter");
    inner_->mw_key_time(k.millis_since_midnight);
}
void MapWriter::SetKeyTimestamp(fluss::Timestamp k) {
    CHECK_AW("MapWriter");
    inner_->mw_key_timestamp(k.epoch_millis, k.nano_of_millisecond);
}
void MapWriter::SetKeyDecimal(const std::string& k) { CHECK_AW("MapWriter"); inner_->mw_key_decimal_str(k); }

void MapWriter::SetValueNull() { CHECK_AW("MapWriter"); inner_->mw_value_null(); }
void MapWriter::SetValueBool(bool v) { CHECK_AW("MapWriter"); inner_->mw_value_bool(v); }
void MapWriter::SetValueInt32(int32_t v) { CHECK_AW("MapWriter"); inner_->mw_value_i32(v); }
void MapWriter::SetValueInt64(int64_t v) { CHECK_AW("MapWriter"); inner_->mw_value_i64(v); }
void MapWriter::SetValueFloat32(float v) { CHECK_AW("MapWriter"); inner_->mw_value_f32(v); }
void MapWriter::SetValueFloat64(double v) { CHECK_AW("MapWriter"); inner_->mw_value_f64(v); }
void MapWriter::SetValueString(const std::string& v) { CHECK_AW("MapWriter"); inner_->mw_value_str(v); }
void MapWriter::SetValueBytes(const std::vector<uint8_t>& v) {
    CHECK_AW("MapWriter");
    inner_->mw_value_bytes(rust::Slice<const uint8_t>(v.data(), v.size()));
}
void MapWriter::SetValueDate(fluss::Date v) { CHECK_AW("MapWriter"); inner_->mw_value_date(v.days_since_epoch); }
void MapWriter::SetValueTime(fluss::Time v) {
    CHECK_AW("MapWriter");
    inner_->mw_value_time(v.millis_since_midnight);
}
void MapWriter::SetValueTimestamp(fluss::Timestamp v) {
    CHECK_AW("MapWriter");
    inner_->mw_value_timestamp(v.epoch_millis, v.nano_of_millisecond);
}
void MapWriter::SetValueDecimal(const std::string& v) {
    CHECK_AW("MapWriter");
    inner_->mw_value_decimal_str(v);
}
void MapWriter::SetValueRow(GenericRow&& v) {
    CHECK_AW("MapWriter");
    if (!v.inner_) {
        throw std::logic_error("MapWriter::SetValueRow: nested row not available");
    }
    inner_->mw_value_row(*v.inner_);
}
void MapWriter::SetValueMap(MapWriter&& v) {
    CHECK_AW("MapWriter");
    if (!v.inner_) {
        throw std::logic_error("MapWriter::SetValueMap: nested map not available");
    }
    inner_->mw_value_map(*v.inner_);
    v.Destroy();
}
void MapWriter::SetValueArray(ArrayWriter&& v) {
    CHECK_AW("MapWriter");
    if (!v.inner_) {
        throw std::logic_error("MapWriter::SetValueArray: nested array not available");
    }
    inner_->mw_value_array(*v.inner_);
    v.Destroy();
}

void MapWriter::Commit() { CHECK_AW("MapWriter"); inner_->mw_commit(); }

// ============================================================================
// Value — one recursive handle for complex (ARRAY/MAP/ROW) reads
// ============================================================================

Value::~Value() noexcept { Destroy(); }

void Value::Destroy() noexcept {
    if (inner_) {
        rust::Box<ffi::ValueInner>::from_raw(inner_);
        inner_ = nullptr;
    }
}

Value::Value(Value&& other) noexcept : inner_(other.inner_) { other.inner_ = nullptr; }

Value& Value::operator=(Value&& other) noexcept {
    if (this != &other) {
        Destroy();
        inner_ = other.inner_;
        other.inner_ = nullptr;
    }
    return *this;
}

// NOLINTNEXTLINE(cppcoreguidelines-macro-usage)
#define CHECK_VALUE()                                                                  \
    do {                                                                               \
        if (!inner_) throw std::logic_error("Value: not available (moved-from)");      \
    } while (0)

static VariantView variant_view(const ffi::FfiVariantView& v) {
    return {{reinterpret_cast<const char*>(v.metadata.data()), v.metadata.size()},
            {reinterpret_cast<const char*>(v.value.data()), v.value.size()}};
}

TypeId Value::Type() const noexcept {
    assert(inner_ && "Value::Type called on moved-from instance");
    return static_cast<TypeId>(inner_->v_type());
}
bool Value::IsNull() const noexcept {
    assert(inner_ && "Value::IsNull called on moved-from instance");
    return inner_->v_is_null();
}
bool Value::GetBool() const { CHECK_VALUE(); return inner_->v_get_bool(); }
int32_t Value::GetInt32() const { CHECK_VALUE(); return inner_->v_get_i32(); }
int64_t Value::GetInt64() const { CHECK_VALUE(); return inner_->v_get_i64(); }
float Value::GetFloat32() const { CHECK_VALUE(); return inner_->v_get_f32(); }
double Value::GetFloat64() const { CHECK_VALUE(); return inner_->v_get_f64(); }
std::string Value::GetString() const { CHECK_VALUE(); return std::string(inner_->v_get_str()); }
std::vector<uint8_t> Value::GetBytes() const {
    CHECK_VALUE();
    auto rv = inner_->v_get_bytes();
    return {rv.data(), rv.data() + rv.size()};
}
VariantView Value::GetVariant() const& {
    CHECK_VALUE();
    return variant_view(inner_->v_get_variant());
}
fluss::Date Value::GetDate() const { CHECK_VALUE(); return fluss::Date{inner_->v_get_date_days()}; }
fluss::Time Value::GetTime() const {
    CHECK_VALUE();
    return fluss::Time{inner_->v_get_time_millis()};
}
fluss::Timestamp Value::GetTimestamp() const {
    CHECK_VALUE();
    return fluss::Timestamp{inner_->v_get_ts_millis(), inner_->v_get_ts_nanos()};
}
std::string Value::GetDecimalString() const {
    CHECK_VALUE();
    return std::string(inner_->v_get_decimal_str());
}
size_t Value::Size() const { CHECK_VALUE(); return inner_->v_size(); }
size_t Value::FieldCount() const { CHECK_VALUE(); return inner_->v_field_count(); }
Value Value::At(size_t i) const {
    CHECK_VALUE();
    auto box = inner_->v_at(i);
    return Value(box.into_raw());
}
Value Value::KeyAt(size_t i) const {
    CHECK_VALUE();
    auto box = inner_->v_key_at(i);
    return Value(box.into_raw());
}
Value Value::ValueAt(size_t i) const {
    CHECK_VALUE();
    auto box = inner_->v_value_at(i);
    return Value(box.into_raw());
}
Value Value::Field(size_t i) const {
    CHECK_VALUE();
    auto box = inner_->v_field(i);
    return Value(box.into_raw());
}
Value Value::Field(const std::string& name) const {
    CHECK_VALUE();
    auto box = inner_->v_field_by_name(name);
    return Value(box.into_raw());
}

#undef CHECK_VALUE

// ============================================================================
// GenericRow — write-only row backed by opaque Rust GenericRowInner
// ============================================================================

GenericRow::GenericRow() {
    auto box = ffi::new_generic_row(0);
    inner_ = box.into_raw();
}

GenericRow::GenericRow(size_t field_count) {
    auto box = ffi::new_generic_row(field_count);
    inner_ = box.into_raw();
}

GenericRow::~GenericRow() noexcept { Destroy(); }

void GenericRow::Destroy() noexcept {
    if (inner_) {
        rust::Box<ffi::GenericRowInner>::from_raw(inner_);
        inner_ = nullptr;
    }
    column_map_.reset();
}

GenericRow::GenericRow(GenericRow&& other) noexcept
    : inner_(other.inner_), column_map_(std::move(other.column_map_)) {
    other.inner_ = nullptr;
}

GenericRow& GenericRow::operator=(GenericRow&& other) noexcept {
    if (this != &other) {
        Destroy();
        inner_ = other.inner_;
        column_map_ = std::move(other.column_map_);
        other.inner_ = nullptr;
    }
    return *this;
}

bool GenericRow::Available() const { return inner_ != nullptr; }

void GenericRow::Reset() {
    CHECK_INNER("GenericRow");
    inner_->gr_reset();
}

void GenericRow::SetNull(size_t idx) {
    CHECK_INNER("GenericRow");
    inner_->gr_set_null(idx);
}
void GenericRow::SetBool(size_t idx, bool v) {
    CHECK_INNER("GenericRow");
    inner_->gr_set_bool(idx, v);
}
void GenericRow::SetInt32(size_t idx, int32_t v) {
    CHECK_INNER("GenericRow");
    inner_->gr_set_i32(idx, v);
}
void GenericRow::SetInt64(size_t idx, int64_t v) {
    CHECK_INNER("GenericRow");
    inner_->gr_set_i64(idx, v);
}
void GenericRow::SetFloat32(size_t idx, float v) {
    CHECK_INNER("GenericRow");
    inner_->gr_set_f32(idx, v);
}
void GenericRow::SetFloat64(size_t idx, double v) {
    CHECK_INNER("GenericRow");
    inner_->gr_set_f64(idx, v);
}

void GenericRow::SetString(size_t idx, std::string v) {
    CHECK_INNER("GenericRow");
    inner_->gr_set_str(idx, v);
}

void GenericRow::SetVariant(size_t idx, VariantView v) {
    CHECK_INNER("GenericRow");
    inner_->gr_set_variant(idx, ffi_variant(v));
}

void GenericRow::SetBytes(size_t idx, std::vector<uint8_t> v) {
    CHECK_INNER("GenericRow");
    inner_->gr_set_bytes(idx, rust::Slice<const uint8_t>(v.data(), v.size()));
}

void GenericRow::SetDate(size_t idx, fluss::Date d) {
    CHECK_INNER("GenericRow");
    inner_->gr_set_date(idx, d.days_since_epoch);
}

void GenericRow::SetTime(size_t idx, fluss::Time t) {
    CHECK_INNER("GenericRow");
    inner_->gr_set_time(idx, t.millis_since_midnight);
}

void GenericRow::SetTimestampNtz(size_t idx, fluss::Timestamp ts) {
    CHECK_INNER("GenericRow");
    inner_->gr_set_ts_ntz(idx, ts.epoch_millis, ts.nano_of_millisecond);
}

void GenericRow::SetTimestampLtz(size_t idx, fluss::Timestamp ts) {
    CHECK_INNER("GenericRow");
    inner_->gr_set_ts_ltz(idx, ts.epoch_millis, ts.nano_of_millisecond);
}

void GenericRow::SetDecimal(size_t idx, const std::string& value) {
    CHECK_INNER("GenericRow");
    inner_->gr_set_decimal_str(idx, value);
}

void GenericRow::SetArray(size_t idx, ArrayWriter&& writer) {
    CHECK_INNER("GenericRow");
    if (!writer.inner_) {
        throw std::logic_error("GenericRow::SetArray: ArrayWriter not available");
    }
    inner_->gr_set_array(idx, *writer.inner_);
    writer.Destroy();
}

void GenericRow::SetMap(size_t idx, MapWriter&& writer) {
    CHECK_INNER("GenericRow");
    if (!writer.inner_) {
        throw std::logic_error("GenericRow::SetMap: MapWriter not available");
    }
    inner_->gr_set_map(idx, *writer.inner_);
    writer.Destroy();
}

void GenericRow::SetRow(size_t idx, GenericRow&& nested) {
    CHECK_INNER("GenericRow");
    if (!nested.inner_) {
        throw std::logic_error("GenericRow::SetRow: nested row not available");
    }
    // gr_set_row moves the nested row's contents out; the emptied nested
    // handle is freed by `nested`'s own destructor at end of scope.
    inner_->gr_set_row(idx, *nested.inner_);
}

// ============================================================================
// ScanData — destructor must live in .cpp where rust::Box is visible
// ============================================================================

detail::ScanData::~ScanData() {
    if (raw) {
        rust::Box<ffi::ScanResultInner>::from_raw(raw);
    }
}

detail::PrefixData::~PrefixData() {
    if (raw) {
        rust::Box<ffi::PrefixLookupResultInner>::from_raw(raw);
    }
}

// ============================================================================
// RowView — zero-copy read-only row view for scan results
// ============================================================================

// NOLINTNEXTLINE(cppcoreguidelines-macro-usage)
#define CHECK_DATA(name)                                                                 \
    do {                                                                                 \
        if (!data_) throw std::logic_error(name ": not available (moved-from or null)"); \
    } while (0)

size_t RowView::FieldCount() const { return data_ ? data_->raw->sv_field_count() : 0; }

TypeId RowView::GetType(size_t idx) const {
    CHECK_DATA("RowView");
    return static_cast<TypeId>(data_->raw->sv_column_type(idx));
}

bool RowView::IsNull(size_t idx) const {
    CHECK_DATA("RowView");
    return data_->raw->sv_is_null(bucket_idx_, rec_idx_, idx);
}
bool RowView::GetBool(size_t idx) const {
    CHECK_DATA("RowView");
    return data_->raw->sv_get_bool(bucket_idx_, rec_idx_, idx);
}
int32_t RowView::GetInt32(size_t idx) const {
    CHECK_DATA("RowView");
    return data_->raw->sv_get_i32(bucket_idx_, rec_idx_, idx);
}
int64_t RowView::GetInt64(size_t idx) const {
    CHECK_DATA("RowView");
    return data_->raw->sv_get_i64(bucket_idx_, rec_idx_, idx);
}
float RowView::GetFloat32(size_t idx) const {
    CHECK_DATA("RowView");
    return data_->raw->sv_get_f32(bucket_idx_, rec_idx_, idx);
}
double RowView::GetFloat64(size_t idx) const {
    CHECK_DATA("RowView");
    return data_->raw->sv_get_f64(bucket_idx_, rec_idx_, idx);
}

std::string_view RowView::GetString(size_t idx) const {
    CHECK_DATA("RowView");
    auto s = data_->raw->sv_get_str(bucket_idx_, rec_idx_, idx);
    return std::string_view(s.data(), s.size());
}

std::pair<const uint8_t*, size_t> RowView::GetBytes(size_t idx) const {
    CHECK_DATA("RowView");
    auto bytes = data_->raw->sv_get_bytes(bucket_idx_, rec_idx_, idx);
    return {bytes.data(), bytes.size()};
}

VariantView RowView::GetVariant(size_t idx) const {
    CHECK_DATA("RowView");
    return variant_view(data_->raw->sv_get_variant(bucket_idx_, rec_idx_, idx));
}

Date RowView::GetDate(size_t idx) const {
    CHECK_DATA("RowView");
    return Date{data_->raw->sv_get_date_days(bucket_idx_, rec_idx_, idx)};
}

Time RowView::GetTime(size_t idx) const {
    CHECK_DATA("RowView");
    return Time{data_->raw->sv_get_time_millis(bucket_idx_, rec_idx_, idx)};
}

Timestamp RowView::GetTimestamp(size_t idx) const {
    CHECK_DATA("RowView");
    return Timestamp{data_->raw->sv_get_ts_millis(bucket_idx_, rec_idx_, idx),
                     data_->raw->sv_get_ts_nanos(bucket_idx_, rec_idx_, idx)};
}

bool RowView::IsDecimal(size_t idx) const { return GetType(idx) == TypeId::Decimal; }

std::string RowView::GetDecimalString(size_t idx) const {
    CHECK_DATA("RowView");
    return std::string(data_->raw->sv_get_decimal_str(bucket_idx_, rec_idx_, idx));
}

Value RowView::GetValue(size_t idx) const {
    CHECK_DATA("RowView");
    auto box = data_->raw->sv_get_value(bucket_idx_, rec_idx_, idx);
    return Value(box.into_raw());
}

Value RowView::GetValue(const std::string& name) const { return GetValue(Resolve(name)); }

// ============================================================================
// PrefixLookupResult / PrefixRowView — read path for prefix lookups
// ============================================================================

size_t PrefixLookupResult::Size() const { return data_ ? data_->raw->plv_row_count() : 0; }

size_t PrefixRowView::FieldCount() const { return data_ ? data_->raw->plv_field_count() : 0; }

TypeId PrefixRowView::GetType(size_t idx) const {
    CHECK_DATA("PrefixRowView");
    return static_cast<TypeId>(data_->raw->plv_column_type(idx));
}

bool PrefixRowView::IsNull(size_t idx) const {
    CHECK_DATA("PrefixRowView");
    return data_->raw->plv_is_null(rec_idx_, idx);
}
bool PrefixRowView::GetBool(size_t idx) const {
    CHECK_DATA("PrefixRowView");
    return data_->raw->plv_get_bool(rec_idx_, idx);
}
int32_t PrefixRowView::GetInt32(size_t idx) const {
    CHECK_DATA("PrefixRowView");
    return data_->raw->plv_get_i32(rec_idx_, idx);
}
int64_t PrefixRowView::GetInt64(size_t idx) const {
    CHECK_DATA("PrefixRowView");
    return data_->raw->plv_get_i64(rec_idx_, idx);
}
float PrefixRowView::GetFloat32(size_t idx) const {
    CHECK_DATA("PrefixRowView");
    return data_->raw->plv_get_f32(rec_idx_, idx);
}
double PrefixRowView::GetFloat64(size_t idx) const {
    CHECK_DATA("PrefixRowView");
    return data_->raw->plv_get_f64(rec_idx_, idx);
}
std::string_view PrefixRowView::GetString(size_t idx) const {
    CHECK_DATA("PrefixRowView");
    auto s = data_->raw->plv_get_str(rec_idx_, idx);
    return std::string_view(s.data(), s.size());
}
std::pair<const uint8_t*, size_t> PrefixRowView::GetBytes(size_t idx) const {
    CHECK_DATA("PrefixRowView");
    auto bytes = data_->raw->plv_get_bytes(rec_idx_, idx);
    return {bytes.data(), bytes.size()};
}
VariantView PrefixRowView::GetVariant(size_t idx) const {
    CHECK_DATA("PrefixRowView");
    return variant_view(data_->raw->plv_get_variant(rec_idx_, idx));
}
Date PrefixRowView::GetDate(size_t idx) const {
    CHECK_DATA("PrefixRowView");
    return Date{data_->raw->plv_get_date_days(rec_idx_, idx)};
}
Time PrefixRowView::GetTime(size_t idx) const {
    CHECK_DATA("PrefixRowView");
    return Time{data_->raw->plv_get_time_millis(rec_idx_, idx)};
}
Timestamp PrefixRowView::GetTimestamp(size_t idx) const {
    CHECK_DATA("PrefixRowView");
    return Timestamp{data_->raw->plv_get_ts_millis(rec_idx_, idx),
                     data_->raw->plv_get_ts_nanos(rec_idx_, idx)};
}
bool PrefixRowView::IsDecimal(size_t idx) const { return GetType(idx) == TypeId::Decimal; }
std::string PrefixRowView::GetDecimalString(size_t idx) const {
    CHECK_DATA("PrefixRowView");
    return std::string(data_->raw->plv_get_decimal_str(rec_idx_, idx));
}

Value PrefixRowView::GetValue(size_t idx) const {
    CHECK_DATA("PrefixRowView");
    auto box = data_->raw->plv_get_value(rec_idx_, idx);
    return Value(box.into_raw());
}
Value PrefixRowView::GetValue(const std::string& name) const { return GetValue(Resolve(name)); }

// ============================================================================
// ScanRecords — backed by opaque Rust ScanResultInner
// ============================================================================

// ScanRecords constructor, destructor, move operations are all defaulted in the header.

size_t ScanRecords::Count() const { return data_ ? data_->raw->sv_record_count() : 0; }

bool ScanRecords::IsEmpty() const { return Count() == 0; }

ScanRecord ScanRecords::RecordAt(size_t bucket, size_t rec_idx) const {
    if (!data_) {
        throw std::logic_error("ScanRecords: not available (moved-from or null)");
    }
    return ScanRecord{data_->raw->sv_offset(bucket, rec_idx),
                      data_->raw->sv_timestamp(bucket, rec_idx),
                      static_cast<ChangeType>(data_->raw->sv_change_type(bucket, rec_idx)),
                      RowView(data_, bucket, rec_idx)};
}

template <typename Bucket>
static TableBucket to_table_bucket(const Bucket& g) {
    return TableBucket{g.table_id, g.bucket_id,
                       g.has_partition_id ? std::optional<int64_t>(g.partition_id) : std::nullopt};
}

size_t ScanRecords::BucketCount() const { return data_ ? data_->raw->sv_bucket_infos().size() : 0; }

ScanRecord ScanRecords::Iterator::operator*() const {
    return owner_->RecordAt(bucket_idx_, rec_idx_);
}

ScanRecords::Iterator ScanRecords::begin() const { return Iterator(this, 0, 0); }

ScanRecords::Iterator& ScanRecords::Iterator::operator++() {
    ++rec_idx_;
    if (owner_->data_) {
        const auto& infos = owner_->data_->raw->sv_bucket_infos();
        while (bucket_idx_ < infos.size() && rec_idx_ >= infos[bucket_idx_].record_count) {
            rec_idx_ = 0;
            ++bucket_idx_;
        }
    }
    return *this;
}

std::vector<TableBucket> ScanRecords::Buckets() const {
    std::vector<TableBucket> result;
    if (!data_) return result;
    const auto& infos = data_->raw->sv_bucket_infos();
    result.reserve(infos.size());
    for (const auto& g : infos) {
        result.push_back(to_table_bucket(g));
    }
    return result;
}

BucketRecords ScanRecords::Records(const TableBucket& bucket) const {
    if (!data_) {
        return BucketRecords({}, bucket, 0, 0);
    }
    const auto& infos = data_->raw->sv_bucket_infos();
    for (size_t i = 0; i < infos.size(); ++i) {
        TableBucket tb = to_table_bucket(infos[i]);
        if (tb == bucket) {
            return BucketRecords(data_, std::move(tb), i, infos[i].record_count);
        }
    }
    return BucketRecords({}, bucket, 0, 0);
}

BucketRecords ScanRecords::BucketAt(size_t idx) const {
    if (!data_) {
        throw std::logic_error("ScanRecords: not available (moved-from or null)");
    }
    const auto& infos = data_->raw->sv_bucket_infos();
    if (idx >= infos.size()) {
        throw std::out_of_range("ScanRecords::BucketAt: index " + std::to_string(idx) +
                                " out of range (" + std::to_string(infos.size()) + " buckets)");
    }
    return BucketRecords(data_, to_table_bucket(infos[idx]), idx, infos[idx].record_count);
}

ScanRecord BucketRecords::operator[](size_t idx) const {
    if (idx >= count_) {
        throw std::out_of_range("BucketRecords: index " + std::to_string(idx) + " out of range (" +
                                std::to_string(count_) + " records)");
    }
    return ScanRecord{data_->raw->sv_offset(bucket_idx_, idx),
                      data_->raw->sv_timestamp(bucket_idx_, idx),
                      static_cast<ChangeType>(data_->raw->sv_change_type(bucket_idx_, idx)),
                      RowView(data_, bucket_idx_, idx)};
}

ScanRecord BucketRecords::Iterator::operator*() const { return owner_->operator[](idx_); }

// ============================================================================
// LookupResult — backed by opaque Rust LookupResultInner
// ============================================================================

LookupResult::LookupResult() noexcept = default;

LookupResult::~LookupResult() noexcept { Destroy(); }

void LookupResult::Destroy() noexcept {
    if (inner_) {
        rust::Box<ffi::LookupResultInner>::from_raw(inner_);
        inner_ = nullptr;
        column_map_.reset();
    }
}

Result LookupResult::Adopt(ffi::LookupResultInner* inner) {
    auto owned = rust::Box<ffi::LookupResultInner>::from_raw(inner);
    if (owned->lv_has_error()) {
        return utils::make_error(owned->lv_error_code(), std::string(owned->lv_error_message()));
    }
    Destroy();
    inner_ = owned.into_raw();
    return utils::make_ok();
}

LookupResult::LookupResult(LookupResult&& other) noexcept
    : inner_(other.inner_), column_map_(std::move(other.column_map_)) {
    other.inner_ = nullptr;
}

LookupResult& LookupResult::operator=(LookupResult&& other) noexcept {
    if (this != &other) {
        Destroy();
        inner_ = other.inner_;
        column_map_ = std::move(other.column_map_);
        other.inner_ = nullptr;
    }
    return *this;
}

void LookupResult::BuildColumnMap() const {
    if (!inner_) return;
    auto map = std::make_shared<detail::ColumnMap>();
    auto count = inner_->lv_field_count();
    for (size_t i = 0; i < count; ++i) {
        auto name = inner_->lv_column_name(i);
        (*map)[std::string(name.data(), name.size())] = {
            i, static_cast<TypeId>(inner_->lv_column_type(i))};
    }
    column_map_ = std::move(map);
}

bool LookupResult::Found() const { return inner_ && inner_->lv_found(); }

size_t LookupResult::FieldCount() const { return inner_ ? inner_->lv_field_count() : 0; }

TypeId LookupResult::GetType(size_t idx) const {
    CHECK_INNER("LookupResult");
    return static_cast<TypeId>(inner_->lv_column_type(idx));
}

bool LookupResult::IsNull(size_t idx) const {
    CHECK_INNER("LookupResult");
    return inner_->lv_is_null(idx);
}
bool LookupResult::GetBool(size_t idx) const {
    CHECK_INNER("LookupResult");
    return inner_->lv_get_bool(idx);
}
int32_t LookupResult::GetInt32(size_t idx) const {
    CHECK_INNER("LookupResult");
    return inner_->lv_get_i32(idx);
}
int64_t LookupResult::GetInt64(size_t idx) const {
    CHECK_INNER("LookupResult");
    return inner_->lv_get_i64(idx);
}
float LookupResult::GetFloat32(size_t idx) const {
    CHECK_INNER("LookupResult");
    return inner_->lv_get_f32(idx);
}
double LookupResult::GetFloat64(size_t idx) const {
    CHECK_INNER("LookupResult");
    return inner_->lv_get_f64(idx);
}

std::string_view LookupResult::GetString(size_t idx) const {
    CHECK_INNER("LookupResult");
    auto s = inner_->lv_get_str(idx);
    return std::string_view(s.data(), s.size());
}

std::pair<const uint8_t*, size_t> LookupResult::GetBytes(size_t idx) const {
    CHECK_INNER("LookupResult");
    auto bytes = inner_->lv_get_bytes(idx);
    return {bytes.data(), bytes.size()};
}

VariantView LookupResult::GetVariant(size_t idx) const {
    CHECK_INNER("LookupResult");
    return variant_view(inner_->lv_get_variant(idx));
}

Date LookupResult::GetDate(size_t idx) const {
    CHECK_INNER("LookupResult");
    return Date{inner_->lv_get_date_days(idx)};
}

Time LookupResult::GetTime(size_t idx) const {
    CHECK_INNER("LookupResult");
    return Time{inner_->lv_get_time_millis(idx)};
}

Timestamp LookupResult::GetTimestamp(size_t idx) const {
    CHECK_INNER("LookupResult");
    return Timestamp{inner_->lv_get_ts_millis(idx), inner_->lv_get_ts_nanos(idx)};
}

bool LookupResult::IsDecimal(size_t idx) const { return GetType(idx) == TypeId::Decimal; }

std::string LookupResult::GetDecimalString(size_t idx) const {
    CHECK_INNER("LookupResult");
    return std::string(inner_->lv_get_decimal_str(idx));
}

Value LookupResult::GetValue(size_t idx) const {
    CHECK_INNER("LookupResult");
    auto box = inner_->lv_get_value(idx);
    return Value(box.into_raw());
}

Value LookupResult::GetValue(const std::string& name) const {
    return GetValue(Resolve(name));
}

// ============================================================================
// Table
// ============================================================================

Table::Table() noexcept = default;

Table::Table(ffi::Table* table) noexcept : table_(table) {}

Table::~Table() noexcept { Destroy(); }

void Table::Destroy() noexcept {
    if (table_) {
        ffi::delete_table(table_);
        table_ = nullptr;
    }
}

Table::Table(Table&& other) noexcept
    : table_(other.table_), column_map_(std::move(other.column_map_)) {
    other.table_ = nullptr;
}

Table& Table::operator=(Table&& other) noexcept {
    if (this != &other) {
        Destroy();
        table_ = other.table_;
        column_map_ = std::move(other.column_map_);
        other.table_ = nullptr;
    }
    return *this;
}

bool Table::Available() const { return table_ != nullptr; }

TableAppend Table::NewAppend() { return TableAppend(table_); }

TableUpsert Table::NewUpsert() { return TableUpsert(table_); }

TableLookup Table::NewLookup() { return TableLookup(table_); }

TableScan Table::NewScan() { return TableScan(table_); }

Result Table::NewPrefixLookup(std::vector<std::string> lookup_columns, PrefixLookuper& out) {
    if (table_ == nullptr) {
        return utils::make_client_error("Table not available");
    }

    rust::Vec<rust::String> cols;
    cols.reserve(lookup_columns.size());
    for (const auto& c : lookup_columns) {
        cols.push_back(rust::String(c));
    }

    auto ffi_result = table_->new_prefix_lookuper(std::move(cols));
    auto result = utils::from_ffi_result(ffi_result.result);
    if (result.Ok()) {
        out = PrefixLookuper(utils::ptr_from_ffi<ffi::PrefixLookuper>(ffi_result));
    }
    return result;
}

const std::shared_ptr<GenericRow::ColumnMap>& Table::GetColumnMap() const {
    if (!column_map_ && Available()) {
        auto info = GetTableInfo();
        column_map_ = std::make_shared<GenericRow::ColumnMap>();
        for (size_t i = 0; i < info.schema.columns.size(); ++i) {
            (*column_map_)[info.schema.columns[i].name] = {i,
                                                           info.schema.columns[i].data_type.id()};
        }
    }
    return column_map_;
}

GenericRow Table::NewRow() const {
    GenericRow row;
    row.column_map_ = GetColumnMap();
    return row;
}

TableInfo Table::GetTableInfo() const {
    if (!Available()) {
        return TableInfo{};
    }
    auto ffi_info = table_->get_table_info_from_table();
    return utils::from_ffi_table_info(ffi_info);
}

Result Table::GetArrowSchema(std::shared_ptr<arrow::Schema>& out) const {
    if (!Available()) {
        return utils::make_client_error("Table not available");
    }
    // Ours, so no allocation crosses the boundary: Rust fills it in and
    // ImportSchema releases it.
    struct ArrowSchema c_schema {};
    auto result = utils::from_ffi_result(
        table_->get_arrow_schema(reinterpret_cast<size_t>(&c_schema)));
    if (!result.Ok()) {
        return result;
    }

    auto imported = arrow::ImportSchema(&c_schema);
    if (!imported.ok()) {
        return utils::make_client_error("Failed to import Arrow schema: " +
                                        imported.status().ToString());
    }
    out = *imported;
    return Result{};
}

TablePath Table::GetTablePath() const {
    if (!Available()) {
        return TablePath{};
    }
    auto ffi_path = table_->get_table_path();
    return TablePath{std::string(ffi_path.database_name), std::string(ffi_path.table_name)};
}

bool Table::HasPrimaryKey() const {
    if (!Available()) {
        return false;
    }
    return table_->has_primary_key();
}

// ============================================================================
// TableAppend
// ============================================================================

TableAppend::TableAppend(ffi::Table* table) noexcept : table_(table) {}

Result TableAppend::CreateWriter(AppendWriter& out) {
    return CreateWriter(out, WriteCallbackOptions{});
}

Result TableAppend::CreateWriter(AppendWriter& out, const WriteCallbackOptions& options) {
    if (options.max_pending_operations == 0) {
        return utils::make_client_error("max_pending_operations must be greater than zero");
    }
    if (table_ == nullptr) {
        return utils::make_client_error("Table not available");
    }

    auto capacity = std::make_shared<ffi::WriteCallbackCapacity>(
        options.max_pending_operations, table_->writer_buffer_wait_timeout_ms());
    auto ffi_result = table_->new_append_writer();
    auto result = utils::from_ffi_result(ffi_result.result);
    if (result.Ok()) {
        out = AppendWriter(utils::ptr_from_ffi<ffi::AppendWriter>(ffi_result), std::move(capacity));
    }
    return result;
}

// ============================================================================
// TableUpsert
// ============================================================================

TableUpsert::TableUpsert(ffi::Table* table) noexcept : table_(table) {}

TableUpsert& TableUpsert::PartialUpdateByIndex(std::vector<size_t> column_indices) {
    if (column_indices.empty()) {
        throw std::invalid_argument("PartialUpdateByIndex requires at least one column");
    }
    column_indices_ = std::move(column_indices);
    column_names_.clear();
    return *this;
}

TableUpsert& TableUpsert::PartialUpdateByName(std::vector<std::string> column_names) {
    if (column_names.empty()) {
        throw std::invalid_argument("PartialUpdateByName requires at least one column");
    }
    column_names_ = std::move(column_names);
    column_indices_.clear();
    return *this;
}

std::vector<size_t> TableUpsert::ResolveNameProjection() const {
    auto ffi_info = table_->get_table_info_from_table();
    const auto& columns = ffi_info.schema.columns;

    std::vector<size_t> indices;
    for (const auto& name : column_names_) {
        bool found = false;
        for (size_t i = 0; i < columns.size(); ++i) {
            if (std::string(columns[i].name) == name) {
                indices.push_back(i);
                found = true;
                break;
            }
        }
        if (!found) {
            throw std::runtime_error("Column '" + name + "' not found");
        }
    }
    return indices;
}

Result TableUpsert::CreateWriter(UpsertWriter& out) {
    return CreateWriter(out, WriteCallbackOptions{});
}

Result TableUpsert::CreateWriter(UpsertWriter& out, const WriteCallbackOptions& options) {
    if (options.max_pending_operations == 0) {
        return utils::make_client_error("max_pending_operations must be greater than zero");
    }
    if (table_ == nullptr) {
        return utils::make_client_error("Table not available");
    }

    try {
        auto capacity = std::make_shared<ffi::WriteCallbackCapacity>(
            options.max_pending_operations, table_->writer_buffer_wait_timeout_ms());
        auto resolved_indices = !column_names_.empty() ? ResolveNameProjection() : column_indices_;

        rust::Vec<size_t> rust_indices;
        for (size_t idx : resolved_indices) {
            rust_indices.push_back(idx);
        }
        auto ffi_result = table_->create_upsert_writer(std::move(rust_indices));
        auto result = utils::from_ffi_result(ffi_result.result);
        if (result.Ok()) {
            out = UpsertWriter(utils::ptr_from_ffi<ffi::UpsertWriter>(ffi_result),
                               std::move(capacity));
        }
        return result;
    } catch (const std::exception& e) {
        // ResolveNameProjection() may throw
        return utils::make_client_error(e.what());
    }
}

// ============================================================================
// TableLookup
// ============================================================================

TableLookup::TableLookup(ffi::Table* table) noexcept : table_(table) {}

Result TableLookup::CreateLookuper(Lookuper& out) {
    if (table_ == nullptr) {
        return utils::make_client_error("Table not available");
    }

    auto ffi_result = table_->new_lookuper();
    auto result = utils::from_ffi_result(ffi_result.result);
    if (result.Ok()) {
        out = Lookuper(utils::ptr_from_ffi<ffi::Lookuper>(ffi_result));
    }
    return result;
}

// ============================================================================
// TableScan
// ============================================================================

TableScan::TableScan(ffi::Table* table) noexcept : table_(table) {}

TableScan& TableScan::ProjectByIndex(std::vector<size_t> column_indices) {
    projection_ = std::move(column_indices);
    return *this;
}

TableScan& TableScan::ProjectByName(std::vector<std::string> column_names) {
    projection_ = std::move(column_names);
    return *this;
}

TableScan& TableScan::ProjectFields(std::vector<ScanProjection> selections) {
    projection_ = std::move(selections);
    return *this;
}

TableScan& TableScan::Filter(Predicate predicate) {
    predicate_ = std::move(predicate);
    return *this;
}

// Limit and UnionRead accept only whole columns, including literal names with colons.
std::vector<std::string_view> TableScan::ProjectionNames() const {
    std::vector<std::string_view> names;
    if (auto columns = std::get_if<std::vector<std::string>>(&projection_)) {
        names.assign(columns->begin(), columns->end());
    } else if (auto fields = std::get_if<std::vector<ScanProjection>>(&projection_)) {
        for (const auto& selection : *fields) {
            if (selection.field_)
                throw std::invalid_argument("VARIANT field projection requires CreateLogScanner");
            names.push_back(selection.column_);
        }
    }
    return names;
}

std::vector<size_t> TableScan::ResolveProjection() const {
    if (std::holds_alternative<std::monostate>(projection_)) return {};
    if (auto indices = std::get_if<std::vector<size_t>>(&projection_)) {
        if (indices->empty()) throw std::invalid_argument("Scanner projection cannot be empty");
        return *indices;
    }
    auto names = ProjectionNames();
    if (names.empty()) throw std::invalid_argument("Scanner projection cannot be empty");
    auto info = table_->get_table_info_from_table();
    const auto& columns = info.schema.columns;
    std::vector<size_t> indices;
    for (auto name : names) {
        auto it = std::find_if(columns.begin(), columns.end(), [name](const auto& col) {
            return std::string_view(col.name.data(), col.name.size()) == name;
        });
        if (it == columns.end())
            throw std::runtime_error("Column '" + std::string(name) + "' not found");
        indices.push_back(it - columns.begin());
    }
    return indices;
}

Result TableScan::CreateLogScanner(LogScanner& out) { return DoCreateScanner(out, false); }

Result TableScan::CreateLogScanner(const ConsumerGroupOptions& group, LogScanner& out) {
    return DoCreateScanner(out, false, &group);
}

Result TableScan::CreateLogScanner(const ConsumerGroupOptions& group,
                                   const ConsumerOffsetOptions& options, LogScanner& out) {
    return DoCreateScanner(out, false, &group, options);
}

Result TableScan::CreateRecordBatchLogScanner(RecordBatchLogScanner& out) {
    return DoCreateBatchScanner(out, nullptr);
}

Result TableScan::CreateRecordBatchLogScanner(const ConsumerGroupOptions& group,
                                             RecordBatchLogScanner& out) {
    return DoCreateBatchScanner(out, &group);
}

Result TableScan::CreateRecordBatchLogScanner(const ConsumerGroupOptions& group,
                                              const ConsumerOffsetOptions& options,
                                              RecordBatchLogScanner& out) {
    return DoCreateBatchScanner(out, &group, options);
}

Result TableScan::DoCreateBatchScanner(RecordBatchLogScanner& out,
                                       const ConsumerGroupOptions* group,
                                       const ConsumerOffsetOptions& options) {
    LogScanner scanner;
    auto result = DoCreateScanner(scanner, true, group, options);
    if (result.Ok()) {
        out = RecordBatchLogScanner(scanner.scanner_);
        scanner.scanner_ = nullptr;
    }
    return result;
}

Result TableScan::CreateRecordBatchLogScanner(LogScanner& out) {
    return DoCreateScanner(out, true);
}

struct TableScan::EncodedPredicate {
    rust::Vec<ffi::FfiPredicateNode> nodes;
};

TableScan::EncodedPredicate TableScan::EncodePredicate() const {
    EncodedPredicate encoded;
    if (predicate_.has_value()) {
        std::function<void(const std::shared_ptr<const Predicate::Node>&)> append_node;
        append_node = [&](const std::shared_ptr<const Predicate::Node>& node) {
            ffi::FfiPredicateNode ffi_node;
            ffi_node.node_type = node->node_type;
            ffi_node.leaf_function = node->leaf_function;
            ffi_node.compound_function = node->compound_function;
            ffi_node.field = rust::String(node->field);
            ffi_node.child_count = static_cast<uint32_t>(node->children.size());

            for (const auto& literal : node->literals) {
                ffi::FfiPredicateLiteral ffi_literal;
                ffi_literal.literal_type = literal.literal_type_;
                ffi_literal.boolean_value = literal.boolean_value_;
                ffi_literal.integer_value = literal.integer_value_;
                ffi_literal.floating_value = literal.floating_value_;
                ffi_literal.string_value = rust::String(literal.string_value_);
                for (uint8_t value : literal.bytes_value_) {
                    ffi_literal.bytes_value.push_back(value);
                }
                ffi_literal.timestamp_millis = literal.timestamp_value_.epoch_millis;
                ffi_literal.timestamp_nanos = literal.timestamp_value_.nano_of_millisecond;
                ffi_node.literals.push_back(std::move(ffi_literal));
            }

            encoded.nodes.push_back(std::move(ffi_node));
            for (const auto& child : node->children) {
                append_node(child);
            }
        };
        append_node(predicate_->root_);
    }

    return encoded;
}

Result TableScan::DoCreateScanner(LogScanner& out, bool is_record_batch,
                                  const ConsumerGroupOptions* group,
                                  const ConsumerOffsetOptions& options) {
    if (table_ == nullptr) {
        return utils::make_client_error("Table not available");
    }
    if (limit_.has_value()) {
        return utils::make_client_error(
            "Log scanners don't support limit pushdown; use CreateBucketBatchScanner()");
    }

    try {
        rust::Vec<size_t> rust_indices;
        rust::Vec<rust::String> names;
        rust::Vec<ffi::FfiScanProjection> fields;
        if (auto selections = std::get_if<std::vector<ScanProjection>>(&projection_)) {
            if (selections->empty())
                throw std::invalid_argument("Scanner projection cannot be empty");
            for (const auto& selection : *selections) {
                ffi::FfiScanProjection f{};
                f.column = rust::String(selection.column_);
                f.is_field = selection.field_.has_value();
                if (selection.field_) f.field = rust::String(*selection.field_);
                if (selection.target_) utils::data_type_to_nodes(*selection.target_, "", f.target);
                fields.push_back(std::move(f));
            }
        } else if (auto columns = std::get_if<std::vector<std::string>>(&projection_)) {
            if (columns->empty()) throw std::invalid_argument("Scanner projection cannot be empty");
            for (const auto& name : *columns) {
                names.push_back(rust::String(name));
            }
        } else {
            for (size_t idx : ResolveProjection()) {
                rust_indices.push_back(idx);
            }
        }

        auto ffi_result = table_->create_scanner(
            std::move(rust_indices), std::move(names), std::move(fields), EncodePredicate().nodes,
            is_record_batch, utils::to_ffi_group_options(group, options));
        auto result = utils::from_ffi_result(ffi_result.result);
        if (result.Ok()) {
            out.scanner_ = utils::ptr_from_ffi<ffi::LogScanner>(ffi_result);
        }
        return result;
    } catch (const std::exception& e) {
        return utils::make_client_error(e.what());
    }
}

Result TableScan::CreateRecordBatchLogReader(const std::vector<RecordBatchLogReadRange>& ranges,
                                             RecordBatchLogReader& out) {
    RecordBatchLogScanner scanner;
    auto result = CreateRecordBatchLogScanner(scanner);
    if (!result.Ok()) {
        return result;
    }
    return std::move(scanner).CreateRecordBatchLogReaderFromRanges(ranges, out);
}

Result TableScan::CreateRecordBatchLogReader(Admin& admin, const std::vector<TableBucket>& buckets,
                                             const TimestampRange& range,
                                             RecordBatchLogReader& out) {
    RecordBatchLogScanner scanner;
    auto result = CreateRecordBatchLogScanner(scanner);
    if (!result.Ok()) {
        return result;
    }
    return std::move(scanner).CreateRecordBatchLogReaderBetweenTimestamps(admin, buckets, range,
                                                                          out);
}

TableScan& TableScan::Limit(int32_t row_number) {
    limit_ = row_number;
    return *this;
}

Result TableScan::CreateBucketBatchScanner(const TableBucket& bucket, BatchScanner& out) {
    if (table_ == nullptr) {
        return utils::make_client_error("Table not available");
    }
    if (predicate_.has_value()) {
        return utils::make_client_error("CreateBucketBatchScanner doesn't support filter pushdown");
    }
    if (!limit_.has_value()) {
        return utils::make_client_error(
            "CreateBucketBatchScanner requires a limit set via Limit()");
    }

    try {
        auto resolved_indices = ResolveProjection();
        rust::Vec<size_t> rust_indices;
        for (size_t idx : resolved_indices) {
            rust_indices.push_back(idx);
        }
        int64_t partition_id = bucket.partition_id.value_or(-1);
        auto ffi_result = table_->create_bucket_batch_scanner(
            std::move(rust_indices), *limit_, bucket.table_id, partition_id, bucket.bucket_id);
        auto result = utils::from_ffi_result(ffi_result.result);
        if (result.Ok()) {
            out.scanner_ = utils::ptr_from_ffi<ffi::BatchScanner>(ffi_result);
            out.bucket_ = bucket;
        }
        return result;
    } catch (const std::exception& e) {
        return utils::make_client_error(e.what());
    }
}

// ============================================================================
// WriteResult
// ============================================================================

WriteResult::WriteResult() noexcept = default;

WriteResult::WriteResult(ffi::WriteResult* inner) noexcept : inner_(inner) {}

WriteResult::~WriteResult() noexcept { Destroy(); }

void WriteResult::Destroy() noexcept {
    if (inner_) {
        ffi::delete_write_result(inner_);
        inner_ = nullptr;
    }
}

WriteResult::WriteResult(WriteResult&& other) noexcept : inner_(other.inner_) {
    other.inner_ = nullptr;
}

WriteResult& WriteResult::operator=(WriteResult&& other) noexcept {
    if (this != &other) {
        Destroy();
        inner_ = other.inner_;
        other.inner_ = nullptr;
    }
    return *this;
}

bool WriteResult::Available() const { return inner_ != nullptr; }

Result WriteResult::Wait() {
    if (!Available()) {
        return utils::make_ok();
    }

    auto ffi_result = inner_->wait();
    return utils::from_ffi_result(ffi_result);
}

Result WriteResult::Notify(std::unique_ptr<ffi::WriteCallback> callback) {
    return utils::from_ffi_result(inner_->notify(std::move(callback)));
}

// ============================================================================
// AppendWriter
// ============================================================================

AppendWriter::AppendWriter() noexcept = default;

AppendWriter::AppendWriter(ffi::AppendWriter* writer,
                           std::shared_ptr<ffi::WriteCallbackCapacity> callback_capacity) noexcept
    : writer_(writer), callback_capacity_(std::move(callback_capacity)) {}

AppendWriter::~AppendWriter() noexcept { Destroy(); }

void AppendWriter::Destroy() noexcept {
    if (writer_) {
        ffi::delete_append_writer(writer_);
        writer_ = nullptr;
    }
}

AppendWriter::AppendWriter(AppendWriter&& other) noexcept
    : writer_(other.writer_), callback_capacity_(std::move(other.callback_capacity_)) {
    other.writer_ = nullptr;
}

AppendWriter& AppendWriter::operator=(AppendWriter&& other) noexcept {
    if (this != &other) {
        Destroy();
        writer_ = other.writer_;
        callback_capacity_ = std::move(other.callback_capacity_);
        other.writer_ = nullptr;
    }
    return *this;
}

bool AppendWriter::Available() const { return writer_ != nullptr; }

Result AppendWriter::Append(const GenericRow& row) {
    WriteResult wr;
    return Append(row, wr);
}

Result AppendWriter::Append(const GenericRow& row, WriteResult& out) {
    return AppendWithBudget(row, out, -1);
}

Result AppendWriter::AppendWithBudget(const GenericRow& row, WriteResult& out,
                                      int64_t submit_budget_ms) {
    if (!Available()) {
        return utils::make_client_error("AppendWriter not available");
    }
    if (!row.Available()) {
        return utils::make_client_error("GenericRow not available");
    }

    auto ffi_result = writer_->append(*row.inner_, submit_budget_ms);
    auto result = utils::from_ffi_result(ffi_result.result);
    if (result.Ok()) {
        out = WriteResult(utils::ptr_from_ffi<ffi::WriteResult>(ffi_result));
    }
    return result;
}

Result AppendWriter::Append(const GenericRow& row, WriteCallback callback) {
    if (!callback) {
        return utils::make_client_error("Write callback must not be empty");
    }
    auto executor_status = utils::from_ffi_result(ffi::ensure_callback_executor());
    if (!executor_status.Ok()) {
        return executor_status;
    }
    // Allocate before submission so an allocation failure cannot lose an
    // already accepted write's completion notification.
    auto completion = std::make_unique<ffi::WriteCallback>(std::move(callback));
    // Share the capacity and buffer wait budget from client.writer.buffer.wait-timeout.
    const auto submit_start = std::chrono::steady_clock::now();
    auto reserved = completion->Reserve(callback_capacity_);
    if (!reserved.Ok()) {
        return reserved;
    }
    WriteResult pending;
    auto result = AppendWithBudget(row, pending, callback_capacity_->RemainingBudgetMs(submit_start));
    if (result.Ok()) {
        return pending.Notify(std::move(completion));
    }
    return result;
}

Result AppendWriter::AppendArrowBatch(const std::shared_ptr<arrow::RecordBatch>& batch) {
    WriteResult wr;
    return AppendArrowBatch(batch, wr);
}

Result AppendWriter::AppendArrowBatch(const std::shared_ptr<arrow::RecordBatch>& batch,
                                      WriteResult& out) {
    return AppendArrowBatchWithBudget(batch, out, -1);
}

Result AppendWriter::AppendArrowBatchWithBudget(const std::shared_ptr<arrow::RecordBatch>& batch,
                                                WriteResult& out, int64_t submit_budget_ms) {
    if (!Available()) {
        return utils::make_client_error("AppendWriter not available");
    }
    if (!batch) {
        return utils::make_client_error("Arrow RecordBatch is null");
    }

    // Export via Arrow C Data Interface
    struct ArrowArray c_array;
    struct ArrowSchema c_schema;
    auto status = arrow::ExportRecordBatch(*batch, &c_array, &c_schema);
    if (!status.ok()) {
        return utils::make_client_error("Failed to export Arrow batch: " + status.ToString());
    }

    // Heap-allocate for Rust ownership transfer
    auto* array_heap = new ArrowArray(std::move(c_array));
    auto* schema_heap = new ArrowSchema(std::move(c_schema));

    // Rust takes ownership of both pointers immediately via Box::from_raw(),
    // so after this call C++ must NOT free them.
    auto ffi_result = writer_->append_arrow_batch(reinterpret_cast<size_t>(array_heap),
                                                  reinterpret_cast<size_t>(schema_heap),
                                                  submit_budget_ms);
    auto result = utils::from_ffi_result(ffi_result.result);
    if (result.Ok()) {
        out.Destroy();
        out.inner_ = utils::ptr_from_ffi<ffi::WriteResult>(ffi_result);
    }
    return result;
}

Result AppendWriter::AppendArrowBatch(const std::shared_ptr<arrow::RecordBatch>& batch,
                                      WriteCallback callback) {
    if (!callback) {
        return utils::make_client_error("Write callback must not be empty");
    }
    auto executor_status = utils::from_ffi_result(ffi::ensure_callback_executor());
    if (!executor_status.Ok()) {
        return executor_status;
    }
    auto completion = std::make_unique<ffi::WriteCallback>(std::move(callback));
    const auto submit_start = std::chrono::steady_clock::now();
    auto reserved = completion->Reserve(callback_capacity_);
    if (!reserved.Ok()) {
        return reserved;
    }
    WriteResult pending;
    auto result =
        AppendArrowBatchWithBudget(batch, pending, callback_capacity_->RemainingBudgetMs(submit_start));
    if (result.Ok()) {
        return pending.Notify(std::move(completion));
    }
    return result;
}

Result AppendWriter::Flush() {
    if (ffi::WriteCallbackCapacity::InCallback()) {
        return utils::make_client_error("Flush cannot be called from a write callback");
    }
    if (!Available()) {
        return utils::make_client_error("AppendWriter not available");
    }

    auto ffi_result = writer_->flush();
    auto result = utils::from_ffi_result(ffi_result);
    if (!result.Ok()) return result;
    // Writes are flushed; block until their callbacks drain so Flush is a real barrier.
    callback_capacity_->AwaitAll();
    return {};
}

// ============================================================================
// UpsertWriter
// ============================================================================

UpsertWriter::UpsertWriter() noexcept = default;

UpsertWriter::UpsertWriter(ffi::UpsertWriter* writer,
                           std::shared_ptr<ffi::WriteCallbackCapacity> callback_capacity) noexcept
    : writer_(writer), callback_capacity_(std::move(callback_capacity)) {}

UpsertWriter::~UpsertWriter() noexcept { Destroy(); }

void UpsertWriter::Destroy() noexcept {
    if (writer_) {
        ffi::delete_upsert_writer(writer_);
        writer_ = nullptr;
    }
}

UpsertWriter::UpsertWriter(UpsertWriter&& other) noexcept
    : writer_(other.writer_), callback_capacity_(std::move(other.callback_capacity_)) {
    other.writer_ = nullptr;
}

UpsertWriter& UpsertWriter::operator=(UpsertWriter&& other) noexcept {
    if (this != &other) {
        Destroy();
        writer_ = other.writer_;
        callback_capacity_ = std::move(other.callback_capacity_);
        other.writer_ = nullptr;
    }
    return *this;
}

bool UpsertWriter::Available() const { return writer_ != nullptr; }

Result UpsertWriter::Upsert(const GenericRow& row) {
    WriteResult wr;
    return Upsert(row, wr);
}

Result UpsertWriter::Upsert(const GenericRow& row, WriteResult& out) {
    return UpsertWithBudget(row, out, -1);
}

Result UpsertWriter::UpsertWithBudget(const GenericRow& row, WriteResult& out,
                                     int64_t submit_budget_ms) {
    if (!Available()) {
        return utils::make_client_error("UpsertWriter not available");
    }
    if (!row.Available()) {
        return utils::make_client_error("GenericRow not available");
    }

    auto ffi_result = writer_->upsert(*row.inner_, submit_budget_ms);
    auto result = utils::from_ffi_result(ffi_result.result);
    if (result.Ok()) {
        out = WriteResult(utils::ptr_from_ffi<ffi::WriteResult>(ffi_result));
    }
    return result;
}

Result UpsertWriter::Upsert(const GenericRow& row, WriteCallback callback) {
    if (!callback) {
        return utils::make_client_error("Write callback must not be empty");
    }
    auto executor_status = utils::from_ffi_result(ffi::ensure_callback_executor());
    if (!executor_status.Ok()) {
        return executor_status;
    }
    auto completion = std::make_unique<ffi::WriteCallback>(std::move(callback));
    const auto submit_start = std::chrono::steady_clock::now();
    auto reserved = completion->Reserve(callback_capacity_);
    if (!reserved.Ok()) {
        return reserved;
    }
    WriteResult pending;
    auto result = UpsertWithBudget(row, pending, callback_capacity_->RemainingBudgetMs(submit_start));
    if (result.Ok()) {
        return pending.Notify(std::move(completion));
    }
    return result;
}

Result UpsertWriter::Delete(const GenericRow& row) {
    WriteResult wr;
    return Delete(row, wr);
}

Result UpsertWriter::Delete(const GenericRow& row, WriteResult& out) {
    return DeleteWithBudget(row, out, -1);
}

Result UpsertWriter::DeleteWithBudget(const GenericRow& row, WriteResult& out,
                                     int64_t submit_budget_ms) {
    if (!Available()) {
        return utils::make_client_error("UpsertWriter not available");
    }
    if (!row.Available()) {
        return utils::make_client_error("GenericRow not available");
    }

    auto ffi_result = writer_->delete_row(*row.inner_, submit_budget_ms);
    auto result = utils::from_ffi_result(ffi_result.result);
    if (result.Ok()) {
        out = WriteResult(utils::ptr_from_ffi<ffi::WriteResult>(ffi_result));
    }
    return result;
}

Result UpsertWriter::Delete(const GenericRow& row, WriteCallback callback) {
    if (!callback) {
        return utils::make_client_error("Write callback must not be empty");
    }
    auto executor_status = utils::from_ffi_result(ffi::ensure_callback_executor());
    if (!executor_status.Ok()) {
        return executor_status;
    }
    auto completion = std::make_unique<ffi::WriteCallback>(std::move(callback));
    const auto submit_start = std::chrono::steady_clock::now();
    auto reserved = completion->Reserve(callback_capacity_);
    if (!reserved.Ok()) {
        return reserved;
    }
    WriteResult pending;
    auto result = DeleteWithBudget(row, pending, callback_capacity_->RemainingBudgetMs(submit_start));
    if (result.Ok()) {
        return pending.Notify(std::move(completion));
    }
    return result;
}

Result UpsertWriter::Flush() {
    if (ffi::WriteCallbackCapacity::InCallback()) {
        return utils::make_client_error("Flush cannot be called from a write callback");
    }
    if (!Available()) {
        return utils::make_client_error("UpsertWriter not available");
    }

    auto ffi_result = writer_->upsert_flush();
    auto result = utils::from_ffi_result(ffi_result);
    if (!result.Ok()) return result;
    // Writes are flushed; block until their callbacks drain so Flush is a real barrier.
    callback_capacity_->AwaitAll();
    return {};
}

// ============================================================================
// Lookuper
// ============================================================================

Lookuper::Lookuper() noexcept = default;

Lookuper::Lookuper(ffi::Lookuper* lookuper) noexcept : lookuper_(lookuper) {}

Lookuper::~Lookuper() noexcept { Destroy(); }

void Lookuper::Destroy() noexcept {
    if (lookuper_) {
        ffi::delete_lookuper(lookuper_);
        lookuper_ = nullptr;
    }
}

Lookuper::Lookuper(Lookuper&& other) noexcept : lookuper_(other.lookuper_) {
    other.lookuper_ = nullptr;
}

Lookuper& Lookuper::operator=(Lookuper&& other) noexcept {
    if (this != &other) {
        Destroy();
        lookuper_ = other.lookuper_;
        other.lookuper_ = nullptr;
    }
    return *this;
}

bool Lookuper::Available() const { return lookuper_ != nullptr; }

Result Lookuper::Lookup(const GenericRow& pk_row, LookupResult& out) const {
    if (!Available()) {
        return utils::make_client_error("Lookuper not available");
    }
    if (!pk_row.Available()) {
        return utils::make_client_error("GenericRow not available");
    }
    return out.Adopt(lookuper_->lookup(*pk_row.inner_).into_raw());
}

Result Lookuper::Lookup(const GenericRow& pk_row, PendingLookup& out) const {
    if (!Available()) {
        return utils::make_client_error("Lookuper not available");
    }
    if (!pk_row.Available()) {
        return utils::make_client_error("GenericRow not available");
    }
    auto ffi_result = lookuper_->lookup_async(*pk_row.inner_);
    auto result = utils::from_ffi_result(ffi_result.result);
    if (result.Ok()) {
        out = PendingLookup(utils::ptr_from_ffi<ffi::PendingLookup>(ffi_result));
    }
    return result;
}

Result Lookuper::LookupAsync(const GenericRow& pk_row, uint64_t request_id) const {
    if (!Available()) {
        return utils::make_client_error("Lookuper not available");
    }
    if (!pk_row.Available()) {
        return utils::make_client_error("GenericRow not available");
    }
    return utils::from_ffi_result(lookuper_->lookup_async_poll(*pk_row.inner_, request_id));
}

Result Lookuper::Poll(int64_t timeout_ms, std::vector<LookupCompletion>& out,
                      size_t max_results) const {
    if (!Available()) {
        return utils::make_client_error("Lookuper not available");
    }
    if (max_results == 0) {
        return utils::make_client_error("Poll max_results must be greater than zero");
    }
    out.clear();
    auto poll = [&](int64_t wait_ms) { return lookuper_->poll_lookup(wait_ms); };
    while (out.size() < max_results) {
        auto ffi_result = poll(out.empty() ? timeout_ms : 0);
        auto result = utils::from_ffi_result(ffi_result.result);
        if (!result.Ok()) {
            return result;
        }
        if (ffi_result.ptr == 0) {
            break;
        }
        auto completion = utils::ptr_from_ffi<ffi::LookupCompletion>(ffi_result);
        if (!completion) {
            break;
        }
        LookupCompletion item;
        item.request_id = completion->lookup_completion_request_id();
        item.result = item.lookup.Adopt(completion->lookup_completion_take_result().into_raw());
        ffi::delete_lookup_completion(completion);
        out.push_back(std::move(item));
    }
    return {};
}

// ============================================================================
// PendingLookup
// ============================================================================

PendingLookup::PendingLookup() noexcept = default;

PendingLookup::PendingLookup(ffi::PendingLookup* pending) noexcept : pending_(pending) {}

PendingLookup::~PendingLookup() noexcept { Destroy(); }

void PendingLookup::Destroy() noexcept {
    if (pending_) {
        ffi::delete_pending_lookup(pending_);
        pending_ = nullptr;
    }
}

PendingLookup::PendingLookup(PendingLookup&& other) noexcept : pending_(other.pending_) {
    other.pending_ = nullptr;
}

PendingLookup& PendingLookup::operator=(PendingLookup&& other) noexcept {
    if (this != &other) {
        Destroy();
        pending_ = other.pending_;
        other.pending_ = nullptr;
    }
    return *this;
}

bool PendingLookup::Available() const { return pending_ != nullptr; }

Result PendingLookup::Wait(LookupResult& out) { return DoWait(out, -1); }

Result PendingLookup::Wait(LookupResult& out, int64_t timeout_ms) {
    return DoWait(out, std::max<int64_t>(timeout_ms, 0));
}

Result PendingLookup::DoWait(LookupResult& out, int64_t timeout_ms) {
    if (!Available()) {
        return utils::make_client_error("PendingLookup not available");
    }
    auto result = out.Adopt(pending_->lookup_wait(timeout_ms).into_raw());
    // A timeout leaves the lookup running; any other outcome ends it.
    if (!pending_->lookup_is_pending()) {
        Destroy();
    }
    return result;
}

// ============================================================================
// PrefixLookuper
// ============================================================================

PrefixLookuper::PrefixLookuper() noexcept = default;

PrefixLookuper::PrefixLookuper(ffi::PrefixLookuper* lookuper) noexcept : lookuper_(lookuper) {}

PrefixLookuper::~PrefixLookuper() noexcept { Destroy(); }

void PrefixLookuper::Destroy() noexcept {
    if (lookuper_) {
        ffi::delete_prefix_lookuper(lookuper_);
        lookuper_ = nullptr;
    }
}

PrefixLookuper::PrefixLookuper(PrefixLookuper&& other) noexcept : lookuper_(other.lookuper_) {
    other.lookuper_ = nullptr;
}

PrefixLookuper& PrefixLookuper::operator=(PrefixLookuper&& other) noexcept {
    if (this != &other) {
        Destroy();
        lookuper_ = other.lookuper_;
        other.lookuper_ = nullptr;
    }
    return *this;
}

bool PrefixLookuper::Available() const { return lookuper_ != nullptr; }

Result PrefixLookuper::PrefixLookup(const GenericRow& prefix_row, PrefixLookupResult& out) const {
    if (!Available()) {
        return utils::make_client_error("PrefixLookuper not available");
    }
    if (!prefix_row.Available()) {
        return utils::make_client_error("GenericRow not available");
    }
    return out.Adopt(lookuper_->prefix_lookup(*prefix_row.inner_).into_raw());
}

Result PrefixLookuper::PrefixLookup(const GenericRow& prefix_row, PendingPrefixLookup& out) const {
    if (!Available()) {
        return utils::make_client_error("PrefixLookuper not available");
    }
    if (!prefix_row.Available()) {
        return utils::make_client_error("GenericRow not available");
    }
    auto ffi_result = lookuper_->prefix_lookup_async(*prefix_row.inner_);
    auto result = utils::from_ffi_result(ffi_result.result);
    if (result.Ok()) {
        out = PendingPrefixLookup(utils::ptr_from_ffi<ffi::PendingPrefixLookup>(ffi_result));
    }
    return result;
}

Result PrefixLookuper::PrefixLookupAsync(const GenericRow& prefix_row, uint64_t request_id) const {
    if (!Available()) {
        return utils::make_client_error("PrefixLookuper not available");
    }
    if (!prefix_row.Available()) {
        return utils::make_client_error("GenericRow not available");
    }
    return utils::from_ffi_result(
        lookuper_->prefix_lookup_async_poll(*prefix_row.inner_, request_id));
}

Result PrefixLookuper::Poll(int64_t timeout_ms, std::vector<PrefixLookupCompletion>& out,
                            size_t max_results) const {
    if (!Available()) {
        return utils::make_client_error("PrefixLookuper not available");
    }
    if (max_results == 0) {
        return utils::make_client_error("Poll max_results must be greater than zero");
    }
    out.clear();
    while (out.size() < max_results) {
        auto ffi_result = lookuper_->poll_prefix_lookup(out.empty() ? timeout_ms : 0);
        auto result = utils::from_ffi_result(ffi_result.result);
        if (!result.Ok()) {
            return result;
        }
        if (ffi_result.ptr == 0) {
            break;
        }
        auto completion = utils::ptr_from_ffi<ffi::PrefixLookupCompletion>(ffi_result);
        if (!completion) {
            break;
        }
        PrefixLookupCompletion item;
        item.request_id = completion->prefix_lookup_completion_request_id();
        item.result =
            item.lookup.Adopt(completion->prefix_lookup_completion_take_result().into_raw());
        ffi::delete_prefix_lookup_completion(completion);
        out.push_back(std::move(item));
    }
    return {};
}

Result PrefixLookupResult::Adopt(ffi::PrefixLookupResultInner* inner) {
    auto owned = rust::Box<ffi::PrefixLookupResultInner>::from_raw(inner);
    if (owned->plv_has_error()) {
        return utils::make_error(owned->plv_error_code(), std::string(owned->plv_error_message()));
    }

    // Take ownership of the FFI box first (~PrefixData calls from_raw), so the
    // column-map loop below can't leak it if a string/map allocation throws.
    // The map is built eagerly and shared by all PrefixRowViews.
    auto data = std::make_shared<detail::PrefixData>(owned.into_raw(), detail::ColumnMap{});
    auto col_count = data->raw->plv_field_count();
    for (size_t i = 0; i < col_count; ++i) {
        auto name = data->raw->plv_column_name(i);
        data->columns[std::string(name.data(), name.size())] = {
            i, static_cast<TypeId>(data->raw->plv_column_type(i))};
    }
    data_ = std::move(data);
    return utils::make_ok();
}

// ============================================================================
// PendingPrefixLookup
// ============================================================================

PendingPrefixLookup::PendingPrefixLookup() noexcept = default;

PendingPrefixLookup::PendingPrefixLookup(ffi::PendingPrefixLookup* pending) noexcept
    : pending_(pending) {}

PendingPrefixLookup::~PendingPrefixLookup() noexcept { Destroy(); }

void PendingPrefixLookup::Destroy() noexcept {
    if (pending_) {
        ffi::delete_pending_prefix_lookup(pending_);
        pending_ = nullptr;
    }
}

PendingPrefixLookup::PendingPrefixLookup(PendingPrefixLookup&& other) noexcept
    : pending_(other.pending_) {
    other.pending_ = nullptr;
}

PendingPrefixLookup& PendingPrefixLookup::operator=(PendingPrefixLookup&& other) noexcept {
    if (this != &other) {
        Destroy();
        pending_ = other.pending_;
        other.pending_ = nullptr;
    }
    return *this;
}

bool PendingPrefixLookup::Available() const { return pending_ != nullptr; }

Result PendingPrefixLookup::Wait(PrefixLookupResult& out) { return DoWait(out, -1); }

Result PendingPrefixLookup::Wait(PrefixLookupResult& out, int64_t timeout_ms) {
    return DoWait(out, std::max<int64_t>(timeout_ms, 0));
}

Result PendingPrefixLookup::DoWait(PrefixLookupResult& out, int64_t timeout_ms) {
    if (!Available()) {
        return utils::make_client_error("PendingPrefixLookup not available");
    }
    auto result = out.Adopt(pending_->prefix_lookup_wait(timeout_ms).into_raw());
    // A timeout leaves the lookup running; any other outcome ends it.
    if (!pending_->prefix_lookup_is_pending()) {
        Destroy();
    }
    return result;
}

// ============================================================================
// LogScanner
// ============================================================================

LogScanner::LogScanner() noexcept = default;

LogScanner::LogScanner(ffi::LogScanner* scanner) noexcept : scanner_(scanner) {}

LogScanner::~LogScanner() noexcept { Destroy(); }

void LogScanner::Destroy() noexcept {
    if (scanner_) {
        ffi::delete_log_scanner(scanner_);
        scanner_ = nullptr;
    }
}

LogScanner::LogScanner(LogScanner&& other) noexcept : scanner_(other.scanner_) {
    other.scanner_ = nullptr;
}

LogScanner& LogScanner::operator=(LogScanner&& other) noexcept {
    if (this != &other) {
        Destroy();
        scanner_ = other.scanner_;
        other.scanner_ = nullptr;
    }
    return *this;
}

bool LogScanner::Available() const { return scanner_ != nullptr; }

namespace {
ffi::FfiConsumerOffset offset_entry(const TableBucket& bucket) {
    ffi::FfiConsumerOffset value{};
    value.table_id = bucket.table_id;
    value.bucket_id = bucket.bucket_id;
    value.has_partition = bucket.partition_id.has_value();
    value.partition_id = bucket.partition_id.value_or(0);
    return value;
}

rust::Vec<ffi::FfiConsumerOffset> offset_buckets(const std::vector<TableBucket>& buckets) {
    rust::Vec<ffi::FfiConsumerOffset> values;
    for (const auto& bucket : buckets) values.push_back(offset_entry(bucket));
    return values;
}

TableBucket offset_bucket(const ffi::FfiConsumerOffset& value) {
    return {value.table_id, value.bucket_id,
            value.has_partition ? std::optional<int64_t>(value.partition_id) : std::nullopt};
}

OffsetCommitResult commit_result(ffi::FfiConsumerOffsetsResult value) {
    OffsetCommitResult result{utils::from_ffi_result(value.result), value.unknown, {},
                              value.needs_recovery};
    for (const auto& entry : value.offsets) {
        result.buckets.push_back(
            {offset_bucket(entry), utils::from_ffi_result(entry.result), entry.unknown});
    }
    return result;
}

rust::Vec<ffi::FfiConsumerOffset> commit_values(const std::vector<ConsumerOffset>& offsets) {
    rust::Vec<ffi::FfiConsumerOffset> values;
    for (const auto& offset : offsets) {
        auto value = offset_entry(offset.bucket);
        value.offset = offset.value.offset;
        if (offset.value.metadata) {
            value.has_metadata = true;
            value.metadata = rust::String(*offset.value.metadata);
        }
        values.push_back(std::move(value));
    }
    return values;
}

// Core reports completions inline on the consumer thread. Run user code only
// after the FFI call and result conversion have released the scanner.
thread_local std::deque<std::pair<OffsetCommitCallback, OffsetCommitResult>> ready_commits;

struct DeliverCommitCallbacks {
    ~DeliverCommitCallbacks() {
        while (!ready_commits.empty()) {
            auto [callback, result] = std::move(ready_commits.front());
            ready_commits.pop_front();
            try {
                callback(result);
            } catch (...) {
                std::fputs("Fluss offset commit callback threw an exception\n", stderr);
            }
        }
    }
};

Result start_commit(ffi::LogScanner* scanner, bool current,
                    const std::vector<ConsumerOffset>& offsets, OffsetCommitCallback callback) {
    if (!scanner) return utils::make_client_error("LogScanner not available");
    if (!callback) return utils::make_client_error("Offset commit callback is empty");
    DeliverCommitCallbacks deliver;
    auto done = std::make_unique<ffi::CommitCallback>(
        [cb = std::move(callback)](ffi::FfiConsumerOffsetsResult& value) mutable {
            ready_commits.emplace_back(std::move(cb), commit_result(std::move(value)));
        });
    return utils::from_ffi_result(
        scanner->begin_commit(current, commit_values(offsets), std::move(done)));
}

OffsetCommitResult commit_sync(ffi::LogScanner* scanner, bool current,
                               const std::vector<ConsumerOffset>& offsets) {
    if (!scanner) return {utils::make_client_error("LogScanner not available"), false, {}};
    DeliverCommitCallbacks deliver;
    return commit_result(scanner->commit_sync(current, commit_values(offsets)));
}
Result read_committed_offsets(const ffi::FfiConsumerOffsetsResult& response,
                              std::vector<CommittedOffset>& out) {
    auto result = utils::from_ffi_result(response.result);
    if (!result.Ok()) return result;
    for (const auto& value : response.offsets) {
        std::optional<OffsetAndMetadata> saved;
        if (value.has_offset) {
            saved = OffsetAndMetadata{value.offset,
                                      value.has_metadata
                                          ? std::optional<std::string>(std::string(value.metadata))
                                          : std::nullopt};
        }
        out.push_back({offset_bucket(value), std::move(saved)});
    }
    return result;
}
}  // namespace

Result LogScanner::SubscribeFromCommitted(const std::vector<TableBucket>& buckets) {
    if (!Available()) return utils::make_client_error("LogScanner not available");
    return utils::from_ffi_result(scanner_->subscribe_from_committed(offset_buckets(buckets)));
}
Result LogScanner::Close() {
    if (!scanner_) return {};
    DeliverCommitCallbacks deliver;
    return utils::from_ffi_result(ffi::close_log_scanner(
        rust::Box<ffi::LogScanner>::from_raw(std::exchange(scanner_, nullptr))));
}
Result Admin::GetConsumerOffsets(const std::string& group_id,
                                 const std::vector<TableBucket>& buckets,
                                 std::vector<CommittedOffset>& out) {
    out.clear();
    if (!Available()) return utils::make_client_error("Admin not available");
    auto response = admin_->get_consumer_offsets(group_id, offset_buckets(buckets));
    return read_committed_offsets(response, out);
}

Result Admin::ListConsumerGroupOffsets(const std::string& group_id,
                                       std::vector<CommittedOffset>& out) {
    out.clear();
    if (!Available()) return utils::make_client_error("Admin not available");
    auto response = admin_->list_consumer_group_offsets(group_id);
    return read_committed_offsets(response, out);
}
OffsetCommitResult Admin::AlterConsumerGroupOffsets(const std::string& group_id,
                                                    const std::vector<ConsumerOffset>& offsets) {
    if (!Available()) return {utils::make_client_error("Admin not available"), false, {}};
    return commit_result(admin_->alter_consumer_group_offsets(group_id, commit_values(offsets)));
}
OffsetCommitResult Admin::DeleteConsumerGroupOffsets(const std::string& group_id,
                                                     const std::vector<TableBucket>& buckets) {
    if (!Available()) return {utils::make_client_error("Admin not available"), false, {}};
    return commit_result(admin_->delete_consumer_group_offsets(group_id, offset_buckets(buckets)));
}
Result Admin::ListConsumerGroups(std::vector<std::string>& out) {
    out.clear();
    if (!Available()) return utils::make_client_error("Admin not available");
    auto response = admin_->list_consumer_groups();
    auto result = utils::from_ffi_result(response.result);
    if (result.Ok())
        for (const auto& group : response.groups) out.push_back(std::string(group.group_id));
    return result;
}
Result Admin::DeleteConsumerGroups(const std::vector<std::string>& groups,
                                   std::vector<ConsumerGroupDeleteResult>& out) {
    out.clear();
    if (!Available()) return utils::make_client_error("Admin not available");
    rust::Vec<rust::String> values;
    for (const auto& group : groups) values.push_back(rust::String(group));
    auto response = admin_->delete_consumer_groups(std::move(values));
    for (const auto& group : response.groups) {
        out.push_back(
            {std::string(group.group_id), utils::from_ffi_result(group.result), group.unknown});
    }
    return utils::from_ffi_result(response.result);
}

Result LogScanner::CommitAsync(OffsetCommitCallback callback) {
    return start_commit(scanner_, true, {}, std::move(callback));
}
Result LogScanner::CommitAsync(const std::vector<ConsumerOffset>& offsets,
                               OffsetCommitCallback callback) {
    return start_commit(scanner_, false, offsets, std::move(callback));
}
OffsetCommitResult LogScanner::CommitSync() { return commit_sync(scanner_, true, {}); }
OffsetCommitResult LogScanner::CommitSync(const std::vector<ConsumerOffset>& offsets) {
    return commit_sync(scanner_, false, offsets);
}

Result RecordBatchLogScanner::SubscribeFromCommitted(const std::vector<TableBucket>& buckets) {
    return scanner_.SubscribeFromCommitted(buckets);
}
Result RecordBatchLogScanner::Close() { return scanner_.Close(); }
Result RecordBatchLogScanner::CommitAsync(OffsetCommitCallback callback) {
    return scanner_.CommitAsync(std::move(callback));
}
Result RecordBatchLogScanner::CommitAsync(const std::vector<ConsumerOffset>& offsets,
                                          OffsetCommitCallback callback) {
    return scanner_.CommitAsync(offsets, std::move(callback));
}
OffsetCommitResult RecordBatchLogScanner::CommitSync() { return scanner_.CommitSync(); }
OffsetCommitResult RecordBatchLogScanner::CommitSync(const std::vector<ConsumerOffset>& offsets) {
    return scanner_.CommitSync(offsets);
}

Result LogScanner::Subscribe(int32_t bucket_id, int64_t start_offset) {
    if (!Available()) {
        return utils::make_client_error("LogScanner not available");
    }

    auto ffi_result = scanner_->subscribe(bucket_id, start_offset);
    return utils::from_ffi_result(ffi_result);
}

Result LogScanner::Subscribe(const std::vector<BucketSubscription>& bucket_offsets) {
    if (!Available()) {
        return utils::make_client_error("LogScanner not available");
    }

    rust::Vec<ffi::FfiBucketSubscription> rust_subs;
    for (const auto& sub : bucket_offsets) {
        ffi::FfiBucketSubscription ffi_sub;
        ffi_sub.bucket_id = sub.bucket_id;
        ffi_sub.offset = sub.offset;
        rust_subs.push_back(ffi_sub);
    }

    auto ffi_result = scanner_->subscribe_buckets(std::move(rust_subs));
    return utils::from_ffi_result(ffi_result);
}

Result LogScanner::SubscribePartitionBuckets(int64_t partition_id, int32_t bucket_id,
                                             int64_t start_offset) {
    if (!Available()) {
        return utils::make_client_error("LogScanner not available");
    }

    auto ffi_result = scanner_->subscribe_partition(partition_id, bucket_id, start_offset);
    return utils::from_ffi_result(ffi_result);
}

Result LogScanner::SubscribePartitionBuckets(
    const std::vector<PartitionBucketSubscription>& subscriptions) {
    if (!Available()) {
        return utils::make_client_error("LogScanner not available");
    }

    rust::Vec<ffi::FfiPartitionBucketSubscription> rust_subs;
    for (const auto& sub : subscriptions) {
        ffi::FfiPartitionBucketSubscription ffi_sub;
        ffi_sub.partition_id = sub.partition_id;
        ffi_sub.bucket_id = sub.bucket_id;
        ffi_sub.offset = sub.offset;
        rust_subs.push_back(ffi_sub);
    }

    auto ffi_result = scanner_->subscribe_partition_buckets(std::move(rust_subs));
    return utils::from_ffi_result(ffi_result);
}

Result LogScanner::Unsubscribe(int32_t bucket_id) {
    if (!Available()) {
        return utils::make_client_error("LogScanner not available");
    }

    auto ffi_result = scanner_->unsubscribe(bucket_id);
    return utils::from_ffi_result(ffi_result);
}

Result LogScanner::UnsubscribePartition(int64_t partition_id, int32_t bucket_id) {
    if (!Available()) {
        return utils::make_client_error("LogScanner not available");
    }

    auto ffi_result = scanner_->unsubscribe_partition(partition_id, bucket_id);
    return utils::from_ffi_result(ffi_result);
}

Result LogScanner::Poll(int64_t timeout_ms, ScanRecords& out) {
    if (!Available()) {
        return utils::make_client_error("LogScanner not available");
    }

    DeliverCommitCallbacks deliver;
    auto result_box = scanner_->poll(timeout_ms);
    if (result_box->sv_has_error()) {
        return utils::make_error(result_box->sv_error_code(),
                                 std::string(result_box->sv_error_message()));
    }

    auto data = std::make_shared<detail::ScanData>(nullptr, detail::ColumnMap{});
    data->raw = result_box.into_raw();
    // Build column map eagerly — shared by all RowViews/BucketRecords.
    auto col_count = data->raw->sv_column_count();
    for (size_t i = 0; i < col_count; ++i) {
        auto name = data->raw->sv_column_name(i);
        data->columns[std::string(name.data(), name.size())] = {
            i, static_cast<TypeId>(data->raw->sv_column_type(i))};
    }
    out.data_ = std::move(data);
    return utils::make_ok();
}

static rust::Vec<ffi::FfiReaderStopOffset> to_ffi_reader_offsets(
    const std::vector<ReaderStopOffset>& offsets) {
    rust::Vec<ffi::FfiReaderStopOffset> result;
    result.reserve(offsets.size());
    for (const auto& [bucket, offset] : offsets) {
        result.push_back({bucket.table_id, bucket.partition_id.has_value(),
                          bucket.partition_id.value_or(0), bucket.bucket_id, offset});
    }
    return result;
}

#ifdef FLUSS_ENABLE_UNION_READ
Result Table::CaptureUnionReadContext(std::vector<uint8_t>& out) const {
    if (!table_) return utils::make_client_error("Table not available");
    rust::Vec<uint8_t> bytes;
    auto status = utils::from_ffi_result(table_->capture_union_context(bytes));
    if (status.Ok()) out.assign(bytes.begin(), bytes.end());
    return status;
}

Result TableScan::CreateBoundedUnionReader(const std::vector<uint8_t>& ctx, UnionReadReader& out,
                                           const UnionReadOptions& options) const {
    return OpenUnionReader(ctx, false, nullptr, out, options);
}

Result TableScan::CreateStreamingUnionReader(const std::vector<uint8_t>& ctx, UnionReadReader& out,
                                             const UnionReadOptions& options) const {
    return OpenUnionReader(ctx, true, nullptr, out, options);
}

Result TableScan::ResumeUnionReadBootstrap(const std::vector<uint8_t>& ctx,
                                           const std::vector<std::string>& completed_tasks,
                                           UnionReadReader& out,
                                           const UnionReadOptions& options) const {
    return OpenUnionReader(ctx, true, nullptr, out, options, completed_tasks);
}

Result TableScan::ResumeStreamingUnionReader(const std::vector<uint8_t>& ctx,
                                             const UnionReadCheckpoint& checkpoint,
                                             UnionReadReader& out,
                                             const UnionReadOptions& options) const {
    return OpenUnionReader(ctx, true, &checkpoint, out, options);
}

Result TableScan::OpenUnionReader(const std::vector<uint8_t>& ctx, bool streaming,
                                  const UnionReadCheckpoint* checkpoint, UnionReadReader& out,
                                  const UnionReadOptions& options,
                                  const std::vector<std::string>& completed_tasks) const {
    if (!table_) return utils::make_client_error("Table not available");
    if (limit_) return utils::make_client_error("UnionRead does not support Limit");
    ffi::FfiUnionOptions opts{};
    opts.mode = checkpoint  ? ffi::FfiUnionMode::Resume
                : streaming ? ffi::FfiUnionMode::Streaming
                            : ffi::FfiUnionMode::Bounded;
    if (!streaming && (options.bootstrap_concurrency || options.partition_discovery_interval_ms))
        return utils::make_client_error("Streaming options require a streaming UnionRead reader");
    if (options.bootstrap_concurrency == 0 ||
        options.partition_discovery_interval_ms.value_or(1) <= 0)
        return utils::make_client_error(
            "Bootstrap concurrency and discovery interval must be positive");
    opts.bootstrap_concurrency = options.bootstrap_concurrency.value_or(0);
    opts.discovery_interval_ms = options.partition_discovery_interval_ms.value_or(0);
    opts.has_projection = !std::holds_alternative<std::monostate>(projection_);
    try {
        for (const auto& token : completed_tasks)
            opts.completed_tasks.push_back(rust::String(token));
        opts.predicate = EncodePredicate().nodes;
        if (auto indices = std::get_if<std::vector<size_t>>(&projection_)) {
            for (auto index : *indices) opts.projection.push_back(index);
        } else {
            for (auto name : ProjectionNames())
                opts.names.push_back(rust::String(name.data(), name.size()));
        }
        for (const auto& [k, v] : options.catalog_properties)
            opts.properties.push_back({rust::String(k), rust::String(v)});
    } catch (const std::invalid_argument& e) {
        return utils::make_client_error(e.what());
    }
    opts.has_budget = options.pk_memory_budget_bytes.has_value();
    opts.budget = options.pk_memory_budget_bytes.value_or(0);
    if (checkpoint) {
        opts.view_digest = checkpoint->view_digest;
        opts.offsets = to_ffi_reader_offsets(checkpoint->next_offsets);
    }
    auto opened = table_->open_union({ctx.data(), ctx.size()}, std::move(opts));
    auto result = utils::from_ffi_result(opened.result);
    if (result.Ok()) out.reader_.reset(utils::ptr_from_ffi<ffi::UnionReader>(opened));
    return result;
}

void UnionReadReader::Deleter::operator()(ffi::UnionReader* ptr) const noexcept {
    ffi::delete_union_reader(ptr);
}

static Result import_union_batch(ArrowArray& data, ArrowSchema& schema,
                                 std::shared_ptr<arrow::RecordBatch>& out) {
    auto batch = arrow::ImportRecordBatch(&data, &schema);
    if (!batch.ok()) return utils::make_client_error(batch.status().ToString());
    out = std::move(batch).ValueOrDie();
    return utils::make_ok();
}

Result UnionReadReader::Next(int64_t timeout_ms, UnionReadEvent& out) {
    if (!reader_) return utils::make_client_error("UnionRead reader not available");
    if (timeout_ms < 0) return utils::make_client_error("Negative UnionRead timeout");
    ArrowArray array{};
    ArrowSchema schema{};
    auto event = reader_->union_next(timeout_ms, reinterpret_cast<size_t>(&array),
                                     reinterpret_cast<size_t>(&schema));
    auto result = utils::from_ffi_result(event.result);
    if (!result.Ok()) return result;
    UnionReadEvent next;
    next.kind = event.kind;
    next.task_token = std::string(event.task);
    switch (event.kind) {
        case UnionReadKind::Snapshot:
        case UnionReadKind::BucketSnapshot: {
            auto status = import_union_batch(array, schema, next.snapshot);
            if (!status.Ok()) return status;
            if (event.kind == UnionReadKind::BucketSnapshot)
                next.bucket = to_table_bucket(event.bucket);
            break;
        }
        case UnionReadKind::SchemaChanged:
            next.captured_schema_id = event.captured_schema_id;
            next.observed_schema_id = event.observed_schema_id;
            break;
        case UnionReadKind::Changes:
            for (const auto& b : event.changes) {
                ArrowArray data{};
                ArrowSchema type{};
                auto status = utils::from_ffi_result(b.data->export_union_batch(
                    reinterpret_cast<size_t>(&data), reinterpret_cast<size_t>(&type)));
                if (!status.Ok()) return status;
                UnionReadChangeBatch change{to_table_bucket(b.bucket), nullptr, {}};
                status = import_union_batch(data, type, change.batch);
                if (!status.Ok()) return status;
                for (auto kind : b.changes)
                    change.change_types.push_back(static_cast<ChangeType>(kind));
                next.changes.push_back(std::move(change));
            }
            break;
        default:
            break;
    }
    for (const auto& o : event.offsets) next.next_offsets.push_back({to_table_bucket(o), o.offset});
    if (next.kind == UnionReadKind::SnapshotFinished)
        next.checkpoint = UnionReadCheckpoint{event.view_digest, std::move(next.next_offsets)};
    out = std::move(next);
    return utils::make_ok();
}
#endif

ArrowRecordBatch::ArrowRecordBatch(std::shared_ptr<arrow::RecordBatch> batch, int64_t table_id,
                                   int64_t partition_id, int32_t bucket_id,
                                   int64_t base_offset, int64_t commit_timestamp,
                                   int32_t schema_id) noexcept
    : batch_(std::move(batch)),
      table_id_(table_id),
      partition_id_(partition_id),
      bucket_id_(bucket_id),
      base_offset_(base_offset),
      commit_timestamp_(commit_timestamp),
      schema_id_(schema_id) {}

bool ArrowRecordBatch::Available() const { return batch_ != nullptr; }

int64_t ArrowRecordBatch::NumRows() const {
    if (!Available()) return 0;
    return batch_->num_rows();
}

int64_t ArrowRecordBatch::GetTableId() const {
    if (!Available()) return 0;
    return this->table_id_;
}

int64_t ArrowRecordBatch::GetPartitionId() const {
    if (!Available()) return -1;
    return this->partition_id_;
}

int32_t ArrowRecordBatch::GetBucketId() const {
    if (!Available()) return -1;
    return this->bucket_id_;
}

int64_t ArrowRecordBatch::GetBaseOffset() const {
    if (!Available()) return -1;
    return this->base_offset_;
}

int64_t ArrowRecordBatch::GetLastOffset() const {
    if (!Available()) return -1;
    return this->base_offset_ + this->NumRows() - 1;
}

int64_t ArrowRecordBatch::GetCommitTimestamp() const {
    if (!Available()) return NO_COMMIT_TIMESTAMP;
    return this->commit_timestamp_;
}

int32_t ArrowRecordBatch::GetSchemaId() const {
    if (!Available()) return NO_SCHEMA_ID;
    return this->schema_id_;
}

namespace detail {
// Imports FFI Arrow batches (C Data Interface) into C++ ArrowRecordBatch
// wrappers. A friend of ArrowRecordBatch so it can build the wrapper's private
// ctor; shared by LogScanner::PollRecordBatch and BatchScanner.
struct ArrowBatchImporter {
    static Result Import(ffi::FfiArrowRecordBatches& src, ArrowRecordBatches& out) {
        out.batches.clear();
        return ImportAppend(src, out);
    }

    static Result ImportAppend(ffi::FfiArrowRecordBatches& src, ArrowRecordBatches& out) {
        // Arrow consumes the contents, but Rust still owns each pair of container structs.
        // Keep all pairs owned until exit, including the suffix after a failed import.
        struct Release {
            ffi::FfiArrowRecordBatches& source;
            ~Release() {
                for (const auto& batch : source.batches) {
                    ffi::free_arrow_ffi_structures(batch.array_ptr, batch.schema_ptr);
                }
            }
        } release{src};
        for (const auto& ffi_batch : src.batches) {
            auto* c_array = reinterpret_cast<struct ArrowArray*>(ffi_batch.array_ptr);
            auto* c_schema = reinterpret_cast<struct ArrowSchema*>(ffi_batch.schema_ptr);

            auto import_result = arrow::ImportRecordBatch(c_array, c_schema);
            if (!import_result.ok()) {
                return utils::make_client_error("Failed to import Arrow record batch: " +
                                                import_result.status().ToString());
            }
            out.batches.push_back(std::unique_ptr<ArrowRecordBatch>(new ArrowRecordBatch(
                import_result.ValueOrDie(), ffi_batch.table_id, ffi_batch.partition_id,
                ffi_batch.bucket_id, ffi_batch.base_offset, ffi_batch.commit_timestamp,
                ffi_batch.schema_id)));
        }
        return utils::make_ok();
    }

    static Result ImportOne(ffi::FfiArrowRecordBatches& src,
                            std::unique_ptr<ArrowRecordBatch>& out) {
        ArrowRecordBatches batches;
        auto result = Import(src, batches);
        if (!result.Ok()) {
            return result;
        }
        if (batches.Size() > 1) {
            return utils::make_client_error("Bounded reader returned more than one record batch");
        }
        out = batches.Empty() ? nullptr : std::move(batches.batches.front());
        return utils::make_ok();
    }
};
}  // namespace detail

Result LogScanner::PollRecordBatch(int64_t timeout_ms, ArrowRecordBatches& out) {
    if (!Available()) {
        return utils::make_client_error("LogScanner not available");
    }

    DeliverCommitCallbacks deliver;
    auto ffi_result = scanner_->poll_record_batch(timeout_ms);
    auto result = utils::from_ffi_result(ffi_result.result);
    if (!result.Ok()) {
        return result;
    }
    return detail::ArrowBatchImporter::Import(ffi_result.arrow_batches, out);
}

// ============================================================================
// RecordBatchLogScanner
// ============================================================================

RecordBatchLogScanner::RecordBatchLogScanner() noexcept = default;

RecordBatchLogScanner::RecordBatchLogScanner(ffi::LogScanner* scanner) noexcept
    : scanner_(scanner) {}

RecordBatchLogScanner::~RecordBatchLogScanner() noexcept = default;

RecordBatchLogScanner::RecordBatchLogScanner(RecordBatchLogScanner&& other) noexcept = default;

RecordBatchLogScanner& RecordBatchLogScanner::operator=(RecordBatchLogScanner&& other) noexcept =
    default;

bool RecordBatchLogScanner::Available() const { return scanner_.Available(); }

Result RecordBatchLogScanner::Subscribe(int32_t bucket_id, int64_t start_offset) {
    return scanner_.Subscribe(bucket_id, start_offset);
}

Result RecordBatchLogScanner::Subscribe(const std::vector<BucketSubscription>& bucket_offsets) {
    return scanner_.Subscribe(bucket_offsets);
}

Result RecordBatchLogScanner::SubscribePartitionBuckets(int64_t partition_id, int32_t bucket_id,
                                                        int64_t start_offset) {
    return scanner_.SubscribePartitionBuckets(partition_id, bucket_id, start_offset);
}

Result RecordBatchLogScanner::SubscribePartitionBuckets(
    const std::vector<PartitionBucketSubscription>& subscriptions) {
    return scanner_.SubscribePartitionBuckets(subscriptions);
}

Result RecordBatchLogScanner::Unsubscribe(int32_t bucket_id) {
    return scanner_.Unsubscribe(bucket_id);
}

Result RecordBatchLogScanner::UnsubscribePartition(int64_t partition_id, int32_t bucket_id) {
    return scanner_.UnsubscribePartition(partition_id, bucket_id);
}

Result RecordBatchLogScanner::Poll(int64_t timeout_ms, ArrowRecordBatches& out) {
    return scanner_.PollRecordBatch(timeout_ms, out);
}

Result RecordBatchLogScanner::CreateRecordBatchLogReaderUntilLatest(const Admin& admin,
                                                                    RecordBatchLogReader& out) && {
    auto result = scanner_.CreateRecordBatchLogReaderUntilLatest(admin, out);
    if (result.Ok()) {
        scanner_ = LogScanner();
    }
    return result;
}

Result RecordBatchLogScanner::CreateRecordBatchLogReaderUntilOffsets(
    const std::vector<ReaderStopOffset>& offsets, RecordBatchLogReader& out) && {
    auto result = scanner_.CreateRecordBatchLogReaderUntilOffsets(offsets, out);
    if (result.Ok()) {
        scanner_ = LogScanner();
    }
    return result;
}

Result RecordBatchLogScanner::CreateRecordBatchLogReaderFromRanges(
    const std::vector<RecordBatchLogReadRange>& ranges, RecordBatchLogReader& out) && {
    auto result = scanner_.CreateRecordBatchLogReaderFromRanges(ranges, out);
    if (result.Ok()) {
        scanner_ = LogScanner();
    }
    return result;
}

Result RecordBatchLogScanner::CreateRecordBatchLogReaderBetweenTimestamps(
    const Admin& admin, const std::vector<TableBucket>& buckets, const TimestampRange& range,
    RecordBatchLogReader& out) && {
    auto result =
        scanner_.CreateRecordBatchLogReaderBetweenTimestamps(admin, buckets, range, out);
    if (result.Ok()) {
        scanner_ = LogScanner();
    }
    return result;
}

// ============================================================================
// RecordBatchLogReader
// ============================================================================

Result LogScanner::CreateRecordBatchLogReaderUntilLatest(const Admin& admin,
                                                         RecordBatchLogReader& out) {
    if (!Available()) {
        return utils::make_client_error("LogScanner not available");
    }
    if (!admin.Available()) {
        return utils::make_client_error("Admin not available");
    }

    auto ffi_result = scanner_->create_record_batch_log_reader_until_latest(*admin.admin_);
    auto result = utils::from_ffi_result(ffi_result.result);
    if (result.Ok()) {
        out.Destroy();
        out.reader_ = utils::ptr_from_ffi<ffi::RecordBatchLogReader>(ffi_result);
    }
    return result;
}

Result LogScanner::CreateRecordBatchLogReaderUntilOffsets(
    const std::vector<ReaderStopOffset>& offsets, RecordBatchLogReader& out) {
    if (!Available()) {
        return utils::make_client_error("LogScanner not available");
    }

    auto ffi_result =
        scanner_->create_record_batch_log_reader_until_offsets(to_ffi_reader_offsets(offsets));
    auto result = utils::from_ffi_result(ffi_result.result);
    if (result.Ok()) {
        out.Destroy();
        out.reader_ = utils::ptr_from_ffi<ffi::RecordBatchLogReader>(ffi_result);
    }
    return result;
}

Result LogScanner::CreateRecordBatchLogReaderFromRanges(
    const std::vector<RecordBatchLogReadRange>& ranges, RecordBatchLogReader& out) {
    if (!Available()) {
        return utils::make_client_error("LogScanner not available");
    }

    rust::Vec<ffi::FfiBoundedLogReadRange> ffi_ranges;
    for (const auto& range : ranges) {
        ffi::FfiBoundedLogReadRange ffi_range;
        ffi_range.table_id = range.bucket.table_id;
        ffi_range.has_partition_id = range.bucket.partition_id.has_value();
        ffi_range.partition_id = range.bucket.partition_id.value_or(0);
        ffi_range.bucket_id = range.bucket.bucket_id;
        ffi_range.starting_offset = range.starting_offset;
        ffi_range.stopping_offset = range.stopping_offset;
        ffi_ranges.push_back(ffi_range);
    }

    auto ffi_result = scanner_->create_record_batch_log_reader_from_ranges(std::move(ffi_ranges));
    auto result = utils::from_ffi_result(ffi_result.result);
    if (result.Ok()) {
        out.Destroy();
        out.reader_ = utils::ptr_from_ffi<ffi::RecordBatchLogReader>(ffi_result);
    }
    return result;
}

Result LogScanner::CreateRecordBatchLogReaderBetweenTimestamps(
    const Admin& admin, const std::vector<TableBucket>& buckets, const TimestampRange& range,
    RecordBatchLogReader& out) {
    if (!Available()) {
        return utils::make_client_error("LogScanner not available");
    }
    if (!admin.Available()) {
        return utils::make_client_error("Admin not available");
    }

    rust::Vec<ffi::FfiReaderBucket> ffi_buckets;
    for (const auto& bucket : buckets) {
        ffi::FfiReaderBucket ffi_bucket;
        ffi_bucket.table_id = bucket.table_id;
        ffi_bucket.has_partition_id = bucket.partition_id.has_value();
        ffi_bucket.partition_id = bucket.partition_id.value_or(0);
        ffi_bucket.bucket_id = bucket.bucket_id;
        ffi_buckets.push_back(ffi_bucket);
    }

    auto ffi_result = scanner_->create_record_batch_log_reader_between_timestamps(
        *admin.admin_, std::move(ffi_buckets), range.starting_timestamp_ms,
        range.stopping_timestamp_ms);
    auto result = utils::from_ffi_result(ffi_result.result);
    if (result.Ok()) {
        out.Destroy();
        out.reader_ = utils::ptr_from_ffi<ffi::RecordBatchLogReader>(ffi_result);
    }
    return result;
}

RecordBatchLogReader::RecordBatchLogReader() noexcept = default;

RecordBatchLogReader::RecordBatchLogReader(ffi::RecordBatchLogReader* reader) noexcept
    : reader_(reader) {}

RecordBatchLogReader::~RecordBatchLogReader() noexcept { Destroy(); }

void RecordBatchLogReader::Destroy() noexcept {
    if (reader_) {
        ffi::delete_record_batch_log_reader(reader_);
        reader_ = nullptr;
    }
}

RecordBatchLogReader::RecordBatchLogReader(RecordBatchLogReader&& other) noexcept
    : reader_(other.reader_) {
    other.reader_ = nullptr;
}

RecordBatchLogReader& RecordBatchLogReader::operator=(RecordBatchLogReader&& other) noexcept {
    if (this != &other) {
        Destroy();
        reader_ = other.reader_;
        other.reader_ = nullptr;
    }
    return *this;
}

bool RecordBatchLogReader::Available() const { return reader_ != nullptr; }

Result RecordBatchLogReader::NextBatch(int64_t timeout_ms, RecordBatchReadResult& out) {
    // Default to Finished so that a caller which ignores the returned Result
    // and only inspects out.status still terminates instead of spinning on a
    // stale TimedOut value. Only a fully successful call writes the real
    // terminal status back to `out`.
    out.status = BoundedReadStatus::Finished;
    out.batch.reset();

    if (!Available()) {
        return utils::make_client_error("RecordBatchLogReader not available");
    }

    auto ffi_result = reader_->record_batch_log_reader_next_batch(timeout_ms);
    auto result = utils::from_ffi_result(ffi_result.result);
    if (!result.Ok()) {
        return result;
    }
    BoundedReadStatus status;
    switch (ffi_result.status) {
        case 0:
            status = BoundedReadStatus::BatchAvailable;
            break;
        case 1:
            status = BoundedReadStatus::TimedOut;
            break;
        case 2:
            status = BoundedReadStatus::Finished;
            break;
        default:
            return utils::make_client_error("Unknown bounded read status: " +
                                            std::to_string(ffi_result.status));
    }
    std::unique_ptr<ArrowRecordBatch> batch;
    result = detail::ArrowBatchImporter::ImportOne(ffi_result.arrow_batches, batch);
    if (!result.Ok()) {
        return result;
    }
    if (status == BoundedReadStatus::BatchAvailable && !batch) {
        return utils::make_client_error("Bounded reader reported a batch without returning one");
    }
    if (status != BoundedReadStatus::BatchAvailable && batch) {
        return utils::make_client_error("Bounded reader returned a batch for a terminal status");
    }
    out.status = status;
    out.batch = std::move(batch);
    return utils::make_ok();
}

Result RecordBatchLogReader::CollectAllBatches(int64_t timeout_ms, ArrowRecordBatches& out) {
    if (!Available()) {
        return utils::make_client_error("RecordBatchLogReader not available");
    }

    auto ffi_result = reader_->record_batch_log_reader_collect_all_batches(timeout_ms);
    auto result = utils::from_ffi_result(ffi_result.result);
    if (!result.Ok()) {
        return result;
    }
    // Batches collected before the budget expired are part of the result, so
    // they are appended even when the collection is incomplete.
    result = detail::ArrowBatchImporter::ImportAppend(ffi_result.arrow_batches, out);
    if (!result.Ok()) {
        return result;
    }
    switch (ffi_result.status) {
        case static_cast<int32_t>(BoundedReadStatus::Finished):
            return utils::make_ok();
        case static_cast<int32_t>(BoundedReadStatus::TimedOut):
            return utils::make_error(
                ErrorCode::REQUEST_TIME_OUT,
                "CollectAllBatches timed out before every stopping offset was reached");
        default:
            return utils::make_client_error("Unknown bounded read status: " +
                                           std::to_string(ffi_result.status));
    }
}

// ============================================================================
// BatchScanner
// ============================================================================

BatchScanner::BatchScanner() noexcept = default;

BatchScanner::BatchScanner(ffi::BatchScanner* scanner) noexcept : scanner_(scanner) {}

BatchScanner::~BatchScanner() noexcept { Destroy(); }

void BatchScanner::Destroy() noexcept {
    if (scanner_) {
        ffi::delete_batch_scanner(scanner_);
        scanner_ = nullptr;
    }
}

BatchScanner::BatchScanner(BatchScanner&& other) noexcept
    : scanner_(other.scanner_), bucket_(other.bucket_) {
    other.scanner_ = nullptr;
}

BatchScanner& BatchScanner::operator=(BatchScanner&& other) noexcept {
    if (this != &other) {
        Destroy();
        scanner_ = other.scanner_;
        bucket_ = other.bucket_;
        other.scanner_ = nullptr;
    }
    return *this;
}

bool BatchScanner::Available() const { return scanner_ != nullptr; }

Result BatchScanner::NextBatch(ArrowRecordBatches& out) {
    if (!Available()) {
        return utils::make_client_error("BatchScanner not available");
    }
    auto ffi_result = scanner_->next_batch();
    auto result = utils::from_ffi_result(ffi_result.result);
    if (!result.Ok()) {
        return result;
    }
    return detail::ArrowBatchImporter::Import(ffi_result.arrow_batches, out);
}

Result BatchScanner::CollectAllBatches(ArrowRecordBatches& out) {
    if (!Available()) {
        return utils::make_client_error("BatchScanner not available");
    }
    auto ffi_result = scanner_->collect_all_batches();
    auto result = utils::from_ffi_result(ffi_result.result);
    if (!result.Ok()) {
        return result;
    }
    return detail::ArrowBatchImporter::Import(ffi_result.arrow_batches, out);
}

}  // namespace fluss
