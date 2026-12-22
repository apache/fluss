// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

use super::arrow::VARIANT_EXTENSION;
use crate::error::{Error, Result};
use crate::row::variant::{Container, dictionary as parse_dictionary};
use arrow::array::{
    Array, ArrayRef, AsArray, BinaryBuilder, RecordBatch, RecordBatchOptions, StructArray,
};
use arrow::datatypes::{DataType, Field, Fields, Schema, SchemaRef, TimeUnit};
use parquet_variant::VariantMetadata;
use std::collections::HashSet;
use std::sync::Arc;

fn invalid(message: &str) -> Error {
    Error::corrupt_message(format!("Invalid VARIANT storage: {message}"))
}

fn children(field: &Field) -> Result<&Fields> {
    match field.data_type() {
        DataType::Struct(fields) => Ok(fields),
        _ => Err(invalid("expected struct")),
    }
}

fn child<'a>(fields: &'a Fields, name: &str) -> Result<&'a Field> {
    fields
        .find(name)
        .map(|(_, field)| field.as_ref())
        .ok_or_else(|| invalid("missing storage child"))
}

pub(super) fn validate_storage(field: &Field) -> Result<()> {
    storage_indices(children(field)?).map(|_| ())
}

// Arrow permits either order, and both buffers have the same physical type.
pub(crate) fn storage_indices(fields: &Fields) -> Result<(usize, usize)> {
    if fields.len() != 2 {
        return Err(invalid("expected only metadata and value"));
    }
    binary_indices(fields)
}

fn binary_indices(fields: &Fields) -> Result<(usize, usize)> {
    let (metadata_index, metadata) = fields
        .find("metadata")
        .ok_or_else(|| invalid("missing metadata"))?;
    let (value_index, value) = fields
        .find("value")
        .ok_or_else(|| invalid("missing value"))?;
    if metadata.is_nullable()
        || !value.is_nullable()
        || metadata.data_type() != &DataType::Binary
        || value.data_type() != &DataType::Binary
    {
        return Err(invalid(
            "expected required metadata and nullable binary value",
        ));
    }
    Ok((metadata_index, value_index))
}

fn validate_physical(field: &Field) -> Result<()> {
    let fields = children(field)?;
    let (_, value_index) = binary_indices(fields)?;
    let value = &fields[value_index];
    if fields.len() == 2 {
        return Ok(());
    }
    let typed = child(fields, "typed_value")?;
    if fields.len() != 3 || !typed.is_nullable() {
        return Err(invalid("invalid typed_value"));
    }
    let mut names = HashSet::new();
    for selected in children(typed)? {
        let pair = children(selected)?;
        let scalar = child(pair, "typed_value")?;
        if selected.is_nullable()
            || !names.insert(selected.name())
            || pair.len() != 2
            || child(pair, "value")? != value.as_ref()
            || !scalar.is_nullable()
        {
            return Err(invalid(
                "expected unique fields with binary fallback and typed value",
            ));
        }
        match scalar.data_type() {
            DataType::Boolean
            | DataType::Int8
            | DataType::Int16
            | DataType::Int32
            | DataType::Int64
            | DataType::Float32
            | DataType::Float64
            | DataType::Utf8
            | DataType::Date32 => {}
            DataType::Timestamp(TimeUnit::Microsecond, zone)
                if zone.as_deref().is_none_or(|z| z == "UTC") => {}
            _ => return Err(invalid("unsupported typed field")),
        }
    }
    Ok(())
}

fn wire_field(field: &Field) -> Field {
    let ty = match field.data_type() {
        DataType::Timestamp(unit, _) => DataType::Timestamp(*unit, None),
        DataType::List(item) => DataType::List(Arc::new(wire_field(item).with_name("element"))),
        DataType::Map(entries, sorted) => DataType::Map(Arc::new(wire_field(entries)), *sorted),
        DataType::Struct(children) => {
            DataType::Struct(children.iter().map(|f| wire_field(f)).collect())
        }
        _ => return field.clone(),
    };
    field.clone().with_data_type(ty)
}

/// The embedded layout may expand top-level VARIANT columns only. Keep the logical
/// types for siblings (Java uses different list element names and LTZ annotations).
pub(super) fn physical_schema(ipc: arrow::ipc::Schema<'_>, logical: &Schema) -> Result<SchemaRef> {
    // arrow-rs 59 uses infallible conversions for IPC field descriptors, including
    // panics for unsupported type parameters. Surface malformed batches as scan errors.
    let schema = std::panic::catch_unwind(|| arrow::ipc::convert::fb_to_schema(ipc))
        .map_err(|_| invalid("invalid IPC schema"))?;
    if schema.fields.len() != logical.fields.len() {
        return Err(invalid("column count differs from write schema"));
    }
    let mut fields = logical.fields.to_vec();
    for (expected, actual) in fields.iter_mut().zip(&schema.fields) {
        if expected.name() != actual.name() || expected.is_nullable() != actual.is_nullable() {
            return Err(invalid("field differs from write schema"));
        }
        if expected.extension_type_name() == Some(VARIANT_EXTENSION)
            && actual.data_type() != expected.data_type()
        {
            if actual.extension_type_name() != Some(VARIANT_EXTENSION) {
                return Err(invalid("missing extension name"));
            }
            validate_physical(actual)?;
            *expected = actual.clone();
        } else if actual.data_type() != expected.data_type()
            && actual.data_type() != wire_field(expected).data_type()
            && super::arrow::erase_read_irrelevant(actual.data_type())
                != super::arrow::erase_read_irrelevant(expected.data_type())
        {
            return Err(invalid("unexpected change to another column"));
        }
    }
    Ok(Arc::new(Schema::new(fields)))
}

pub(super) fn restore(
    batch: RecordBatch,
    logical: &SchemaRef,
    columns: Option<&[usize]>,
) -> Result<RecordBatch> {
    let schema = match columns {
        Some(indices) => Arc::new(logical.project(indices)?),
        None => logical.clone(),
    };
    let (_, mut arrays, count) = batch.into_parts();
    for (field, column) in schema.fields.iter().zip(&mut arrays) {
        if field.extension_type_name() == Some(VARIANT_EXTENSION)
            && field.data_type() != column.data_type()
        {
            *column = restore_column(column.as_struct(), children(field)?)?;
        }
    }
    Ok(RecordBatch::try_new_with_options(
        schema,
        arrays,
        &RecordBatchOptions::new().with_row_count(Some(count)),
    )?)
}

fn byte_width(v: usize) -> usize {
    ((usize::BITS - v.leading_zeros()).div_ceil(8) as usize).max(1)
}

// External writers can omit keys carried in the physical schema. An unsorted
// dictionary may repeat names. WritableMetadataBuilder would deduplicate them
// and change the IDs in nested values that we copy verbatim.
fn extend_dictionary(md: &VariantMetadata<'_>, extra: &[&str]) -> Result<Vec<u8>> {
    let names = || md.iter().chain(extra.iter().copied());
    let count = md.len() + extra.len();
    let size: usize = names().map(str::len).sum();
    let width = byte_width(count.max(size));
    let total = 1 + (count + 2) * width + size;
    if total > 16 << 20 {
        return Err(invalid("dictionary exceeds 16 MiB"));
    }
    let mut out = Vec::with_capacity(total);
    let sorted = names().is_sorted_by(|a, b| a < b);
    out.push(1 | (u8::from(sorted) << 4) | ((width - 1) as u8) << 6);
    out.extend_from_slice(&count.to_le_bytes()[..width]);
    let mut offset = 0usize;
    out.extend_from_slice(&offset.to_le_bytes()[..width]);
    for name in names() {
        offset += name.len();
        out.extend_from_slice(&offset.to_le_bytes()[..width]);
    }
    for name in names() {
        out.extend_from_slice(name.as_bytes());
    }
    Ok(out)
}

// Parquet object header, dictionary IDs, offsets including the end, then
// payload. Copy child slices verbatim: converting through Arrow's scalar
// representation would change the width tag of a high-scale decimal.
fn encode_object(entries: &mut [(&str, u32, &[u8])], out: &mut Vec<u8>) -> Result<()> {
    entries.sort_unstable_by_key(|e| e.0);
    if entries.windows(2).any(|w| w[0].0 == w[1].0) {
        return Err(invalid("duplicate field in typed data and residual"));
    }
    let size = entries
        .iter()
        .try_fold(0usize, |n, e| n.checked_add(e.2.len()))
        .ok_or_else(|| invalid("object too large"))?;
    let ids = byte_width(entries.iter().map(|e| e.1).max().unwrap_or(0) as usize);
    let offsets = byte_width(size);
    let count = entries.len();
    let large = count > 255;
    let count_size = if large { 4 } else { 1 };
    let header_size = 1 + count_size + ids * count + offsets * (count + 1);
    if size > 16 << 20 || header_size + size > 16 << 20 {
        return Err(invalid("object exceeds 16 MiB"));
    }
    out.clear();
    out.reserve(header_size + size);
    out.push(2 | ((offsets - 1) as u8) << 2 | ((ids - 1) as u8) << 4 | u8::from(large) << 6);
    out.extend_from_slice(&count.to_le_bytes()[..count_size]);
    for (_, id, _) in entries.iter() {
        out.extend_from_slice(&id.to_le_bytes()[..ids]);
    }
    let mut end = 0usize;
    out.extend_from_slice(&end.to_le_bytes()[..offsets]);
    for (_, _, bytes) in entries.iter() {
        end += bytes.len();
        out.extend_from_slice(&end.to_le_bytes()[..offsets]);
    }
    for (_, _, bytes) in entries.iter() {
        out.extend_from_slice(bytes);
    }
    Ok(())
}

fn restore_column(array: &StructArray, fields: &Fields) -> Result<ArrayRef> {
    // Java identifies the children by name, including the fallback/typed pair.
    // Resolve their positions once per batch after validating the storage schema.
    let metadata = array.column_by_name("metadata").unwrap();
    let residual = array.column_by_name("value").unwrap();
    let Some(typed) = array.column_by_name("typed_value") else {
        return Ok(Arc::new(StructArray::try_new(
            fields.clone(),
            vec![metadata.clone(), residual.clone()],
            array.nulls().cloned(),
        )?));
    };
    let metadata = metadata.as_binary::<i32>();
    let residual = residual.as_binary::<i32>();
    let typed = typed.as_struct();
    let selected: Vec<_> = typed
        .fields()
        .iter()
        .zip(typed.columns())
        .map(|(field, column)| {
            let pair = column.as_struct();
            (
                field.name().as_str(),
                pair,
                pair.column_by_name("value").unwrap().as_binary::<i32>(),
                pair.column_by_name("typed_value").unwrap(),
            )
        })
        .collect();
    let mut values = BinaryBuilder::new();
    let mut dictionaries = BinaryBuilder::new();
    let mut ranges = Vec::with_capacity(selected.len());
    let mut scalars = Vec::new();
    let mut encoded = Vec::new();
    let mut extra = Vec::new();
    for i in 0..array.len() {
        if array.is_null(i) {
            values.append_null();
            dictionaries.append_null();
            continue;
        }
        if metadata.is_null(i) {
            return Err(invalid("missing metadata"));
        }
        let dictionary = metadata.value(i);
        if typed.is_null(i) {
            if residual.is_null(i) {
                return Err(invalid("missing value"));
            }
            dictionaries.append_value(dictionary);
            values.append_value(residual.value(i));
            continue;
        }

        let md = parse_dictionary(dictionary, residual.value(i))?;
        let mut entries = Vec::with_capacity(selected.len());
        if residual.is_valid(i) {
            let bytes = residual.value(i);
            if bytes.first().is_none_or(|tag| tag & 3 != 2) {
                return Err(invalid("residual is not an object"));
            }
            let obj = Container::new(bytes)?;
            for k in 0..obj.len() {
                entries.push((obj.name(&md, k)?, obj.id(k), obj.child(k)));
            }
        }
        extra.clear();
        scalars.clear();
        ranges.clear();
        for &(name, pair, fallback, scalar) in &selected {
            if pair.is_null(i) {
                return Err(invalid("missing field struct"));
            }
            if fallback.is_null(i) && scalar.is_null(i) {
                continue;
            }
            let id = match md.get_entry(name) {
                Some((id, _)) => id,
                None => {
                    let id = md.len() + extra.len();
                    extra.push(name);
                    id as u32
                }
            };
            if fallback.is_valid(i) {
                if scalar.is_valid(i) {
                    return Err(invalid("field has both value and typed_value"));
                }
                entries.push((name, id, fallback.value(i)));
            } else {
                let start = scalars.len();
                append_scalar(&mut scalars, scalar, i)?;
                ranges.push((name, id, start..scalars.len()));
            }
        }
        entries.extend(
            ranges
                .drain(..)
                .map(|(name, id, r)| (name, id, &scalars[r])),
        );
        encode_object(&mut entries, &mut encoded)?;
        let extended;
        let dictionary = if extra.is_empty() {
            dictionary
        } else {
            extended = extend_dictionary(&md, &extra)?;
            &extended
        };
        crate::row::Variant::new(dictionary, &encoded)?;
        dictionaries.append_value(dictionary);
        values.append_value(&encoded);
    }
    Ok(Arc::new(StructArray::try_new(
        fields.clone(),
        vec![Arc::new(dictionaries.finish()), Arc::new(values.finish())],
        array.nulls().cloned(),
    )?))
}

fn append_scalar(out: &mut Vec<u8>, array: &ArrayRef, row: usize) -> Result<()> {
    use arrow::datatypes::{
        Date32Type, Float32Type, Float64Type, Int8Type, Int16Type, Int32Type, Int64Type,
        TimestampMicrosecondType,
    };
    // Preserve the physical width, including the full i32/i64 temporal ranges.
    macro_rules! scalar {
        ($tag:expr, $ty:ty) => {{
            out.push($tag << 2);
            out.extend_from_slice(&array.as_primitive::<$ty>().value(row).to_le_bytes());
        }};
    }
    match array.data_type() {
        DataType::Boolean => out.push(if array.as_boolean().value(row) { 4 } else { 8 }),
        DataType::Int8 => scalar!(3, Int8Type),
        DataType::Int16 => scalar!(4, Int16Type),
        DataType::Int32 => scalar!(5, Int32Type),
        DataType::Int64 => scalar!(6, Int64Type),
        DataType::Float64 => scalar!(7, Float64Type),
        DataType::Date32 => scalar!(11, Date32Type),
        DataType::Timestamp(TimeUnit::Microsecond, zone) => scalar!(
            if zone.is_some() { 12 } else { 13 },
            TimestampMicrosecondType
        ),
        DataType::Float32 => scalar!(14, Float32Type),
        DataType::Utf8 => {
            let bytes = array.as_string::<i32>().value(row).as_bytes();
            if bytes.len() <= 63 {
                out.push((bytes.len() as u8) << 2 | 1);
            } else {
                out.push(16 << 2);
                out.extend_from_slice(&(bytes.len() as u32).to_le_bytes());
            }
            out.extend_from_slice(bytes);
        }
        _ => return Err(invalid("unsupported scalar type")),
    }
    Ok(())
}
