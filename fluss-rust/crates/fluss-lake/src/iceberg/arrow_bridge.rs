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
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! Moves record batches from iceberg-rust's Arrow version to the workspace's.
//!
//! The two versions have distinct Rust types for the same memory layout. The Arrow
//! C Data Interface is the ABI both implement, so a batch crosses without copying
//! its buffers and the imported arrays keep the exported allocations alive.

use arrow::array::{ArrayRef, make_array};
use arrow::datatypes::Schema;
use arrow::error::ArrowError;
use arrow::ffi::{FFI_ArrowArray, FFI_ArrowSchema, from_ffi_and_data_type};
use arrow::record_batch::{RecordBatch, RecordBatchOptions};
use arrow_array_58::Array;
use arrow_array_58::ffi::FFI_ArrowArray as ExportedArray;
use arrow_schema_58::ffi::FFI_ArrowSchema as ExportedSchema;
use std::sync::Arc;

/// Imports a batch, sharing its buffers.
pub(super) fn import_batch(batch: &arrow_array_58::RecordBatch) -> Result<RecordBatch, ArrowError> {
    let schema = import_schema(batch.schema_ref())?;
    let columns = batch
        .columns()
        .iter()
        .zip(schema.fields())
        .map(|(column, field)| {
            let array = import_array(ExportedArray::new(&column.to_data()));
            // SAFETY: arrow-rs exported `array` from valid data of the type that
            // `import_schema` translated into this field.
            let data = unsafe { from_ffi_and_data_type(array, field.data_type().clone()) }?;
            Ok(make_array(data))
        })
        .collect::<Result<Vec<ArrayRef>, ArrowError>>()?;
    RecordBatch::try_new_with_options(
        Arc::new(schema),
        columns,
        &RecordBatchOptions::new().with_row_count(Some(batch.num_rows())),
    )
}

fn import_schema(schema: &arrow_schema_58::Schema) -> Result<Schema, ArrowError> {
    let mut exported = ExportedSchema::try_from(schema).map_err(export_error)?;
    // SAFETY: both types are `repr(C)` definitions of the C Data Interface's
    // `ArrowSchema`. `from_raw` moves the struct out and leaves a released one
    // behind, so only the imported side runs the release callback.
    let imported = unsafe { FFI_ArrowSchema::from_raw((&raw mut exported).cast()) };
    Schema::try_from(&imported)
}

fn import_array(mut exported: ExportedArray) -> FFI_ArrowArray {
    // SAFETY: as in `import_schema`, for the interface's `ArrowArray`.
    unsafe { FFI_ArrowArray::from_raw((&raw mut exported).cast()) }
}

fn export_error(error: arrow_schema_58::ArrowError) -> ArrowError {
    ArrowError::CDataInterface(error.to_string())
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::array::AsArray;

    mod v58 {
        pub(super) use arrow_array_58::builder::*;
        pub(super) use arrow_array_58::*;
        pub(super) use arrow_schema_58::*;
    }

    mod v59 {
        pub(super) use arrow::array::*;
        pub(super) use arrow::datatypes::*;
    }

    /// Builds the same nested, nullable batch with either Arrow version.
    macro_rules! nested_batch {
        ($arrow:ident) => {{
            use $arrow::Array as _;
            let int = |name: &str| $arrow::Field::new(name, $arrow::DataType::Int32, true);
            let ids: $arrow::ArrayRef = Arc::new($arrow::Int32Array::from(vec![
                Some(1),
                None,
                Some(3),
                Some(4),
            ]));
            let names: $arrow::ArrayRef = Arc::new($arrow::StringArray::from(vec![
                Some("a"),
                Some(""),
                None,
                Some("long enough to need a real buffer"),
            ]));
            let flags: $arrow::ArrayRef = Arc::new($arrow::BooleanArray::from(vec![
                Some(true),
                None,
                Some(false),
                Some(true),
            ]));
            let bytes: $arrow::ArrayRef = Arc::new($arrow::LargeBinaryArray::from(vec![
                Some(b"x".as_slice()),
                None,
                Some(b"".as_slice()),
                Some(b"yz".as_slice()),
            ]));
            let instants: $arrow::ArrayRef = Arc::new(
                $arrow::TimestampMicrosecondArray::from(vec![Some(-1), None, Some(0), Some(7)])
                    .with_timezone("+00:00"),
            );
            let decimals: $arrow::ArrayRef = Arc::new(
                $arrow::Decimal128Array::from(vec![Some(-105), None, Some(0), Some(999)])
                    .with_precision_and_scale(5, 2)
                    .unwrap(),
            );
            // Null list elements, a null list and an empty one, over nullable structs.
            let mut lists =
                $arrow::ListBuilder::new($arrow::StructBuilder::from_fields(vec![int("x")], 4));
            for row in [
                Some(vec![Some(10), None]),
                None,
                Some(vec![]),
                Some(vec![Some(11)]),
            ] {
                for value in row.iter().flatten() {
                    let element = lists.values();
                    element
                        .field_builder::<$arrow::Int32Builder>(0)
                        .unwrap()
                        .append_option(*value);
                    element.append(value.is_some());
                }
                lists.append(row.is_some());
            }
            let lists: $arrow::ArrayRef = Arc::new(lists.finish());
            let mut maps = $arrow::MapBuilder::new(
                None,
                $arrow::StringBuilder::new(),
                $arrow::Int32Builder::new(),
            );
            for row in [
                Some(vec![("k", Some(1)), ("n", None)]),
                Some(vec![]),
                None,
                Some(vec![]),
            ] {
                for (key, value) in row.iter().flatten() {
                    maps.keys().append_value(key);
                    maps.values().append_option(*value);
                }
                maps.append(row.is_some()).unwrap();
            }
            let maps: $arrow::ArrayRef = Arc::new(maps.finish());
            let columns = [ids, names, flags, bytes, instants, decimals, lists, maps];
            let fields: Vec<_> = columns
                .iter()
                .enumerate()
                .map(|(i, column)| {
                    $arrow::Field::new(format!("c{i}"), column.data_type().clone(), true)
                })
                .chain([$arrow::Field::new(
                    "required",
                    $arrow::DataType::Int32,
                    false,
                )])
                .collect();
            let required: $arrow::ArrayRef = Arc::new($arrow::Int32Array::from(vec![0, 1, 2, 3]));
            $arrow::RecordBatch::try_new(
                Arc::new($arrow::Schema::new(fields)),
                columns.into_iter().chain([required]).collect(),
            )
            .unwrap()
        }};
    }

    #[test]
    fn nested_and_nullable_batches_keep_their_schema_and_values() {
        let exported = nested_batch!(v58);
        let expected = nested_batch!(v59);
        assert_eq!(import_batch(&exported).unwrap(), expected);
        for (offset, length) in [(0, 0), (1, 2), (3, 1), (4, 0)] {
            assert_eq!(
                import_batch(&exported.slice(offset, length)).unwrap(),
                expected.slice(offset, length)
            );
        }
    }

    #[test]
    fn imported_arrays_share_and_own_the_exported_buffers() {
        let values: Vec<i32> = (0..1000).collect();
        let array = Arc::new(arrow_array_58::Int32Array::from(values.clone()));
        let address = array.values().as_ptr();
        let owner = Arc::downgrade(&array);
        let exported = arrow_array_58::RecordBatch::try_from_iter([("v", array as _)]).unwrap();
        let imported = import_batch(&exported).unwrap();
        drop(exported);
        assert!(owner.upgrade().is_none());

        let column = imported
            .column(0)
            .as_primitive::<arrow::datatypes::Int32Type>()
            .clone();
        assert_eq!(column.values().as_ptr(), address);
        drop(imported);
        assert_eq!(column.values(), values.as_slice());
    }

    #[test]
    fn batches_without_columns_keep_their_row_count() {
        let exported = arrow_array_58::RecordBatch::try_new_with_options(
            Arc::new(arrow_schema_58::Schema::empty()),
            vec![],
            &arrow_array_58::RecordBatchOptions::new().with_row_count(Some(3)),
        )
        .unwrap();
        let imported = import_batch(&exported).unwrap();
        assert_eq!((imported.num_columns(), imported.num_rows()), (0, 3));
    }
}
