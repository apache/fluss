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

//! Rejects nulls below a column, where the binary array layout would otherwise
//! hand out the zeroed slot of a null element as if it were a real value.

use crate::error::Error::IllegalArgument;
use crate::error::Result;
use crate::metadata::{DataType, MapType, RowType};
use crate::row::{ArrayView, DataGetters, FlussArray, FlussMap, InternalArray, MapView, RowView};

/// Whether a value of `data_type` contains a NOT NULL element, map value or row field.
/// Map keys are left out because `FlussMap` never holds a null key.
pub(crate) fn has_nested_not_null(data_type: &DataType) -> bool {
    let rejects_null = |t: &DataType| !t.is_nullable() || has_nested_not_null(t);
    match data_type {
        DataType::Array(t) => rejects_null(t.get_element_type()),
        DataType::Map(t) => has_nested_not_null(t.key_type()) || rejects_null(t.value_type()),
        DataType::Row(t) => t.fields().iter().any(|f| rejects_null(f.data_type())),
        _ => false,
    }
}

/// Checks the non-null value at `pos` of `row`, at every nesting level.
pub(crate) fn check_nested_not_null(
    row: &dyn DataGetters,
    pos: usize,
    data_type: &DataType,
) -> Result<()> {
    if !has_nested_not_null(data_type) {
        return Ok(());
    }
    match data_type {
        DataType::Array(t) => check_array(&row.get_array(pos)?, t.get_element_type(), ELEMENT),
        DataType::Map(t) => check_map(&row.get_map(pos)?, t),
        DataType::Row(t) => check_row_view(&row.get_row(pos)?, t),
        _ => Ok(()),
    }
}

pub(crate) fn check_array_not_null(array: &FlussArray, element_type: &DataType) -> Result<()> {
    check_array(&ArrayView::Binary(array.clone()), element_type, ELEMENT)
}

pub(crate) fn check_map_not_null(map: &FlussMap, map_type: &MapType) -> Result<()> {
    check_map(&MapView::Binary(map.clone()), map_type)
}

const ELEMENT: &str = "array element";

fn check_array(array: &ArrayView<'_>, element_type: &DataType, what: &str) -> Result<()> {
    let nested = has_nested_not_null(element_type);
    if element_type.is_nullable() && !nested {
        return Ok(());
    }
    for i in 0..array.size() {
        if array.is_null_at(i)? {
            if !element_type.is_nullable() {
                return Err(IllegalArgument {
                    message: format!("{what} {i} is non-nullable but received null"),
                });
            }
            continue;
        }
        if !nested {
            continue;
        }
        // Binary arrays need the element type to read a nested MAP or ROW.
        match (array, element_type) {
            (ArrayView::Binary(a), DataType::Map(t)) => check_map(
                &MapView::Binary(a.get_map(i, t.key_type(), t.value_type())?),
                t,
            )?,
            (ArrayView::Binary(a), DataType::Row(t)) => check_row(&a.get_row(i, t)?, t)?,
            _ => check_nested_not_null(array, i, element_type)?,
        }
    }
    Ok(())
}

fn check_map(map: &MapView<'_>, map_type: &MapType) -> Result<()> {
    let (keys, values) = map.arrays();
    check_array(&keys, map_type.key_type(), "map key")?;
    check_array(&values, map_type.value_type(), "map value")
}

fn check_row_view(row: &RowView<'_>, row_type: &RowType) -> Result<()> {
    match row {
        RowView::Generic(r) => check_row(*r, row_type),
        RowView::Columnar(r) => check_row(r, row_type),
    }
}

fn check_row(row: &dyn DataGetters, row_type: &RowType) -> Result<()> {
    for (i, field) in row_type.fields().iter().enumerate() {
        let field_type = field.data_type();
        if !row.is_null_at(i)? {
            check_nested_not_null(row, i, field_type)?;
        } else if !field_type.is_nullable() {
            return Err(IllegalArgument {
                message: format!("nested row field {i} is non-nullable but received null"),
            });
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::metadata::{DataField, DataTypes};
    use crate::record::RowAppendRecordBatchBuilder;
    use crate::row::binary::{BinaryRowFormat, ValueWriter};
    use crate::row::compacted::CompactedRowWriter;
    use crate::row::{ColumnarRow, Datum, FlussArrayWriter, FlussMapWriter, GenericRow};
    use std::sync::Arc;

    /// Runs the log check and the compacted row writer used for primary key tables.
    /// Both must agree.
    fn check(data_type: &DataType, value: Datum<'static>) -> Result<()> {
        let kv = ValueWriter::create_value_writer(data_type, Some(&BinaryRowFormat::Compacted))?
            .write_value(&mut CompactedRowWriter::new(1), 0, &value);
        let log = check_nested_not_null(&GenericRow::from_data(vec![value]), 0, data_type);
        assert_eq!(
            log.as_ref().map_err(|e| e.to_string()),
            kv.as_ref().map_err(|e| e.to_string())
        );
        log
    }

    fn assert_rejected(data_type: &DataType, value: Datum<'static>, message: &str) {
        let err = check(data_type, value).expect_err(&format!("{data_type} must reject the null"));
        assert!(err.to_string().contains(message), "{data_type}: {err}");
    }

    /// `[null]`, built with a nullable element type like an array whose writer
    /// was not told about the NOT NULL column type.
    fn null_array(element_type: &DataType) -> FlussArray {
        let mut writer = FlussArrayWriter::new(1, element_type);
        writer.set_null_at(0);
        writer.complete().unwrap()
    }

    fn array_of(element_type: &DataType, write: impl FnOnce(&mut FlussArrayWriter)) -> FlussArray {
        let mut writer = FlussArrayWriter::new(1, element_type);
        write(&mut writer);
        writer.complete().unwrap()
    }

    fn map_of(value_type: &DataType, value: Datum) -> FlussMap {
        let mut writer = FlussMapWriter::new(1, &DataTypes::string(), value_type);
        writer.write_entry("k".into(), value).unwrap();
        writer.complete().unwrap()
    }

    fn row_type(field_type: DataType) -> DataType {
        DataTypes::row(vec![DataField::new("f", field_type, None)])
    }

    #[test]
    fn null_element_and_map_value_of_every_type() {
        for ty in [
            DataTypes::boolean(),
            DataTypes::tinyint(),
            DataTypes::smallint(),
            DataTypes::int(),
            DataTypes::bigint(),
            DataTypes::float(),
            DataTypes::double(),
            DataTypes::char(3),
            DataTypes::string(),
            DataTypes::binary(3),
            DataTypes::bytes(),
            DataTypes::variant(),
            DataTypes::decimal(10, 2),
            DataTypes::decimal(22, 5),
            DataTypes::date(),
            DataTypes::time(),
            DataTypes::timestamp_with_precision(3),
            DataTypes::timestamp_with_precision(9),
            DataTypes::timestamp_ltz_with_precision(3),
            DataTypes::timestamp_ltz_with_precision(9),
            DataTypes::array(DataTypes::int()),
            DataTypes::map(DataTypes::string(), DataTypes::int()),
            row_type(DataTypes::int()),
        ] {
            let array = null_array(&ty);
            let map = map_of(&ty, Datum::Null);
            let key = DataTypes::string();

            check(&DataTypes::array(ty.clone()), array.clone().into()).unwrap();
            check(
                &DataTypes::map(key.clone(), ty.clone()),
                Datum::Map(map.clone()),
            )
            .unwrap();

            let not_null = ty.as_non_nullable();
            assert_rejected(
                &DataTypes::array(not_null.clone()),
                array.into(),
                "array element 0 is non-nullable but received null",
            );
            assert_rejected(
                &DataTypes::map(key, not_null),
                Datum::Map(map),
                "map value 0 is non-nullable but received null",
            );
        }
    }

    #[test]
    fn null_element_below_other_nested_types() {
        const MESSAGE: &str = "array element 0 is non-nullable but received null";
        let inner = DataTypes::array(DataTypes::int());
        let strict = DataTypes::array(DataTypes::int().as_non_nullable());
        let bad = || null_array(&DataTypes::int());

        for (ty, reject) in [(&inner, false), (&strict, true)] {
            let row = || GenericRow::from_data(vec![Datum::Array(bad())]);
            let map = map_of(&inner, bad().into());
            let cases: Vec<(DataType, Datum<'static>)> = vec![
                (
                    DataTypes::array(ty.clone()),
                    array_of(&inner, |w| w.write_array(0, &bad())).into(),
                ),
                (
                    DataTypes::map(DataTypes::string(), ty.clone()),
                    Datum::Map(map.clone()),
                ),
                (row_type(ty.clone()), Datum::Row(Box::new(row()))),
                (
                    DataTypes::array(DataTypes::map(DataTypes::string(), ty.clone())),
                    array_of(&DataTypes::map(DataTypes::string(), inner.clone()), |w| {
                        w.write_map(0, &map)
                    })
                    .into(),
                ),
                (
                    DataTypes::array(row_type(ty.clone())),
                    array_of(&row_type(inner.clone()), |w| {
                        w.write_row(0, &row()).unwrap()
                    })
                    .into(),
                ),
                (
                    DataTypes::map(DataTypes::string(), row_type(ty.clone())),
                    Datum::Map(map_of(
                        &row_type(inner.clone()),
                        Datum::Row(Box::new(row())),
                    )),
                ),
            ];
            for (data_type, value) in cases {
                if reject {
                    assert_rejected(&data_type, value, MESSAGE);
                } else {
                    check(&data_type, value).unwrap();
                }
            }
        }
    }

    #[test]
    fn empty_and_null_free_values_are_accepted() {
        let int = DataTypes::int().as_non_nullable();
        let empty = FlussArrayWriter::new(0, &int).complete().unwrap();
        let full = array_of(&int, |w| w.write_int(0, 7));
        // A null inner array has no elements, so its NOT NULL element type does not matter.
        let nullable_inner = DataTypes::array(int.clone());
        let null_inner = null_array(&nullable_inner);

        check(&nullable_inner, empty.into()).unwrap();
        check(&nullable_inner, full.into()).unwrap();
        check(&DataTypes::array(nullable_inner.clone()), null_inner.into()).unwrap();
        check(
            &DataTypes::map(DataTypes::string(), int.clone()),
            Datum::Map(map_of(&int, 7.into())),
        )
        .unwrap();
    }

    /// A scanned row holds Arrow slices instead of binary arrays.
    #[test]
    fn null_in_scanned_row() {
        let types = |leaf: DataType| {
            [
                DataTypes::array(leaf.clone()),
                DataTypes::map(DataTypes::string(), leaf.clone()),
                DataTypes::array(DataTypes::map(DataTypes::string(), leaf.clone())),
                DataTypes::array(row_type(leaf)),
            ]
        };
        let nullable = types(DataTypes::int());
        let map = map_of(&DataTypes::int(), Datum::Null);
        let row = GenericRow::from_data(vec![
            Datum::Array(null_array(&DataTypes::int())),
            Datum::Map(map.clone()),
            Datum::Array(array_of(&nullable[1], |w| w.write_map(0, &map))),
            Datum::Array(array_of(&row_type(DataTypes::int()), |w| {
                w.write_row(0, &GenericRow::from_data(vec![Datum::Null]))
                    .unwrap()
            })),
        ]);
        let fields = nullable
            .iter()
            .enumerate()
            .map(|(i, t)| DataField::new(format!("c{i}"), t.clone(), None))
            .collect();
        let schema = RowType::new(fields);
        let mut builder = RowAppendRecordBatchBuilder::new(&schema).unwrap();
        builder.append(&row).unwrap();
        let batch = builder.build_arrow_record_batch().unwrap();
        let scanned = ColumnarRow::new(batch, Arc::new(schema), 0, None).unwrap();

        let strict = types(DataTypes::int().as_non_nullable());
        for (pos, what) in [
            "array element",
            "map value",
            "map value",
            "nested row field",
        ]
        .into_iter()
        .enumerate()
        {
            check_nested_not_null(&scanned, pos, &nullable[pos]).unwrap();
            let err = check_nested_not_null(&scanned, pos, &strict[pos]).unwrap_err();
            assert!(
                err.to_string()
                    .contains(&format!("{what} 0 is non-nullable but received null")),
                "{err}"
            );
        }
    }
}
