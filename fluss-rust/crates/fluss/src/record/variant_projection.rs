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

use super::ArrowReader;
use crate::error::{Error, Result};
use crate::metadata::{
    Column, DataType, DataTypes, DecimalType, TimeType, TimestampLTzType, TimestampType,
};
use crate::proto::PbVariantFieldProjection;
use crate::row::column_vector::{TimestampColumn, TypedColumn};
use crate::row::column_writer::ColumnWriter;
use crate::row::{Datum, GenericRow, variant::VariantRef};
use arrow::array::TimestampMillisecondBuilder;

/// An unambiguous column or top-level VARIANT field for a log scan.
/// Names are literal, so adding a column named `v:x` cannot shadow a
/// selection made with `variant_field("v", "x")`.
#[derive(Debug, Clone)]
pub struct ScanProjection<'a> {
    column: &'a str,
    field: Option<&'a str>,
    target: Option<DataType>,
}

impl<'a> ScanProjection<'a> {
    /// Read the entire named column.
    pub fn column(name: &'a str) -> Self {
        Self {
            column: name,
            field: None,
            target: None,
        }
    }

    /// Read a top-level field, retaining JSON null as a VARIANT value.
    pub fn variant_field(column: &'a str, field: &'a str) -> Self {
        Self {
            field: Some(field),
            ..Self::column(column)
        }
    }

    /// Cast a top-level field. Missing fields and failed casts yield SQL NULL.
    pub fn variant_field_as(column: &'a str, field: &'a str, target: DataType) -> Self {
        Self {
            target: Some(target),
            ..Self::variant_field(column, field)
        }
    }

    fn resolve(mut self, columns: &[Column], by_name: bool) -> Result<(usize, Self)> {
        let name = self.column;
        if let Some(index) = columns.iter().position(|c| c.name() == name) {
            return Ok((index, self));
        }
        let missing = || Error::IllegalArgument {
            message: format!("Column '{name}' not found"),
        };
        if !by_name
            || !name.contains(':')
            || !columns
                .iter()
                .any(|c| matches!(c.data_type(), DataType::Variant(_)))
        {
            return Err(missing());
        }
        // Exact names win. A column name can itself contain a colon.
        let (index, suffix) = columns
            .iter()
            .enumerate()
            .filter_map(|(i, c)| Some((i, name.strip_prefix(c.name())?.strip_prefix(':')?)))
            .min_by_key(|(_, suffix)| suffix.len())
            .ok_or_else(missing)?;
        let key = match suffix.split_once("::") {
            Some((key, ty)) => {
                self.target = Some(cast_type(ty)?);
                key
            }
            None => suffix,
        };
        self.field = Some(key);
        Ok((index, self))
    }
}

fn nullable_target(ty: &DataType) -> Result<DataType> {
    Ok(match ty {
        DataType::Boolean(_) => DataTypes::boolean(),
        DataType::TinyInt(_) => DataTypes::tinyint(),
        DataType::SmallInt(_) => DataTypes::smallint(),
        DataType::Int(_) => DataTypes::int(),
        DataType::BigInt(_) => DataTypes::bigint(),
        DataType::Float(_) => DataTypes::float(),
        DataType::Double(_) => DataTypes::double(),
        DataType::String(_) => DataTypes::string(),
        DataType::Bytes(_) => DataTypes::bytes(),
        DataType::Date(_) => DataTypes::date(),
        DataType::Decimal(d) => DataTypes::decimal(d.precision(), d.scale()),
        DataType::Time(t) => DataTypes::time_with_precision(t.precision()),
        DataType::Timestamp(t) => DataTypes::timestamp_with_precision(t.precision()),
        DataType::TimestampLTz(t) => DataTypes::timestamp_ltz_with_precision(t.precision()),
        _ => {
            return Err(Error::IllegalArgument {
                message: format!("Unsupported VARIANT cast target {ty}"),
            });
        }
    })
}

pub(crate) struct ScanColumns {
    pub indices: Vec<usize>,
    pub variant: Option<VariantProjection>,
}

#[derive(Default)]
struct Source {
    whole: Vec<usize>,
    fields: Vec<FieldPlan>,
    targets: Vec<Target>,
}

struct FieldPlan {
    name: String,
    targets: Vec<usize>,
}

struct Target {
    output: usize,
    ty: DataType,
    arrow: arrow_schema::DataType,
}

enum FieldWriter {
    Arrow(Box<ColumnWriter>),
    // i64 nanoseconds cannot span the full Fluss year range.
    Timestamp(TimestampMillisecondBuilder, Vec<i32>),
}

impl FieldWriter {
    fn new(target: &Target, count: usize) -> Result<Self> {
        use arrow_schema::{DataType::Timestamp, TimeUnit::Nanosecond};
        Ok(match &target.arrow {
            Timestamp(Nanosecond, _) => Self::Timestamp(
                TimestampMillisecondBuilder::with_capacity(count),
                Vec::with_capacity(count),
            ),
            _ => Self::Arrow(Box::new(ColumnWriter::create(
                &target.ty,
                &target.arrow,
                0,
                count,
            )?)),
        })
    }

    fn append(&mut self, row: &GenericRow<'_>) -> Result<()> {
        match self {
            Self::Arrow(writer) => writer.write_field(row),
            Self::Timestamp(ms, ns) => {
                let (millis, nanos) = match &row.values[0] {
                    Datum::TimestampLtz(t) => {
                        (Some(t.get_epoch_millisecond()), t.get_nano_of_millisecond())
                    }
                    Datum::TimestampNtz(t) => {
                        (Some(t.get_millisecond()), t.get_nano_of_millisecond())
                    }
                    Datum::Null => (None, 0),
                    _ => unreachable!("timestamp cast returned another type"),
                };
                ms.append_option(millis);
                ns.push(nanos);
                Ok(())
            }
        }
    }

    fn finish(self, target: &DataType) -> Result<TypedColumn> {
        match self {
            Self::Arrow(mut writer) => TypedColumn::build(writer.finish().as_ref(), target),
            Self::Timestamp(mut ms, ns) => {
                let time = TimestampColumn::Split(ms.finish(), ns.into());
                Ok(if matches!(target, DataType::TimestampLTz(_)) {
                    TypedColumn::TimestampLtz(time)
                } else {
                    TypedColumn::Timestamp(time)
                })
            }
        }
    }
}

// Source positions refer to the deduplicated batch; hints use table column indices.
pub(crate) struct VariantProjection {
    sources: Vec<Source>,
    pub output: Vec<Column>,
    repeats: Vec<(usize, usize)>,
    pub hints: Vec<PbVariantFieldProjection>,
}

impl VariantProjection {
    pub fn parse(columns: &[Column], names: &[&str]) -> Result<ScanColumns> {
        Self::plan(
            columns,
            names.iter().map(|name| ScanProjection::column(name)),
            true,
        )
    }

    pub fn plan<'a>(
        columns: &[Column],
        fields: impl Iterator<Item = ScanProjection<'a>>,
        by_name: bool,
    ) -> Result<ScanColumns> {
        let resolved = fields
            .map(|f| f.resolve(columns, by_name))
            .collect::<Result<Vec<_>>>()?;
        if resolved.iter().all(|(_, f)| f.field.is_none()) {
            return Ok(ScanColumns {
                indices: resolved.into_iter().map(|(idx, _)| idx).collect(),
                variant: None,
            });
        }
        let mut indices = Vec::new();
        let mut sources = Vec::new();
        let mut output = Vec::with_capacity(resolved.len());
        let mut repeats = Vec::new();
        for (index, selection) in resolved {
            let parent = &columns[index];
            let column = parent.name();
            let pos = indices.iter().position(|&v| v == index).unwrap_or_else(|| {
                indices.push(index);
                sources.push(Source::default());
                indices.len() - 1
            });
            let source = &mut sources[pos];
            let Some(key) = selection.field else {
                source.whole.push(output.len());
                output.push(parent.clone());
                continue;
            };
            if !matches!(parent.data_type(), DataType::Variant(_))
                || key.is_empty()
                || key.contains(['.', '[', ']'])
                || key.contains("::")
            {
                return Err(Error::IllegalArgument {
                    message: format!("Expected a top-level VARIANT field in '{column}:{key}'"),
                });
            }
            let target = selection.target.as_ref().map(nullable_target).transpose()?;
            let label = match (by_name, &target) {
                (true, _) => selection.column.to_owned(),
                (_, Some(ty)) => format!("{column}:{key}::{ty}"),
                _ => format!("{column}:{key}"),
            };
            let ty = target.unwrap_or_else(DataTypes::variant);
            let field = if let Some(f) = source.fields.iter_mut().find(|f| f.name == key) {
                f
            } else {
                source.fields.push(FieldPlan {
                    name: key.to_owned(),
                    targets: Vec::new(),
                });
                source.fields.last_mut().unwrap()
            };
            // Repeated outputs share the same writer even when their labels differ.
            let targets = &mut source.targets;
            if let Some(&slot) = field.targets.iter().find(|&&i| targets[i].ty == ty) {
                repeats.push((output.len(), targets[slot].output));
            } else {
                field.targets.push(targets.len());
                targets.push(Target {
                    output: output.len(),
                    arrow: super::to_arrow_type(&ty)?,
                    ty: ty.clone(),
                });
            }
            output.push(Column::new(label, ty));
        }
        let hints = indices
            .iter()
            .zip(&sources)
            .filter(|(_, s)| s.whole.is_empty())
            .map(|(&index, s)| PbVariantFieldProjection {
                column_index: Some(index as i32),
                field_names: s.fields.iter().map(|f| f.name.clone()).collect(),
            })
            .collect();
        Ok(ScanColumns {
            indices,
            variant: Some(Self {
                sources,
                output,
                repeats,
                hints,
            }),
        })
    }

    pub fn project(&self, batch: &ArrowReader) -> Result<ArrowReader> {
        let count = batch.row_count();
        let mut columns = vec![None; self.output.len()];
        for (source, column) in self.sources.iter().zip(batch.columns()) {
            for &i in &source.whole {
                columns[i] = Some(column.clone());
            }
            if !source.fields.is_empty() && !source.direct(column, &mut columns)? {
                source.extract(column, count, &mut columns)?;
            }
        }
        for &(out, first) in &self.repeats {
            columns[out] = columns[first].clone();
        }
        Ok(ArrowReader::projected(
            columns.into_iter().map(Option::unwrap).collect(),
            count,
        ))
    }
}

impl Source {
    fn direct(&self, column: &TypedColumn, derived: &mut [Option<TypedColumn>]) -> Result<bool> {
        let TypedColumn::Variant {
            array,
            metadata,
            value,
            shredded: Some(shredded),
        } = column
        else {
            return Ok(false);
        };
        // If one cast needs reconstruction, extract all fields in the same pass.
        if self.fields.len() != self.targets.len() {
            return Ok(false);
        }
        let mut arrays = Vec::with_capacity(self.fields.len());
        for (field, target) in self.fields.iter().zip(&self.targets) {
            // Native timestamps still require range and precision checks.
            let Some(scalar) = shredded.scalar(&field.name) else {
                return Ok(false);
            };
            if scalar.data_type() != &target.arrow
                || matches!(target.arrow, arrow_schema::DataType::Timestamp(..))
            {
                return Ok(false);
            }
            arrays.push(scalar);
        }
        if !shredded.can_project_directly(array, metadata, value)? {
            return Ok(false);
        }
        for (scalar, target) in arrays.into_iter().zip(&self.targets) {
            derived[target.output] = Some(TypedColumn::build(scalar.as_ref(), &target.ty)?);
        }
        Ok(true)
    }

    fn extract(
        &self,
        column: &TypedColumn,
        count: usize,
        derived: &mut [Option<TypedColumn>],
    ) -> Result<()> {
        let mut writers = self
            .targets
            .iter()
            .map(|t| FieldWriter::new(t, count))
            .collect::<Result<Vec<_>>>()?;
        let mut row = GenericRow::new(1);
        for j in 0..count {
            let view = if column.is_null_at(j) {
                None
            } else {
                let (md, value) = column.variant_buffers(j)?;
                Some(VariantRef::new(md, value)?)
            };
            for field in &self.fields {
                let child = match &view {
                    Some(v) => v.field(&field.name)?,
                    None => None,
                };
                for &slot in &field.targets {
                    let datum = child
                        .as_ref()
                        .map_or(Datum::Null, |v| v.project(&self.targets[slot].ty));
                    row.set_field(0, datum);
                    writers[slot].append(&row)?;
                }
            }
        }
        for (target, writer) in self.targets.iter().zip(writers) {
            derived[target.output] = Some(writer.finish(&target.ty)?);
        }
        Ok(())
    }
}

fn cast_type(text: &str) -> Result<DataType> {
    let invalid = || Error::IllegalArgument {
        message: format!("Invalid VARIANT cast type '{text}'"),
    };
    let text = text
        .split_whitespace()
        .collect::<Vec<_>>()
        .join(" ")
        .to_ascii_uppercase();
    let text = text
        .strip_suffix(" NOT NULL")
        .or_else(|| text.strip_suffix(" NULL"))
        .unwrap_or(&text);
    const LOCAL: &str = " WITH LOCAL TIME ZONE";
    const WITHOUT: &str = " WITHOUT TIME ZONE";
    let (text, zone) = if let Some(prefix) = text.strip_suffix(LOCAL) {
        (prefix, Some(LOCAL))
    } else if let Some(prefix) = text.strip_suffix(WITHOUT) {
        (prefix, Some(WITHOUT))
    } else {
        (text, None)
    };
    let (name, args) = match text.split_once('(') {
        None => (text, Vec::new()),
        Some((name, args)) => (
            name.trim_end(),
            args.strip_suffix(')')
                .ok_or_else(invalid)?
                .split(',')
                .map(|s| s.trim().parse::<u32>().map_err(|_| invalid()))
                .collect::<Result<Vec<_>>>()?,
        ),
    };
    let name = match (name, zone) {
        ("TIMESTAMP", Some(LOCAL)) => "TIMESTAMP_LTZ",
        ("TIME" | "TIMESTAMP", Some(WITHOUT)) | (_, None) => name,
        _ => return Err(invalid()),
    };
    Ok(match (name, args.as_slice()) {
        ("BOOLEAN", []) => DataTypes::boolean(),
        ("TINYINT", []) => DataTypes::tinyint(),
        ("SMALLINT", []) => DataTypes::smallint(),
        ("INT" | "INTEGER", []) => DataTypes::int(),
        ("BIGINT", []) => DataTypes::bigint(),
        ("FLOAT", []) => DataTypes::float(),
        ("DOUBLE" | "DOUBLE PRECISION", []) => DataTypes::double(),
        ("STRING", []) => DataTypes::string(),
        ("BYTES", []) => DataTypes::bytes(),
        ("DATE", []) => DataTypes::date(),
        ("DECIMAL" | "NUMERIC" | "DEC", [] | [_] | [_, _]) => DataType::Decimal(DecimalType::new(
            args.first().copied().unwrap_or(10),
            args.get(1).copied().unwrap_or(0),
        )?),
        ("TIME", [] | [_]) => DataType::Time(TimeType::new(args.first().copied().unwrap_or(0))?),
        ("TIMESTAMP", [] | [_]) => {
            DataType::Timestamp(TimestampType::new(args.first().copied().unwrap_or(6))?)
        }
        ("TIMESTAMP_LTZ", [] | [_]) => {
            DataType::TimestampLTz(TimestampLTzType::new(args.first().copied().unwrap_or(6))?)
        }
        _ => return Err(invalid()),
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::metadata::RowType;
    use arrow::array::RecordBatch;
    use std::sync::Arc;

    fn columns(row: &RowType) -> Vec<Column> {
        row.fields()
            .iter()
            .map(|f| Column::new(f.name(), f.data_type().clone()))
            .collect()
    }

    #[test]
    fn explicit_projection_distinguishes_literal_and_child_after_evolution() -> Result<()> {
        use crate::row::{DataGetters, Variant};
        let schema = RowType::new(vec![
            DataTypes::field("v", DataTypes::variant()),
            DataTypes::field("v:x", DataTypes::int()),
        ]);
        let md = [17, 1, 0, 1, b'x'];
        let bytes = [2, 1, 0, 0, 6, 32, 10, 1, 0, 0, 0];
        let value = Variant::new(&md, &bytes)?;
        let mut builder = super::super::RowAppendRecordBatchBuilder::new(&schema)?;
        builder.append(&GenericRow::from_data(vec![
            Datum::Variant(value),
            Datum::Int32(99),
        ]))?;
        let batch = builder.build_arrow_record_batch()?;
        let field = ScanProjection::variant_field("v", "x");
        let plan = VariantProjection::plan(
            &columns(&schema),
            [
                field.clone(),
                ScanProjection::column("v:x"),
                ScanProjection::variant_field_as("v", "x", DataTypes::string().as_non_nullable()),
                field,
            ]
            .into_iter(),
            false,
        )?;
        let projection = plan.variant.unwrap();
        assert!(projection.output[2].data_type().is_nullable());
        let reader = projection.project(&ArrowReader::new(batch, Arc::new(schema))?)?;
        let row = reader.read(0);
        assert_eq!(row.get_variant(0)?.value.as_ref(), &bytes[5..]);
        assert_eq!(row.get_int(1)?, 99);
        assert_eq!(row.get_string(2)?, "0.0000000001");
        assert_eq!(
            row.get_variant(3)?.value.as_ptr(),
            row.get_variant(0)?.value.as_ptr()
        );
        assert_eq!(
            cast_type("TIME(3) WITHOUT TIME ZONE")?,
            DataTypes::time_with_precision(3)
        );
        assert!(cast_type("INT WITHOUT TIME ZONE").is_err());
        assert_eq!(
            cast_type("timestamp(6) with local time zone")?,
            DataTypes::timestamp_ltz_with_precision(6)
        );
        Ok(())
    }

    #[test]
    fn native_timestamp_outside_the_target_range_only_nulls_that_field() -> Result<()> {
        use crate::row::DataGetters;
        use arrow::array::{BinaryArray, StructArray};
        let row = RowType::new(vec![DataTypes::field("v", DataTypes::variant())]);
        let schema = crate::record::to_arrow_schema(&row)?;
        let arrow_schema::DataType::Struct(fields) = schema.field(0).data_type() else {
            unreachable!()
        };
        // Valid Parquet DATE / TIMESTAMP[_NTZ] encodings can exceed chrono's range.
        let object = |tag, bytes: &[u8]| {
            let mut v = vec![2, 1, 0, 0, 1 + bytes.len() as u8, tag];
            v.extend_from_slice(bytes);
            v
        };
        let values = [
            object(48, &i64::MAX.to_le_bytes()),
            object(52, &i64::MIN.to_le_bytes()),
            object(44, &i32::MAX.to_le_bytes()),
            object(48, &(-1i64).to_le_bytes()),
        ];
        let column = StructArray::new(
            fields.clone(),
            vec![
                Arc::new(BinaryArray::from_iter_values([&[17, 1, 0, 1, b'x'][..]; 4])),
                Arc::new(BinaryArray::from_iter_values(&values)),
            ],
            None,
        );
        let batch = RecordBatch::try_new(schema, vec![Arc::new(column)])?;
        let plan = VariantProjection::parse(
            &columns(&row),
            &[
                "v:x::TIMESTAMP(6)",
                "v:x::TIMESTAMP_LTZ(9)",
                "v:x",
                "v:x::STRING",
            ],
        )?;
        let reader = plan
            .variant
            .unwrap()
            .project(&ArrowReader::new(Arc::new(batch), Arc::new(row))?)?;
        for (i, v) in values.iter().enumerate() {
            let row = reader.read(i);
            assert_eq!(row.get_variant(2)?.value.as_ref(), &v[5..]);
            assert_eq!(row.is_null_at(0)?, i < 3);
            assert_eq!(row.is_null_at(1)?, i < 3);
        }
        // Java VariantCasts formats native timestamps beyond the SQL timestamp range.
        assert_eq!(
            reader.read(0).get_string(3)?,
            "+294247-01-10 04:00:54.775807Z"
        );
        assert_eq!(
            reader.read(1).get_string(3)?,
            "-290308-12-21 19:59:05.224192"
        );
        assert!(reader.read(2).is_null_at(3)?);
        assert_eq!(reader.read(3).get_string(3)?, "1969-12-31 23:59:59.999999Z");
        assert_eq!(
            reader
                .read(3)
                .get_timestamp_ltz(1, 9)?
                .get_nano_of_millisecond(),
            999000
        );
        Ok(())
    }

    #[test]
    fn timestamp_projection_preserves_the_full_fluss_range() -> Result<()> {
        use crate::row::{DataGetters, Variant};
        let schema = RowType::new(vec![DataTypes::field("v", DataTypes::variant())]);
        let mut builder = super::super::RowAppendRecordBatchBuilder::new(&schema)?;
        for ts in [
            "9999-12-31 00:00:00.123456789",
            "+10000-01-01 00:00:00",
            "invalid",
            "1969-12-31 23:59:59.999999999",
        ] {
            let mut builder_value = parquet_variant::VariantBuilder::new();
            let mut object = builder_value.new_object();
            object.insert("x", ts);
            object.finish();
            let (md, bytes) = builder_value.finish();
            let value = Variant::new(&md, &bytes)?;
            builder.append(&GenericRow::from_data(vec![value]))?;
        }
        let plan = VariantProjection::parse(
            &columns(&schema),
            &["v:x::TIMESTAMP(9)", "v:x::TIMESTAMP_LTZ(9)"],
        )?;
        let batch = builder.build_arrow_record_batch()?;
        let reader = plan
            .variant
            .unwrap()
            .project(&ArrowReader::new(batch, Arc::new(schema))?)?;
        let first = reader.read(0).get_timestamp_ntz(0, 9)?;
        assert_eq!(
            (first.get_millisecond(), first.get_nano_of_millisecond()),
            (253402214400123, 456789)
        );
        assert!(reader.read(1).is_null_at(0)?);
        assert_eq!(
            reader
                .read(1)
                .get_timestamp_ltz(1, 9)?
                .get_epoch_millisecond(),
            253402300800000
        );
        assert!(reader.read(2).is_null_at(1)?);
        let last = reader.read(3).get_timestamp_ltz(1, 9)?;
        assert_eq!(
            (last.get_epoch_millisecond(), last.get_nano_of_millisecond()),
            (-1, 999999)
        );
        Ok(())
    }

    #[test]
    fn hints_use_table_indices_and_keep_whole_parents() -> Result<()> {
        let schema = RowType::new(vec![
            DataTypes::field("v", DataTypes::variant()),
            DataTypes::field("v:id", DataTypes::int()),
            DataTypes::field("v:obj", DataTypes::variant()),
        ]);
        let plan = VariantProjection::parse(
            &columns(&schema),
            &["v:obj:x", "v:id", "v:a", "v:obj:x::INT", "v"],
        )?;
        assert_eq!(plan.indices, [2, 1, 0]);
        let projection = plan.variant.unwrap();
        assert_eq!(
            projection.hints,
            [PbVariantFieldProjection {
                column_index: Some(2),
                field_names: vec!["x".into()],
            }]
        );
        for invalid in [
            "v:id:k",
            "v:",
            "v:a.b",
            "v:a[0]",
            "v:x::DECIMAL(2,3)",
            "v:x::INT NULL NOT NULL",
            "v:x::ROW",
        ] {
            assert!(
                VariantProjection::parse(&columns(&schema), &[invalid]).is_err(),
                "{invalid}"
            );
        }
        Ok(())
    }
}
