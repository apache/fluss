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

mod compacted_key_encoder;
mod compacted_row_encoder;
mod iceberg_key_encoder;
mod paimon_key_encoder;

use crate::error::{Error, Result};
use crate::metadata::{DataLakeFormat, KvFormat, RowType};
use crate::row::encode::compacted_key_encoder::CompactedKeyEncoder;
use crate::row::encode::compacted_row_encoder::CompactedRowEncoder;
use crate::row::encode::iceberg_key_encoder::IcebergKeyEncoder;
use crate::row::encode::paimon_key_encoder::PaimonKeyEncoder;
use crate::row::{Datum, InternalRow};
use bytes::Bytes;

/// An interface for encoding key of row into bytes.
#[allow(dead_code)]
pub trait KeyEncoder: Send + Sync {
    fn encode_key(&mut self, row: &dyn InternalRow) -> Result<Bytes>;
}

pub struct KeyEncoderFactory;

impl KeyEncoderFactory {
    /// Create a key encoder for the primary key, mirroring Java's
    /// `KeyEncoder.ofPrimaryKeyEncoder`.
    ///
    /// Use this encoder when encoding the primary key for KV writes/lookups,
    /// or when encoding a prefix-lookup key (which is a strict prefix of the
    /// primary key and must share its byte layout to support lexicographic
    /// prefix matching).
    ///
    /// - `kv_format_version == 2` with `is_default_bucket_key == false`
    ///   (i.e. the primary key differs from the bucket key) →
    ///   `CompactedKeyEncoder::create_key_encoder` regardless of lake format
    ///   (primary key must be decodable by the server without lake-specific
    ///   format awareness).
    /// - Otherwise (`kv_format_version == 1`, or `kv_format_version == 2`
    ///   with `is_default_bucket_key == true` so the primary key matches the
    ///   bucket key) → align with the lake format via `Self::of`, producing
    ///   the same physical layout as the bucket key.
    /// - Any other `kv_format_version` → [`Error::UnsupportedOperation`].
    pub fn of_primary_key_encoder(
        row_type: &RowType,
        key_fields: &[String],
        data_lake_format: &Option<DataLakeFormat>,
        kv_format_version: i32,
        is_default_bucket_key: bool,
    ) -> Result<Box<dyn KeyEncoder>> {
        match kv_format_version {
            1 => Self::of(row_type, key_fields, data_lake_format),
            2 if is_default_bucket_key => Self::of(row_type, key_fields, data_lake_format),
            2 => Ok(Box::new(CompactedKeyEncoder::create_key_encoder(
                row_type, key_fields,
            )?)),
            v => Err(Error::UnsupportedOperation {
                message: format!("Unsupported kv format version: {v}"),
            }),
        }
    }

    /// Create a key encoder for the bucket key, mirroring Java's
    /// `KeyEncoder.ofBucketKeyEncoder`.
    ///
    /// Use this encoder when computing the bucket id for a row. The bucket
    /// key encoding is bound to the configured data lake format (delegating
    /// to `Self::of`) because the resulting bucket id must stay consistent
    /// with the bucket id computed by the downstream lake (e.g. Paimon /
    /// Lance / Iceberg); otherwise the same row would land in different
    /// buckets on the Fluss side and on the lake side, breaking lake-tiering
    /// semantics.
    pub fn of_bucket_key_encoder(
        row_type: &RowType,
        key_fields: &[String],
        data_lake_format: &Option<DataLakeFormat>,
    ) -> Result<Box<dyn KeyEncoder>> {
        Self::of(row_type, key_fields, data_lake_format)
    }

    /// Create a key encoder to encode the key bytes of the input row.
    /// # Arguments
    /// * `row_type` - the row type of the input row
    /// * `key_fields` - the key fields to encode
    /// * `lake_format` - the data lake format
    ///
    /// # Returns
    /// key encoder
    fn of(
        row_type: &RowType,
        key_fields: &[String],
        data_lake_format: &Option<DataLakeFormat>,
    ) -> Result<Box<dyn KeyEncoder>> {
        match data_lake_format {
            Some(DataLakeFormat::Paimon) => {
                Ok(Box::new(PaimonKeyEncoder::new(row_type, key_fields)?))
            }
            Some(DataLakeFormat::Lance) => Ok(Box::new(CompactedKeyEncoder::create_key_encoder(
                row_type, key_fields,
            )?)),
            Some(DataLakeFormat::Iceberg) => {
                Ok(Box::new(IcebergKeyEncoder::new(row_type, key_fields)?))
            }
            None => Ok(Box::new(CompactedKeyEncoder::create_key_encoder(
                row_type, key_fields,
            )?)),
        }
    }
}

/// An encoder to write binary row data. It's used to write rows
/// one by one. When writing a new row:
///
/// 1. call method [`RowEncoder::start_new_row()`] to start the writing.
/// 2. call method [`RowEncoder::encode_field()`] to write the row's field.
/// 3. call method [`RowEncoder::finish_row()`] to finish the writing and get the written row.
#[allow(dead_code)]
pub trait RowEncoder: Send + Sync {
    /// Start to write a new row.
    ///
    /// # Returns
    /// * Ok(()) if successful
    fn start_new_row(&mut self) -> Result<()>;

    /// Write the row's field in given pos with given value.
    ///
    /// # Arguments
    /// * pos - the position of the field to write.
    /// * value - the value of the field to write.
    ///
    /// # Returns
    /// * Ok(()) if successful
    fn encode_field(&mut self, pos: usize, value: Datum) -> Result<()>;

    /// Finish write the row, returns the written row.
    ///
    /// Note that returned row borrows from [`RowEncoder`]'s internal buffer which is reused for subsequent rows
    /// [`RowEncoder::start_new_row()`] should only be called after the returned row goes out of scope.
    ///
    /// # Returns
    /// * the written row
    fn finish_row(&mut self) -> Result<Bytes>;

    /// Closes the row encoder
    ///
    /// # Returns
    /// * Ok(()) if successful
    fn close(&mut self) -> Result<()>;
}

#[allow(dead_code)]
pub struct RowEncoderFactory {}

#[allow(dead_code)]
impl RowEncoderFactory {
    pub fn create(kv_format: KvFormat, row_type: RowType) -> Result<impl RowEncoder> {
        Self::create_for_field_types(kv_format, row_type)
    }

    pub fn create_for_field_types(
        kv_format: KvFormat,
        row_type: RowType,
    ) -> Result<impl RowEncoder> {
        match kv_format {
            KvFormat::INDEXED => {
                todo!()
            }
            KvFormat::COMPACTED => CompactedRowEncoder::new(row_type),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::metadata::{DataField, DataTypes};
    use crate::row::compacted::CompactedRow;
    use crate::row::datum::append_decimal_to_builder;
    use crate::row::{DataGetters, Decimal, GenericRow};
    use arrow::array::Decimal128Builder;

    /// `(unscaled value, scale)` pairs that aren't in the scale of the column below.
    const VALUES: [(i64, u32); 6] = [
        (125, 1),
        (-125, 1),
        (7, 0),
        (0, 0),
        (12_345, 3),
        (-12_345, 3),
    ];

    fn decimal(unscaled: i64, scale: u32) -> Decimal {
        Decimal::from_unscaled_long(unscaled, 18, scale).unwrap()
    }

    /// What a log table stores for `value` in a `DECIMAL(precision, scale)` column.
    fn stored_in_log_table(value: &Decimal, precision: u32, scale: u32) -> Result<i128> {
        let mut builder = Decimal128Builder::new();
        append_decimal_to_builder(value, precision, scale as i64, &mut builder)?;
        Ok(builder.finish().value(0))
    }

    #[test]
    fn compacted_row_stores_decimals_like_a_log_table() {
        for (precision, scale) in [(10, 2), (25, 2), (38, 10)] {
            let nested = DataTypes::row(vec![DataField::new(
                "d",
                DataTypes::decimal(precision, scale),
                None,
            )]);
            let row_type = RowType::with_data_types(vec![
                DataTypes::decimal(precision, scale),
                nested,
                DataTypes::decimal(precision, scale),
            ]);
            let mut encoder = CompactedRowEncoder::new(row_type.clone()).unwrap();
            let mut encode = |value: &Decimal| {
                let value = Datum::Decimal(value.clone());
                encoder.start_new_row()?;
                encoder.encode_field(0, value.clone())?;
                encoder
                    .encode_field(1, Datum::Row(Box::new(GenericRow::from_data(vec![value]))))?;
                encoder.encode_field(2, Datum::Null)?;
                encoder.finish_row()
            };

            for (unscaled, value_scale) in VALUES {
                let value = decimal(unscaled, value_scale);
                let expected = stored_in_log_table(&value, precision, scale).unwrap();
                let bytes = encode(&value).unwrap();
                let row = CompactedRow::from_bytes(&row_type, &bytes);
                let (p, s) = (precision as usize, scale as usize);
                let nested = row.get_row(1).unwrap();
                for stored in [row.get_decimal(0, p, s), nested.get_decimal(0, p, s)] {
                    let stored = stored.unwrap().to_unscaled_long().unwrap();
                    assert_eq!(stored as i128, expected, "{value}");
                }
                assert!(row.is_null_at(2).unwrap());
            }

            if precision == 10 {
                let too_long = decimal(1_234_567_890_125, 1);
                assert!(stored_in_log_table(&too_long, precision, scale).is_err());
                let error = encode(&too_long).unwrap_err().to_string();
                assert!(error.contains("precision overflow"), "{error}");
            }
        }
    }

    #[test]
    fn decimal_keys_are_rescaled_but_never_rounded() {
        for precision in [10, 25] {
            let row_type = RowType::with_data_types_and_field_names(
                vec![DataTypes::decimal(precision, 2)],
                vec!["k"],
            );
            let keys = ["k".to_string()];
            let encoders: [Box<dyn KeyEncoder>; 3] = [
                Box::new(CompactedKeyEncoder::create_key_encoder(&row_type, &keys).unwrap()),
                Box::new(PaimonKeyEncoder::new(&row_type, &keys).unwrap()),
                Box::new(IcebergKeyEncoder::new(&row_type, &keys).unwrap()),
            ];
            for mut encoder in encoders {
                let mut encode = |unscaled: i64, scale: u32| {
                    let value = Datum::Decimal(decimal(unscaled, scale));
                    encoder.encode_key(&GenericRow::from_data(vec![value]))
                };
                for (unscaled, scale, in_column_scale) in [
                    (125, 1, 1_250),
                    (-125, 1, -1_250),
                    (7, 0, 700),
                    (0, 0, 0),
                    // Only zeros are cut off.
                    (12_340, 3, 1_234),
                ] {
                    assert_eq!(
                        encode(unscaled, scale).unwrap(),
                        encode(in_column_scale, 2).unwrap(),
                        "{unscaled} scale {scale}"
                    );
                }
                for unscaled in [12_345, -12_345, 12_344, 1] {
                    let error = encode(unscaled, 3).unwrap_err().to_string();
                    assert!(error.contains("without rounding"), "{error}");
                }
                if precision == 10 {
                    assert!(encode(1_234_567_890_125, 1).is_err());
                }
            }
        }
    }

    #[test]
    fn decimal_in_a_row_key_is_not_rounded() {
        let inner = DataTypes::row(vec![DataField::new("d", DataTypes::decimal(10, 2), None)]);
        let row_type = RowType::with_data_types_and_field_names(vec![inner], vec!["k"]);
        let mut encoder =
            CompactedKeyEncoder::create_key_encoder(&row_type, &["k".to_string()]).unwrap();
        let mut encode = |unscaled: i64, scale: u32| {
            let inner = GenericRow::from_data(vec![Datum::Decimal(decimal(unscaled, scale))]);
            encoder.encode_key(&GenericRow::from_data(vec![Datum::Row(Box::new(inner))]))
        };
        assert_eq!(encode(125, 1).unwrap(), encode(1_250, 2).unwrap());
        assert!(encode(12_345, 3).is_err());
    }
}
