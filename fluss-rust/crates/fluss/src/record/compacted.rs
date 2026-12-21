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

use super::{BatchChangeTypes, ChangeType, RowAppendRecordBatchBuilder};
use crate::error::{Error, Result};
use crate::metadata::RowType;
use crate::row::compacted::calculate_bit_set_width_in_bytes;
use crate::row::{CompactedRowDecoder, ProjectedRow, RowDecoder};
use arrow::array::RecordBatch;
use bytes::Buf;
use std::sync::Arc;

/// Each Java CompactedLogRecord stores [size after length: i32 LE][change type: u8][row].
pub(crate) struct CompactedLogDecoder {
    decoder: CompactedRowDecoder,
    bitmap_len: usize,
    mapping: Option<Arc<[i32]>>,
}

impl CompactedLogDecoder {
    pub fn new(source: RowType, mapping: Option<Arc<[i32]>>) -> Self {
        Self {
            bitmap_len: calculate_bit_set_width_in_bytes(source.fields().len()),
            decoder: CompactedRowDecoder::new(source),
            mapping,
        }
    }

    pub fn decode(
        &self,
        mut payload: &[u8],
        count: usize,
        append_only: bool,
        output: &RowType,
    ) -> Result<(RecordBatch, BatchChangeTypes)> {
        let mut builder = RowAppendRecordBatchBuilder::new(output)?;
        let mut changes = Vec::new();
        for _ in 0..count {
            if payload.len() < 4 {
                return Err(Error::corrupt_message(
                    "Truncated COMPACTED log record length",
                ));
            }
            let size = payload.get_i32_le() as usize;
            if size > payload.len() || size <= self.bitmap_len {
                return Err(Error::corrupt_message(
                    "Invalid COMPACTED log record length",
                ));
            }
            let (record, rest) = payload.split_at(size);
            payload = rest;
            let change = ChangeType::from_byte_value(record[0]).map_err(Error::corrupt_message)?;
            if append_only != (change == ChangeType::AppendOnly) {
                return Err(Error::corrupt_message(
                    "Inconsistent COMPACTED record change type",
                ));
            }
            if !append_only {
                changes.push(change);
            }
            let row = self.decoder.decode(&record[1..]);
            match &self.mapping {
                Some(mapping) => builder.append(&ProjectedRow::new(row, mapping.clone()))?,
                None => builder.append(&row)?,
            };
        }
        if !payload.is_empty() {
            return Err(Error::corrupt_message(
                "Trailing bytes in COMPACTED log batch",
            ));
        }
        let batch = Arc::unwrap_or_clone(builder.build_arrow_record_batch()?);
        let changes = if append_only {
            BatchChangeTypes::Uniform(ChangeType::AppendOnly)
        } else {
            BatchChangeTypes::PerRecord(changes)
        };
        Ok((batch, changes))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::metadata::DataTypes;

    #[test]
    fn rejects_truncated_row_before_decoding_the_null_bitmap() {
        let output = RowType::with_data_types(vec![DataTypes::int()]);
        let decoder = CompactedLogDecoder::new(output.clone(), None);
        assert!(decoder.decode(&[1, 0, 0, 0, 0], 1, true, &output).is_err());
    }
}
