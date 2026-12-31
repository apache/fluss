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

use crate::error::Error::IllegalArgument;
use crate::error::Result;
use crate::metadata::{DataType, RowType};
use crate::row::Datum;
use crate::row::binary::{BinaryRowFormat, BinaryWriter, ValueWriter};
use crate::row::compacted::{CompactedRowDeserializer, CompactedRowWriter};
use crate::row::encode::RowEncoder;
use crate::row::not_null::{check_datum_not_null, has_nested_not_null};
use bytes::Bytes;
use std::sync::Arc;

#[allow(dead_code)]
pub struct CompactedRowEncoder<'a> {
    arity: usize,
    writer: CompactedRowWriter,
    field_writers: Vec<ValueWriter>,
    /// Index-parallel to `field_writers`; the type of a column with a NOT NULL
    /// element, map value or field inside it.
    nested_not_null_types: Vec<Option<DataType>>,
    compacted_row_deserializer: Arc<CompactedRowDeserializer<'a>>,
}

impl<'a> CompactedRowEncoder<'a> {
    pub fn new(row_type: RowType) -> Result<Self> {
        let field_writers = row_type
            .field_types()
            .map(|d| ValueWriter::create_value_writer(d, Some(&BinaryRowFormat::Compacted)))
            .collect::<Result<Vec<_>>>()?;
        let nested_not_null_types = row_type
            .field_types()
            .map(|d| has_nested_not_null(d).then(|| d.clone()))
            .collect();

        Ok(Self {
            arity: field_writers.len(),
            writer: CompactedRowWriter::new(field_writers.len()),
            field_writers,
            nested_not_null_types,
            compacted_row_deserializer: Arc::new(CompactedRowDeserializer::new_from_owned(
                row_type,
            )),
        })
    }
}

impl RowEncoder for CompactedRowEncoder<'_> {
    fn start_new_row(&mut self) -> Result<()> {
        self.writer.reset();
        Ok(())
    }

    fn encode_field(&mut self, pos: usize, value: Datum) -> Result<()> {
        let field_writer = self.field_writers.get(pos).ok_or_else(|| IllegalArgument {
            message: format!("invalid position {pos} when attempting to encode value {value}"),
        })?;
        if let Some(data_type) = &self.nested_not_null_types[pos] {
            check_datum_not_null(&value, data_type)?;
        }
        field_writer.write_value(&mut self.writer, pos, &value)
    }

    fn finish_row(&mut self) -> Result<Bytes> {
        Ok(self.writer.flush_bytes())
    }

    fn close(&mut self) -> Result<()> {
        // do nothing
        Ok(())
    }
}
