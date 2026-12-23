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

use crate::error::{Error, Result};
use arrow::datatypes::{DataType, Field, Fields};

fn invalid(message: &str) -> Error {
    Error::corrupt_message(format!("Invalid VARIANT storage: {message}"))
}

pub(super) fn validate_storage(field: &Field) -> Result<()> {
    let DataType::Struct(fields) = field.data_type() else {
        return Err(invalid("expected struct"));
    };
    storage_indices(fields).map(|_| ())
}

// Arrow permits either order, and both buffers have the same physical type.
pub(crate) fn storage_indices(fields: &Fields) -> Result<(usize, usize)> {
    if fields.len() != 2 {
        return Err(invalid("expected only metadata and value"));
    }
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
