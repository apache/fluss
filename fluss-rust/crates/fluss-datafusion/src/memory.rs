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

//! Memory accounting of primary key reads.

use datafusion::execution::memory_pool::MemoryReservation;
use fluss::client::ReadMemoryBudget;
use fluss::error::{Error, Result};

/// Charges the changed rows that a primary key read keeps in memory to DataFusion's pool.
#[derive(Debug)]
pub(crate) struct PoolBudget(pub(crate) MemoryReservation);

impl ReadMemoryBudget for PoolBudget {
    fn try_reserve(&self, bytes: usize) -> Result<()> {
        self.0
            .try_grow(bytes)
            .map_err(|error| Error::BufferExhausted {
                message: error.to_string(),
            })
    }

    fn release(&self, bytes: usize) {
        self.0.shrink(bytes);
    }
}
