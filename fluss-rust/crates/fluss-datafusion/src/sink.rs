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

//! Appends the rows of an `INSERT INTO`.

use crate::external;
use async_trait::async_trait;
use datafusion::arrow::datatypes::SchemaRef;
use datafusion::common::exec_err;
use datafusion::common::runtime::SpawnedTask;
use datafusion::datasource::sink::DataSink;
use datafusion::error::Result;
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion::physical_plan::{DisplayAs, DisplayFormatType};
use fluss::TableId;
use fluss::client::{FlussConnection, WriteResultFuture};
use fluss::metadata::TablePath;
use futures::stream::FuturesUnordered;
use futures::{StreamExt, TryStreamExt, select_biased};
use std::fmt::{self, Formatter};
use std::sync::Arc;

/// Appends rows to a log table.
///
/// Fluss has no transactions: if an insert fails, the rows written so far stay in the table.
#[derive(Debug)]
pub(crate) struct FlussAppendSink {
    connection: Arc<FlussConnection>,
    table_path: TablePath,
    table_id: TableId,
    schema: SchemaRef,
}

impl FlussAppendSink {
    pub(crate) fn new(
        connection: Arc<FlussConnection>,
        table_path: TablePath,
        table_id: TableId,
        schema: SchemaRef,
    ) -> Self {
        Self {
            connection,
            table_path,
            table_id,
            schema,
        }
    }
}

impl DisplayAs for FlussAppendSink {
    fn fmt_as(&self, _: DisplayFormatType, f: &mut Formatter<'_>) -> fmt::Result {
        write!(f, "FlussAppendSink(table={})", self.table_path)
    }
}

#[async_trait]
impl DataSink for FlussAppendSink {
    fn schema(&self) -> &SchemaRef {
        &self.schema
    }

    async fn write_all(
        &self,
        data: SendableRecordBatchStream,
        _: &Arc<TaskContext>,
    ) -> Result<u64> {
        let table = self
            .connection
            .get_table(&self.table_path)
            .await
            .map_err(external)?;
        if table.get_table_info().table_id != self.table_id {
            return exec_err!("{} was recreated, plan the insert again", self.table_path);
        }
        let writer = table
            .new_append()
            .and_then(|append| append.create_writer())
            .map_err(external)?;
        let writer = Arc::new(writer);
        let mut data = data.fuse();
        let mut rows = 0;
        let mut acks = FuturesUnordered::<WriteResultFuture>::new();
        loop {
            // Stops at a failed write, even while the input is idle.
            let batch = select_biased! {
                ack = acks.select_next_some() => {
                    ack.map_err(external)?;
                    continue;
                }
                batch = data.try_next() => batch?,
            };
            let Some(batch) = batch else { break };
            rows += batch.num_rows() as u64;
            // The append blocks while the write buffer is full, and draining the buffer may need
            // this thread.
            let writer = writer.clone();
            let ack = SpawnedTask::spawn_blocking(move || writer.append_arrow_batch(batch))
                .join_unwind()
                .await
                .map_err(external)?
                .map_err(external)?;
            acks.push(ack);
        }
        // flush() also sends other tables' rows, so skip it when no write is left.
        if !acks.is_empty() {
            writer.flush().await.map_err(external)?;
        }
        // flush() waits for the writes but doesn't return their errors.
        while let Some(ack) = acks.next().await {
            ack.map_err(external)?;
        }
        Ok(rows)
    }
}
