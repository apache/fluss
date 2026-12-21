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

use crate::client::broadcast::{BatchWriteResult, BroadcastOnce};
use crate::client::{Record, ResultHandle, WriteRecord};
use crate::error::{Error, Result};
use crate::metadata::{KvFormat, PhysicalTablePath};
use crate::record::kv::KvRecordBatchBuilder;
use crate::record::{ArrowBatchConfig, MemoryLogRecordsArrowBuilder};
use crate::record::{NO_BATCH_SEQUENCE, NO_WRITER_ID};
use crate::{PartitionId, TableId};
use bytes::Bytes;
use std::cmp::max;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicI32, Ordering};

pub struct InnerWriteBatch {
    batch_id: i64,
    physical_table_path: Arc<PhysicalTablePath>,
    table_id: TableId,
    create_ms: i64,
    results: BroadcastOnce<BatchWriteResult>,
    completed: AtomicBool,
    attempts: AtomicI32,
    drained_ms: i64,
    batch_sequence: i32,
    writer_id: i64,
    /// The partition the batch sequence was assigned in, `None` for a non-partitioned table.
    sequence_partition_id: Option<PartitionId>,
    last_acked_sequence_at_send: i32,
    /// The bucket count the bucket id was computed with, or 0 before routing sets it.
    routing_bucket_count: i32,
}

impl InnerWriteBatch {
    fn new(
        batch_id: i64,
        physical_table_path: Arc<PhysicalTablePath>,
        table_id: TableId,
        create_ms: i64,
    ) -> Self {
        InnerWriteBatch {
            batch_id,
            physical_table_path,
            table_id,
            create_ms,
            results: Default::default(),
            completed: AtomicBool::new(false),
            attempts: AtomicI32::new(0),
            drained_ms: -1,
            batch_sequence: NO_BATCH_SEQUENCE,
            writer_id: NO_WRITER_ID,
            sequence_partition_id: None,
            last_acked_sequence_at_send: -1,
            routing_bucket_count: 0,
        }
    }

    pub fn batch_sequence(&self) -> i32 {
        self.batch_sequence
    }

    pub fn writer_id(&self) -> i64 {
        self.writer_id
    }

    pub fn has_batch_sequence(&self) -> bool {
        self.batch_sequence != NO_BATCH_SEQUENCE
    }

    fn waited_time_ms(&self, now: i64) -> i64 {
        max(0i64, now - self.create_ms)
    }

    /// Time the batch spent queued in the accumulator, from creation until it
    /// was drained for sending. Returns 0 if the batch has not been drained
    /// yet (`drained_ms == -1`). Distinct from [`Self::waited_time_ms`], which
    /// measures the batch's current age for timeout purposes.
    fn queue_time_ms(&self) -> i64 {
        max(0i64, self.drained_ms - self.create_ms)
    }

    fn complete(&self, write_result: BatchWriteResult) -> bool {
        if self
            .completed
            .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
            .is_err()
        {
            return false;
        }
        self.results.broadcast(write_result);
        true
    }

    fn drained(&mut self, now_ms: i64) {
        self.drained_ms = max(self.drained_ms, now_ms);
    }

    fn physical_table_path(&self) -> &Arc<PhysicalTablePath> {
        &self.physical_table_path
    }

    fn table_id(&self) -> TableId {
        self.table_id
    }

    fn attempts(&self) -> i32 {
        self.attempts.load(Ordering::Acquire)
    }

    fn re_enqueued(&self) {
        self.attempts.fetch_add(1, Ordering::AcqRel);
    }

    fn is_done(&self) -> bool {
        self.completed.load(Ordering::Acquire)
    }
}

pub enum WriteBatch {
    ArrowLog(ArrowLogWriteBatch),
    CompactedLog(CompactedLogWriteBatch),
    Kv(KvWriteBatch),
}

impl WriteBatch {
    pub fn inner_batch(&self) -> &InnerWriteBatch {
        match self {
            WriteBatch::ArrowLog(batch) => &batch.write_batch,
            WriteBatch::CompactedLog(batch) => &batch.write_batch,
            WriteBatch::Kv(batch) => &batch.write_batch,
        }
    }

    pub fn inner_batch_mut(&mut self) -> &mut InnerWriteBatch {
        match self {
            WriteBatch::ArrowLog(batch) => &mut batch.write_batch,
            WriteBatch::CompactedLog(batch) => &mut batch.write_batch,
            WriteBatch::Kv(batch) => &mut batch.write_batch,
        }
    }

    pub fn try_append(&mut self, write_record: &WriteRecord) -> Result<Option<ResultHandle>> {
        match self {
            WriteBatch::ArrowLog(batch) => batch.try_append(write_record),
            WriteBatch::CompactedLog(batch) => batch.try_append(write_record),
            WriteBatch::Kv(batch) => batch.try_append(write_record),
        }
    }

    pub fn waited_time_ms(&self, now: i64) -> i64 {
        self.inner_batch().waited_time_ms(now)
    }

    /// Time the batch spent queued in the accumulator before being drained
    /// (`drained_ms - create_ms`). See [`InnerWriteBatch::queue_time_ms`].
    pub(crate) fn queue_time_ms(&self) -> i64 {
        self.inner_batch().queue_time_ms()
    }

    /// Number of records currently in this batch. Used for writer metrics.
    pub(crate) fn record_count(&self) -> i32 {
        match self {
            WriteBatch::ArrowLog(batch) => batch.arrow_builder.records_count(),
            WriteBatch::CompactedLog(batch) => batch.count,
            WriteBatch::Kv(batch) => batch.record_count(),
        }
    }

    pub fn close(&mut self) -> Result<()> {
        match self {
            WriteBatch::ArrowLog(batch) => {
                batch.close();
                Ok(())
            }
            WriteBatch::CompactedLog(batch) => {
                batch.closed = true;
                Ok(())
            }
            WriteBatch::Kv(batch) => batch.close(),
        }
    }

    pub fn estimated_size_in_bytes(&self) -> usize {
        match self {
            WriteBatch::ArrowLog(batch) => batch.estimated_size_in_bytes(),
            WriteBatch::CompactedLog(batch) => batch.data.len(),
            WriteBatch::Kv(batch) => batch.estimated_size_in_bytes(),
        }
    }

    pub fn is_closed(&self) -> bool {
        match self {
            WriteBatch::ArrowLog(batch) => batch.is_closed(),
            WriteBatch::CompactedLog(batch) => batch.closed,
            WriteBatch::Kv(batch) => batch.is_closed(),
        }
    }

    pub fn drained(&mut self, now_ms: i64) {
        self.inner_batch_mut().drained(now_ms);
    }

    pub fn build(&mut self) -> Result<Bytes> {
        match self {
            WriteBatch::ArrowLog(batch) => batch.build(),
            WriteBatch::CompactedLog(batch) => batch.build(),
            WriteBatch::Kv(batch) => batch.build(),
        }
    }

    pub fn complete(&self, write_result: BatchWriteResult) -> bool {
        self.inner_batch().complete(write_result)
    }

    pub fn batch_id(&self) -> i64 {
        self.inner_batch().batch_id
    }

    pub fn physical_table_path(&self) -> &Arc<PhysicalTablePath> {
        self.inner_batch().physical_table_path()
    }

    pub fn table_id(&self) -> TableId {
        self.inner_batch().table_id()
    }

    pub fn attempts(&self) -> i32 {
        self.inner_batch().attempts()
    }

    pub fn re_enqueued(&self) {
        self.inner_batch().re_enqueued();
    }

    pub fn is_done(&self) -> bool {
        self.inner_batch().is_done()
    }

    pub fn batch_sequence(&self) -> i32 {
        self.inner_batch().batch_sequence()
    }

    pub fn writer_id(&self) -> i64 {
        self.inner_batch().writer_id()
    }

    pub fn has_batch_sequence(&self) -> bool {
        self.inner_batch().has_batch_sequence()
    }

    /// Last acknowledged sequence for this bucket when the current attempt was sent.
    pub(crate) fn last_acked_sequence_at_send(&self) -> i32 {
        self.inner_batch().last_acked_sequence_at_send
    }

    /// Refreshes the acknowledged-sequence snapshot on every send, including retries.
    pub(crate) fn set_last_acked_sequence_at_send(&mut self, sequence: i32) {
        self.inner_batch_mut().last_acked_sequence_at_send = sequence;
    }

    pub(crate) fn sequence_partition_id(&self) -> Option<PartitionId> {
        self.inner_batch().sequence_partition_id
    }

    pub(crate) fn set_sequence_partition_id(&mut self, partition_id: Option<PartitionId>) {
        self.inner_batch_mut().sequence_partition_id = partition_id;
    }

    pub(crate) fn routing_bucket_count(&self) -> Option<i32> {
        Some(self.inner_batch().routing_bucket_count).filter(|count| *count > 0)
    }

    pub(crate) fn set_routing_bucket_count(&mut self, bucket_count: i32) {
        self.inner_batch_mut().routing_bucket_count = bucket_count;
    }

    pub fn set_writer_state(&mut self, writer_id: i64, batch_base_sequence: i32) {
        match self {
            WriteBatch::ArrowLog(batch) => batch.set_writer_state(writer_id, batch_base_sequence),
            WriteBatch::CompactedLog(batch) => {
                batch.write_batch.writer_id = writer_id;
                batch.write_batch.batch_sequence = batch_base_sequence;
            }
            WriteBatch::Kv(batch) => batch.set_writer_state(writer_id, batch_base_sequence),
        }
    }
}

pub struct CompactedLogWriteBatch {
    write_batch: InnerWriteBatch,
    schema_id: i32,
    limit: usize,
    data: Vec<u8>,
    count: i32,
    closed: bool,
}

impl CompactedLogWriteBatch {
    pub(super) fn new(batch_id: i64, record: &WriteRecord, limit: usize, now: i64) -> Result<Self> {
        use crate::record::{MAX_BATCH_SIZE, RECORD_BATCH_HEADER_SIZE};
        if !(0..=i16::MAX as i32).contains(&record.schema_id)
            || record.estimated_record_size() > MAX_BATCH_SIZE
        {
            return Err(Error::IllegalArgument {
                message: "COMPACTED log batch exceeds the wire format limits".into(),
            });
        }
        Ok(Self {
            write_batch: InnerWriteBatch::new(
                batch_id,
                record.physical_table_path.clone(),
                record.table_info.table_id,
                now,
            ),
            schema_id: record.schema_id,
            limit: limit.min(MAX_BATCH_SIZE),
            data: vec![0; RECORD_BATCH_HEADER_SIZE],
            count: 0,
            closed: false,
        })
    }

    fn try_append(&mut self, record: &WriteRecord) -> Result<Option<ResultHandle>> {
        let Some(rows) = &record.compacted else {
            return Ok(None);
        };
        if self.closed
            || self.schema_id != record.schema_id
            || rows.data.len() > self.limit - self.data.len()
        {
            self.closed = true;
            return Ok(None);
        }
        self.data.extend_from_slice(&rows.data);
        self.count += rows.count;
        self.closed = self.data.len() == self.limit;
        Ok(Some(ResultHandle::new(self.write_batch.results.receiver())))
    }

    fn build(&mut self) -> Result<Bytes> {
        use crate::record::{BatchHeaderFields, LOG_MAGIC_VALUE_V0, write_batch_header_fields};
        write_batch_header_fields(
            &mut self.data,
            BatchHeaderFields {
                base_log_offset: 0,
                magic: LOG_MAGIC_VALUE_V0,
                schema_id: self.schema_id,
                writer_id: self.write_batch.writer_id,
                batch_sequence: self.write_batch.batch_sequence,
                record_count: self.count,
                statistics_length: 0,
            },
        )?;
        crate::record::update_log_crc(&mut self.data);
        Ok(Bytes::copy_from_slice(&self.data))
    }
}

pub struct ArrowLogWriteBatch {
    pub write_batch: InnerWriteBatch,
    pub(crate) arrow_builder: MemoryLogRecordsArrowBuilder,
    built_records: Option<Bytes>,
}

impl ArrowLogWriteBatch {
    pub(crate) fn new(
        batch_id: i64,
        physical_table_path: Arc<PhysicalTablePath>,
        table_id: TableId,
        config: ArrowBatchConfig,
        create_ms: i64,
        to_append_record_batch: bool,
    ) -> Result<Self> {
        let base = InnerWriteBatch::new(batch_id, physical_table_path, table_id, create_ms);
        Ok(Self {
            write_batch: base,
            arrow_builder: MemoryLogRecordsArrowBuilder::new(config, to_append_record_batch)?,
            built_records: None,
        })
    }

    pub fn batch_id(&self) -> i64 {
        self.write_batch.batch_id
    }

    pub fn try_append(&mut self, write_record: &WriteRecord) -> Result<Option<ResultHandle>> {
        if self.arrow_builder.is_closed() || self.arrow_builder.is_full() {
            Ok(None)
        } else {
            // append successfully
            if self.arrow_builder.append(write_record)? {
                Ok(Some(ResultHandle::new(self.write_batch.results.receiver())))
            } else {
                // append fail
                Ok(None)
            }
        }
    }

    pub fn set_writer_state(&mut self, writer_id: i64, batch_base_sequence: i32) {
        self.arrow_builder
            .set_writer_state(writer_id, batch_base_sequence);
        self.write_batch.batch_sequence = batch_base_sequence;
        self.write_batch.writer_id = writer_id;
        if self.arrow_builder.shredding.is_none() {
            self.built_records = None;
            return;
        }
        // Retrying a sampled batch must not sample it twice or change its layout.
        if let Some(built) = self.built_records.take() {
            use crate::record::{
                BATCH_SEQUENCE_OFFSET, RECORDS_COUNT_OFFSET, WRITE_CLIENT_ID_OFFSET,
            };
            let mut bytes = bytes::BytesMut::from(built);
            bytes[WRITE_CLIENT_ID_OFFSET..BATCH_SEQUENCE_OFFSET]
                .copy_from_slice(&writer_id.to_le_bytes());
            bytes[BATCH_SEQUENCE_OFFSET..RECORDS_COUNT_OFFSET]
                .copy_from_slice(&batch_base_sequence.to_le_bytes());
            crate::record::update_log_crc(&mut bytes);
            self.built_records = Some(bytes.freeze());
        }
    }

    pub fn build(&mut self) -> Result<Bytes> {
        if let Some(bytes) = &self.built_records {
            return Ok(bytes.clone());
        }
        let bytes = Bytes::from(self.arrow_builder.build()?);
        self.built_records = Some(bytes.clone());
        Ok(bytes)
    }

    pub fn is_closed(&self) -> bool {
        self.arrow_builder.is_closed()
    }

    pub fn close(&mut self) {
        self.arrow_builder.close()
    }

    /// Get an estimate of the number of bytes written to the underlying buffer.
    /// The returned value is exactly correct if the batch has been built.
    pub fn estimated_size_in_bytes(&self) -> usize {
        if let Some(ref bytes) = self.built_records {
            // Return actual size if already built
            bytes.len()
        } else {
            // Delegate to arrow builder for estimated size
            self.arrow_builder.estimated_size_in_bytes()
        }
    }
}

pub struct KvWriteBatch {
    write_batch: InnerWriteBatch,
    kv_batch_builder: KvRecordBatchBuilder,
    target_columns: Option<Arc<Vec<usize>>>,
    schema_id: i32,
}

impl KvWriteBatch {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        batch_id: i64,
        physical_table_path: Arc<PhysicalTablePath>,
        table_id: TableId,
        schema_id: i32,
        write_limit: usize,
        kv_format: KvFormat,
        target_columns: Option<Arc<Vec<usize>>>,
        create_ms: i64,
    ) -> Self {
        let base = InnerWriteBatch::new(batch_id, physical_table_path, table_id, create_ms);
        Self {
            write_batch: base,
            kv_batch_builder: KvRecordBatchBuilder::new(schema_id, write_limit, kv_format),
            target_columns,
            schema_id,
        }
    }

    pub fn try_append(&mut self, write_record: &WriteRecord) -> Result<Option<ResultHandle>> {
        let kv_write_record = match &write_record.record {
            Record::Kv(record) => record,
            _ => {
                return Err(Error::UnsupportedOperation {
                    message: "Only KvRecord to append to KvWriteBatch ".to_string(),
                });
            }
        };

        let key = kv_write_record.key.as_ref();

        if self.schema_id != write_record.schema_id {
            return Err(Error::UnexpectedError {
                message: format!(
                    "schema id {} of the write record to append is not the same as the current schema id {} in the batch.",
                    write_record.schema_id, self.schema_id
                ),
                source: None,
            });
        };

        if self.target_columns != kv_write_record.target_columns {
            return Err(Error::UnexpectedError {
                message: format!(
                    "target columns {:?} of the write record to append are not the same as the current target columns {:?} in the batch.",
                    kv_write_record.target_columns,
                    self.target_columns.as_deref()
                ),
                source: None,
            });
        }

        let row_bytes = kv_write_record.row_bytes();

        if self.is_closed() || !self.kv_batch_builder.has_room_for_row(key, row_bytes) {
            Ok(None)
        } else {
            // append successfully
            self.kv_batch_builder
                .append_row(key, row_bytes)
                .map_err(|e| Error::UnexpectedError {
                    message: "Failed to append row to KvWriteBatch".to_string(),
                    source: Some(Box::new(e)),
                })?;
            Ok(Some(ResultHandle::new(self.write_batch.results.receiver())))
        }
    }

    pub fn build(&mut self) -> Result<Bytes> {
        self.kv_batch_builder.build()
    }

    pub fn is_closed(&self) -> bool {
        self.kv_batch_builder.is_closed()
    }

    pub fn close(&mut self) -> Result<()> {
        self.kv_batch_builder.close()
    }

    pub fn set_writer_state(&mut self, writer_id: i64, batch_base_sequence: i32) {
        self.kv_batch_builder
            .set_writer_state(writer_id, batch_base_sequence);
        self.write_batch.batch_sequence = batch_base_sequence;
        self.write_batch.writer_id = writer_id;
    }

    pub fn target_columns(&self) -> Option<&Arc<Vec<usize>>> {
        self.target_columns.as_ref()
    }

    /// Get an estimate of the number of bytes written to the underlying buffer.
    /// This returns the current size including header and all appended records.
    pub fn estimated_size_in_bytes(&self) -> usize {
        self.kv_batch_builder.get_size_in_bytes()
    }

    /// Number of records appended to this KV batch. Used for writer metrics.
    pub(crate) fn record_count(&self) -> i32 {
        self.kv_batch_builder.record_count()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::client::{RowBytes, WriteFormat};
    use crate::metadata::{RowType, TablePath};
    use crate::test_utils::build_table_info;

    /// An uncompressed [`ArrowBatchConfig`] for schema 1.
    fn uncompressed_config(row_type: &RowType, write_limit: usize) -> ArrowBatchConfig {
        crate::test_utils::uncompressed_arrow_batch_config(1, row_type, write_limit)
    }

    #[test]
    fn variant_shredding_preserves_fallbacks_and_resequenced_batches() -> Result<()> {
        use crate::config::Config;
        use crate::metadata::{DataField, DataTypes};
        use crate::record::{
            LogRecordBatch, RECORDS_OFFSET, ReadContext, shredding::ShreddingManager,
            to_arrow_schema,
        };
        use crate::row::{Datum, GenericRow, Variant};
        use arrow::array::{Array, AsArray};
        use arrow::ipc::reader::StreamReader;

        let path = TablePath::new("db".to_string(), "tbl".to_string());
        let table = Arc::new(crate::test_utils::build_table_info_with_columns(
            path.clone(),
            1,
            1,
            vec![
                DataField::new("v", DataTypes::variant(), None),
                DataField::new("events", DataTypes::array(DataTypes::timestamp_ltz()), None),
            ],
        ));
        let physical = Arc::new(PhysicalTablePath::of(Arc::new(path)));
        let manager = ShreddingManager::default();
        let config = Config {
            writer_variant_shredding_enabled: true,
            writer_variant_shredding_min_sample_size: 2,
            ..Default::default()
        };
        let write = |inputs: &[&str]| -> Result<_> {
            let mut batch = ArrowLogWriteBatch::new(
                1,
                physical.clone(),
                1,
                uncompressed_config(table.row_type(), 65536),
                0,
                false,
            )?;
            batch.arrow_builder.shredding = manager.start(&config, &table);
            for input in inputs {
                let mut row = GenericRow::new(2);
                if !input.is_empty() {
                    row.set_field(0, Datum::Variant(Variant::from_json(input)?));
                }
                let record = WriteRecord::for_append(table.clone(), physical.clone(), 1, &row);
                assert!(batch.try_append(&record)?.is_some());
            }
            batch.close();
            batch.build()?;
            Ok(batch)
        };
        let sample = r#"{"a":1}"#;
        write(&[sample])?;
        write(&[sample])?;
        let inputs = [
            r#"{"a":2,"b":{"k":3}}"#,
            r#"{"a":null}"#,
            r#"{"a":256}"#,
            "{}",
            "null",
            "",
        ];
        let mut batch = write(&inputs)?;
        let bytes = batch.build()?;
        let ipc = &bytes[RECORDS_OFFSET..];
        let shredded = StreamReader::try_new(ipc, None)?.next().unwrap()?;
        let arrow_schema::DataType::List(item) = shredded.column(1).data_type() else {
            panic!("expected a list")
        };
        assert_eq!(item.name(), "element");
        assert!(matches!(
            item.data_type(),
            arrow_schema::DataType::Timestamp(_, None)
        ));
        let typed = shredded.column(0).as_struct().column(2).as_struct();
        let a = typed.column_by_name("a").unwrap().as_struct();
        assert!(a.column(1).is_valid(0));
        assert!(a.column(0).is_valid(1) && a.column(0).is_valid(2));
        assert!(typed.is_valid(3) && typed.is_null(4));

        batch.set_writer_state(12, 3);
        let retry = batch.build()?;
        assert_eq!(&retry[RECORDS_OFFSET..], ipc);
        let log = LogRecordBatch::new(retry);
        log.ensure_valid()?;
        assert_eq!((log.writer_id(), log.batch_sequence()), (12, 3));
        let context = ReadContext::new(
            to_arrow_schema(table.row_type())?,
            Arc::new(table.row_type().clone()),
            false,
        );
        let result = log.record_batch(&context)?;
        let column = result.column(0).as_struct();
        for (row, json) in inputs[..5].iter().enumerate() {
            let v = Variant::from_json(json)?;
            assert_eq!(
                column.column(0).as_binary::<i32>().value(row),
                v.metadata.as_ref()
            );
            assert_eq!(
                column.column(1).as_binary::<i32>().value(row),
                v.value.as_ref()
            );
        }
        assert!(column.is_null(5));
        Ok(())
    }

    #[test]
    fn complete_only_once() {
        let table_path = TablePath::new("db".to_string(), "tbl".to_string());
        let physical_path = PhysicalTablePath::of(Arc::new(table_path));
        let batch = InnerWriteBatch::new(1, Arc::new(physical_path), 1, 0);
        assert!(batch.complete(Ok(())));
        assert!(!batch.complete(Err(crate::client::broadcast::Error::Dropped)));
    }

    #[test]
    fn attempts_increment_on_reenqueue() {
        let table_path = TablePath::new("db".to_string(), "tbl".to_string());
        let physical_path = PhysicalTablePath::of(Arc::new(table_path));
        let batch = InnerWriteBatch::new(1, Arc::new(physical_path), 1, 0);
        assert_eq!(batch.attempts(), 0);
        batch.re_enqueued();
        assert_eq!(batch.attempts(), 1);
    }

    #[test]
    fn queue_time_ms_is_drained_minus_create() {
        let table_path = TablePath::new("db".to_string(), "tbl".to_string());
        let physical_path = PhysicalTablePath::of(Arc::new(table_path));
        let mut batch = InnerWriteBatch::new(1, Arc::new(physical_path), 1, 1_000);
        // Not drained yet -> 0 (drained_ms == -1).
        assert_eq!(batch.queue_time_ms(), 0);
        batch.drained(1_150);
        assert_eq!(batch.queue_time_ms(), 150);
        // drained() keeps the max; an earlier timestamp does not shrink it.
        batch.drained(1_120);
        assert_eq!(batch.queue_time_ms(), 150);
    }

    #[test]
    fn record_count_reflects_appended_rows() {
        use crate::client::WriteRecord;
        use crate::metadata::{DataField, DataTypes, RowType};
        use crate::row::GenericRow;

        let row_type = RowType::new(vec![DataField::new(
            "id".to_string(),
            DataTypes::int(),
            None,
        )]);
        let table_path = TablePath::new("db".to_string(), "tbl".to_string());
        let table_info = Arc::new(build_table_info(table_path.clone(), 1, 1));
        let physical_table_path = Arc::new(PhysicalTablePath::of(Arc::new(table_path)));

        let arrow_batch = ArrowLogWriteBatch::new(
            1,
            Arc::clone(&physical_table_path),
            1,
            uncompressed_config(&row_type, 2 * 1024 * 1024),
            0,
            false,
        )
        .unwrap();
        let mut batch = WriteBatch::ArrowLog(arrow_batch);

        assert_eq!(batch.record_count(), 0);
        for _ in 0..5 {
            let mut row = GenericRow::new(1);
            row.set_field(0, 1_i32);
            let record = WriteRecord::for_append(
                Arc::clone(&table_info),
                Arc::clone(&physical_table_path),
                1,
                &row,
            );
            batch.try_append(&record).unwrap();
        }
        assert_eq!(batch.record_count(), 5);
    }

    #[test]
    fn compacted_log_retry_updates_header_and_preserves_framed_rows() -> Result<()> {
        use crate::metadata::DataTypes;
        use crate::record::{CompactedLogEncoder, LogRecordBatch, RECORD_BATCH_HEADER_SIZE};
        use crate::row::GenericRow;

        let path = TablePath::new("db", "tbl");
        let info = Arc::new(build_table_info(path.clone(), 1, 1));
        let physical = Arc::new(PhysicalTablePath::of(Arc::new(path)));
        let encoder = CompactedLogEncoder::new(&RowType::with_data_types(vec![DataTypes::int()]))?;
        let mut row = GenericRow::new(1);
        row.set_field(0, 10_i32);
        let record = WriteRecord::for_append(info, physical, 1, &row).encode_log(Some(&encoder))?;
        let mut batch = WriteBatch::CompactedLog(CompactedLogWriteBatch::new(1, &record, 1024, 0)?);
        assert!(batch.try_append(&record)?.is_some());
        let initial = batch.build()?;
        assert_eq!(
            &initial[RECORD_BATCH_HEADER_SIZE..],
            &[3, 0, 0, 0, 0, 0, 10]
        );
        batch.set_writer_state(42, 17);
        let retry = batch.build()?;
        assert_eq!(
            &retry[RECORD_BATCH_HEADER_SIZE..],
            &initial[RECORD_BATCH_HEADER_SIZE..]
        );
        let log = LogRecordBatch::new(retry);
        log.ensure_valid()?;
        assert_eq!((log.writer_id(), log.batch_sequence()), (42, 17));
        Ok(())
    }

    #[test]
    fn kv_record_count_reflects_appended_records() {
        use crate::client::WriteRecord;
        use crate::metadata::KvFormat;

        let table_path = TablePath::new("db".to_string(), "tbl".to_string());
        let table_info = Arc::new(build_table_info(table_path.clone(), 1, 1));
        let physical_path = Arc::new(PhysicalTablePath::of(Arc::new(table_path)));

        let mut batch = WriteBatch::Kv(KvWriteBatch::new(
            1,
            Arc::clone(&physical_path),
            1,
            1,
            64 * 1024,
            KvFormat::COMPACTED,
            None,
            0,
        ));

        assert_eq!(batch.record_count(), 0);
        for _ in 0..3 {
            let record = WriteRecord::for_upsert(
                Arc::clone(&table_info),
                Arc::clone(&physical_path),
                1,
                Bytes::from(vec![1_u8, 2_u8, 3_u8]),
                None,
                WriteFormat::CompactedKv,
                None,
                Some(RowBytes::Owned(Bytes::from(vec![1_u8, 2_u8, 3_u8]))),
            );
            batch.try_append(&record).unwrap();
        }
        assert_eq!(batch.record_count(), 3);
    }

    #[test]
    fn test_arrow_log_write_batch_estimated_size() {
        use crate::client::WriteRecord;
        use crate::metadata::{DataField, DataTypes, RowType};
        use crate::row::GenericRow;
        use arrow::array::{Int32Array, RecordBatch, StringArray};
        use std::sync::Arc;

        let row_type = RowType::new(vec![
            DataField::new("id".to_string(), DataTypes::int(), None),
            DataField::new("name".to_string(), DataTypes::string(), None),
        ]);
        let table_path = TablePath::new("db".to_string(), "tbl".to_string());
        let table_info = Arc::new(build_table_info(table_path.clone(), 1, 1));
        let physical_table_path = Arc::new(PhysicalTablePath::of(Arc::new(table_path)));

        // Test 1: RowAppendRecordBatchBuilder (to_append_record_batch=false)
        {
            let mut batch = ArrowLogWriteBatch::new(
                1,
                Arc::clone(&physical_table_path),
                1,
                uncompressed_config(&row_type, 2 * 1024 * 1024),
                0,
                false,
            )
            .unwrap();

            // Append rows
            for _ in 0..200 {
                let mut row = GenericRow::new(2);
                row.set_field(0, 1_i32);
                row.set_field(1, "hello");
                let record = WriteRecord::for_append(
                    Arc::clone(&table_info),
                    Arc::clone(&physical_table_path),
                    1,
                    &row,
                );
                batch.try_append(&record).unwrap();
            }

            let estimated_size = batch.estimated_size_in_bytes();
            assert!(estimated_size > 0);

            let built_data = batch.build().unwrap();
            let actual_size = built_data.len();

            let diff = actual_size.abs_diff(estimated_size);
            let threshold = actual_size / 10; // 10% tolerance
            assert!(
                diff <= threshold,
                "RowAppend: estimated_size {estimated_size} and actual_size {actual_size} differ by more than 10%"
            );
        }

        // Test 2: PrebuiltRecordBatchBuilder (to_append_record_batch=true)
        {
            let mut batch = ArrowLogWriteBatch::new(
                1,
                physical_table_path.clone(),
                1,
                uncompressed_config(&row_type, 2 * 1024 * 1024),
                0,
                true,
            )
            .unwrap();

            // Create a pre-built RecordBatch
            let schema = crate::record::to_arrow_schema(&row_type).unwrap();
            let ids: Vec<i32> = (0..200).collect();
            let names: Vec<&str> = (0..200).map(|_| "hello").collect();
            let record_batch = RecordBatch::try_new(
                schema,
                vec![
                    Arc::new(Int32Array::from(ids)),
                    Arc::new(StringArray::from(names)),
                ],
            )
            .unwrap();

            let record = WriteRecord::for_append_record_batch(
                Arc::clone(&table_info),
                Arc::clone(&physical_table_path),
                1,
                record_batch,
            );
            batch.try_append(&record).unwrap();

            let estimated_size = batch.estimated_size_in_bytes();
            assert!(estimated_size > 0);

            let built_data = batch.build().unwrap();
            let actual_size = built_data.len();

            let diff = actual_size.abs_diff(estimated_size);
            let threshold = actual_size / 10; // 10% tolerance
            assert!(
                diff <= threshold,
                "Prebuilt: estimated_size {estimated_size} and actual_size {actual_size} differ by more than 10%"
            );
        }
    }

    #[test]
    fn test_kv_write_batch_estimated_size() {
        use crate::metadata::KvFormat;

        let table_path = TablePath::new("db".to_string(), "tbl".to_string());
        let table_info = Arc::new(build_table_info(table_path.clone(), 1, 1));
        let physical_path = Arc::new(PhysicalTablePath::of(Arc::new(table_path)));

        let mut batch = KvWriteBatch::new(
            1,
            Arc::clone(&physical_path),
            1,
            1,
            256,
            KvFormat::COMPACTED,
            None,
            0,
        );

        for _ in 0..200 {
            let record = WriteRecord::for_upsert(
                Arc::clone(&table_info),
                Arc::clone(&physical_path),
                1,
                Bytes::from(vec![1_u8, 2_u8, 3_u8]),
                None,
                WriteFormat::CompactedKv,
                None,
                Some(RowBytes::Owned(Bytes::from(vec![1_u8, 2_u8, 3_u8]))),
            );
            batch.try_append(&record).unwrap();
        }

        let estimated_size = batch.estimated_size_in_bytes();
        let actual_size = batch.build().unwrap().len();

        assert_eq!(
            actual_size, estimated_size,
            "estimated size {estimated_size} is not equal to actual size"
        );
    }

    /// Verifies byte-size-based fullness:
    /// 1. Actual built size stays within the configured limit (no compression).
    /// 2. Old 256-record cap is gone — large batches accept >256 small rows.
    /// 3. Compression feedback loop: shared estimator updates after build(),
    ///    second batch with same estimator accepts more records.
    #[test]
    fn test_arrow_batch_byte_size_fullness() {
        use crate::client::WriteRecord;
        use crate::compression::{
            ArrowCompressionInfo, ArrowCompressionRatioEstimator, ArrowCompressionType,
        };
        use crate::metadata::{DataField, DataTypes, RowType};
        use crate::row::GenericRow;
        use std::sync::Arc;

        let row_type = RowType::new(vec![
            DataField::new("id".to_string(), DataTypes::int(), None),
            DataField::new("name".to_string(), DataTypes::string(), None),
        ]);
        let table_path = TablePath::new("db".to_string(), "tbl".to_string());
        let table_info = Arc::new(build_table_info(table_path.clone(), 1, 1));
        let physical_table_path = Arc::new(PhysicalTablePath::of(Arc::new(table_path)));

        // --- Part 1: actual built size stays within limit (uncompressed) ---
        let write_limit: usize = 16 * 1024;
        let mut batch = ArrowLogWriteBatch::new(
            1,
            Arc::clone(&physical_table_path),
            1,
            uncompressed_config(&row_type, write_limit),
            0,
            false,
        )
        .unwrap();

        let mut appended = 0;
        for i in 0..100_000 {
            let mut row = GenericRow::new(2);
            row.set_field(0, i);
            row.set_field(1, "hello_world");
            let record = WriteRecord::for_append(
                Arc::clone(&table_info),
                Arc::clone(&physical_table_path),
                1,
                &row,
            );
            match batch.try_append(&record).unwrap() {
                Some(_) => appended += 1,
                None => break,
            }
        }

        assert!(
            appended > 0 && appended < 100_000,
            "batch should have filled, appended: {appended}"
        );
        let built = batch.build().unwrap();
        assert!(
            built.len() <= write_limit * 120 / 100,
            "actual size {} exceeds write_limit {write_limit} by more than 20%",
            built.len()
        );

        // --- Part 2: old 256-record cap is gone ---
        let row_type_small = RowType::new(vec![DataField::new(
            "id".to_string(),
            DataTypes::int(),
            None,
        )]);
        let mut batch = ArrowLogWriteBatch::new(
            2,
            Arc::clone(&physical_table_path),
            1,
            uncompressed_config(&row_type_small, 2 * 1024 * 1024),
            0,
            false,
        )
        .unwrap();

        let mut appended = 0;
        for i in 0..1000 {
            let mut row = GenericRow::new(1);
            row.set_field(0, i);
            let record = WriteRecord::for_append(
                Arc::clone(&table_info),
                Arc::clone(&physical_table_path),
                1,
                &row,
            );
            match batch.try_append(&record).unwrap() {
                Some(_) => appended += 1,
                None => break,
            }
        }
        assert_eq!(appended, 1000, "2MB batch should fit 1000 tiny rows");

        // --- Part 3: compression feedback loop ---
        let estimator = Arc::new(ArrowCompressionRatioEstimator::default());
        assert_eq!(estimator.estimation(), 1.0);

        let write_limit = 64 * 1024;
        let compression = ArrowCompressionInfo {
            compression_type: ArrowCompressionType::Zstd,
            compression_level: 3,
        };

        // First batch: fill and build with ZSTD.
        let mut batch1 = ArrowLogWriteBatch::new(
            3,
            Arc::clone(&physical_table_path),
            1,
            ArrowBatchConfig {
                schema_id: 1,
                row_type: row_type.clone(),
                stats_index_mapping: None,
                compression: compression.clone(),
                write_limit,
                compression_ratio_estimator: Arc::clone(&estimator),
            },
            0,
            false,
        )
        .unwrap();

        for i in 0..500 {
            let mut row = GenericRow::new(2);
            row.set_field(0, i);
            row.set_field(1, "aaaaaaaaaaaaaaaa");
            let record = WriteRecord::for_append(
                Arc::clone(&table_info),
                Arc::clone(&physical_table_path),
                1,
                &row,
            );
            if batch1.try_append(&record).unwrap().is_none() {
                break;
            }
        }
        batch1.build().unwrap();

        // Estimator should have decreased (ZSTD compresses repeated data well).
        assert!(
            estimator.estimation() < 1.0,
            "ratio should decrease after compressed build, got: {}",
            estimator.estimation()
        );

        // Second batch: same estimator → knows data compresses well → accepts more rows.
        let mut batch2 = ArrowLogWriteBatch::new(
            4,
            Arc::clone(&physical_table_path),
            1,
            ArrowBatchConfig {
                schema_id: 1,
                row_type: row_type.clone(),
                stats_index_mapping: None,
                compression,
                write_limit,
                compression_ratio_estimator: Arc::clone(&estimator),
            },
            0,
            false,
        )
        .unwrap();

        let mut appended2 = 0;
        for i in 0..10_000 {
            let mut row = GenericRow::new(2);
            row.set_field(0, i);
            row.set_field(1, "aaaaaaaaaaaaaaaa");
            let record = WriteRecord::for_append(
                Arc::clone(&table_info),
                Arc::clone(&physical_table_path),
                1,
                &row,
            );
            match batch2.try_append(&record).unwrap() {
                Some(_) => appended2 += 1,
                None => break,
            }
        }
        assert!(
            appended2 > 500,
            "second batch should accept more records with updated ratio, got: {appended2}"
        );
    }
}
