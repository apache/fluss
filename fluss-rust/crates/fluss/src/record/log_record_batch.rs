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

//! Fluss' log record batch wire format, mirroring Java's
//! `LogRecordBatchFormat` / `DefaultLogRecordBatch`.
//!
//! A batch on the wire is `[header][statistics (V1+)][change types][records
//! data]`, where the records data is an Arrow IPC payload that is encoded and
//! decoded in [`super::arrow`]. The versions here (`LOG_MAGIC_VALUE_*`) are
//! versions of this Fluss framing and are unrelated to the Arrow IPC format
//! version.

use crate::error::{Error, Result};
use crate::record::arrow::{ArrowLogRecordIterator, IpcData, ReadContext};
use crate::record::{ChangeType, ScanRecord};
use arrow::array::RecordBatch;
use byteorder::{ByteOrder, LittleEndian};
use bytes::{Bytes, BytesMut};
use crc32c::crc32c;
use parking_lot::Mutex;
use std::fs::File;
use std::io::{Read, Seek, SeekFrom};
use std::path::PathBuf;
use std::sync::Arc;

/// const for record batch
pub const BASE_OFFSET_LENGTH: usize = 8;
pub const LENGTH_LENGTH: usize = 4;
pub const MAGIC_LENGTH: usize = 1;
pub const COMMIT_TIMESTAMP_LENGTH: usize = 8;
pub const CRC_LENGTH: usize = 4;
pub const SCHEMA_ID_LENGTH: usize = 2;
pub const ATTRIBUTE_LENGTH: usize = 1;
pub const LAST_OFFSET_DELTA_LENGTH: usize = 4;
pub const WRITE_CLIENT_ID_LENGTH: usize = 8;
pub const BATCH_SEQUENCE_LENGTH: usize = 4;
pub const RECORDS_COUNT_LENGTH: usize = 4;

pub const BASE_OFFSET_OFFSET: usize = 0;
pub const LENGTH_OFFSET: usize = BASE_OFFSET_OFFSET + BASE_OFFSET_LENGTH;
pub const MAGIC_OFFSET: usize = LENGTH_OFFSET + LENGTH_LENGTH;
pub const COMMIT_TIMESTAMP_OFFSET: usize = MAGIC_OFFSET + MAGIC_LENGTH;
pub const CRC_OFFSET: usize = COMMIT_TIMESTAMP_OFFSET + COMMIT_TIMESTAMP_LENGTH;
pub const SCHEMA_ID_OFFSET: usize = CRC_OFFSET + CRC_LENGTH;
pub const ATTRIBUTES_OFFSET: usize = SCHEMA_ID_OFFSET + SCHEMA_ID_LENGTH;
pub const LAST_OFFSET_DELTA_OFFSET: usize = ATTRIBUTES_OFFSET + ATTRIBUTE_LENGTH;
pub const WRITE_CLIENT_ID_OFFSET: usize = LAST_OFFSET_DELTA_OFFSET + LAST_OFFSET_DELTA_LENGTH;
pub const BATCH_SEQUENCE_OFFSET: usize = WRITE_CLIENT_ID_OFFSET + WRITE_CLIENT_ID_LENGTH;
pub const RECORDS_COUNT_OFFSET: usize = BATCH_SEQUENCE_OFFSET + BATCH_SEQUENCE_LENGTH;
pub const RECORDS_OFFSET: usize = RECORDS_COUNT_OFFSET + RECORDS_COUNT_LENGTH;

pub const RECORD_BATCH_HEADER_SIZE: usize = RECORDS_OFFSET;
pub const LOG_OVERHEAD: usize = LENGTH_OFFSET + LENGTH_LENGTH;

pub const STATISTICS_LENGTH_LENGTH: usize = 4;
/// V1 keeps the whole V0 header layout and appends a statistics length field,
/// so every offset up to the records count is shared between the two versions.
pub const V1_STATISTICS_LENGTH_OFFSET: usize = RECORDS_COUNT_OFFSET + RECORDS_COUNT_LENGTH;
pub const V1_STATISTICS_DATA_OFFSET: usize = V1_STATISTICS_LENGTH_OFFSET + STATISTICS_LENGTH_LENGTH;
pub const V1_RECORD_BATCH_HEADER_SIZE: usize = V1_STATISTICS_DATA_OFFSET;

pub const LEADER_EPOCH_LENGTH: usize = 4;
/// Leader epoch reported for batches whose magic predates V2, mirroring Java's
/// `LogRecordBatchFormat.NO_LEADER_EPOCH`.
pub const NO_LEADER_EPOCH: i32 = -1;

/// V2 inserts a leader epoch between the commit timestamp and the CRC, so every
/// field from the CRC onward sits [`LEADER_EPOCH_LENGTH`] bytes after its V1
/// position; the statistics section and records data layout match V1.
pub const V2_LEADER_EPOCH_OFFSET: usize = COMMIT_TIMESTAMP_OFFSET + COMMIT_TIMESTAMP_LENGTH;
pub const V2_STATISTICS_LENGTH_OFFSET: usize = V1_STATISTICS_LENGTH_OFFSET + LEADER_EPOCH_LENGTH;
pub const V2_STATISTICS_DATA_OFFSET: usize = V2_STATISTICS_LENGTH_OFFSET + STATISTICS_LENGTH_LENGTH;
pub const V2_RECORD_BATCH_HEADER_SIZE: usize = V2_STATISTICS_DATA_OFFSET;

/// Bit 0 of the attributes byte. When set, the batch is append-only and carries
/// no change-type vector; when clear, a `record_count`-byte change-type vector
/// precedes the Arrow IPC payload (the changelog of a primary-key table). Shares
/// the wire layout of the Java client's `DefaultLogRecordBatch`.
pub const APPEND_ONLY_FLAG_MASK: u8 = 0x01;

/// Maximum batch size matches Java's Integer.MAX_VALUE limit.
/// Java uses int type for batch size, so max value is 2^31 - 1 = 2,147,483,647 bytes (~2GB).
/// This is the implicit limit in FileLogRecords.java and other Java components.
pub const MAX_BATCH_SIZE: usize = i32::MAX as usize; // 2,147,483,647 bytes (~2GB)

/// const for record
/// The "magic" values.
#[derive(Debug, Clone, Copy)]
pub enum LogMagicValue {
    V0 = 0,
    /// V1 places a statistics section between the fixed header and the records
    /// so the server can prune whole batches against a pushed-down filter.
    V1 = 1,
    /// V2 adds a leader epoch field to the header.
    V2 = 2,
}

pub const LOG_MAGIC_VALUE_V0: u8 = LogMagicValue::V0 as u8;
pub const LOG_MAGIC_VALUE_V1: u8 = LogMagicValue::V1 as u8;
pub const LOG_MAGIC_VALUE_V2: u8 = LogMagicValue::V2 as u8;

/// Fixed header size for the given magic, mirroring Java's
/// `LogRecordBatchFormat.recordBatchHeaderSize`.
pub fn record_batch_header_size(magic: u8) -> Result<usize> {
    match magic {
        LOG_MAGIC_VALUE_V0 => Ok(RECORD_BATCH_HEADER_SIZE),
        LOG_MAGIC_VALUE_V1 => Ok(V1_RECORD_BATCH_HEADER_SIZE),
        LOG_MAGIC_VALUE_V2 => Ok(V2_RECORD_BATCH_HEADER_SIZE),
        _ => Err(Error::UnexpectedError {
            message: format!("Unsupported magic value {magic}"),
            source: None,
        }),
    }
}

/// V2 inserts the leader epoch before the CRC, shifting all subsequent header fields.
fn header_field_shift(magic: u8) -> usize {
    if magic >= LOG_MAGIC_VALUE_V2 {
        LEADER_EPOCH_LENGTH
    } else {
        0
    }
}

fn read_schema_id(header: &[u8]) -> i16 {
    let offset = SCHEMA_ID_OFFSET + header_field_shift(header[MAGIC_OFFSET]);
    LittleEndian::read_i16(&header[offset..])
}

fn checked_header_size(data: &[u8]) -> Result<usize> {
    if data.len() <= MAGIC_OFFSET {
        return Err(Error::UnexpectedError {
            message: format!(
                "Corrupt log record batch: data length {} does not reach the magic byte",
                data.len()
            ),
            source: None,
        });
    }
    let magic = data[MAGIC_OFFSET];
    let header_size = record_batch_header_size(magic)?;
    if data.len() < header_size {
        return Err(Error::UnexpectedError {
            message: format!(
                "Corrupt log record batch: data length {} is less than the V{magic} header size {header_size}",
                data.len()
            ),
            source: None,
        });
    }
    Ok(header_size)
}

/// CRC32C covers everything from the schema ID through the end of the batch.
pub(super) fn write_batch_crc(data: &mut [u8]) {
    let shift = header_field_shift(data[MAGIC_OFFSET]);
    let crc = crc32c(&data[SCHEMA_ID_OFFSET + shift..]);
    LittleEndian::write_u32(&mut data[CRC_OFFSET + shift..], crc);
}

/// Updates a serialized batch for a retry, preserving the statistics and Arrow payload.
pub(super) fn rewrite_log_batch_writer_state(
    bytes: &mut Bytes,
    writer_id: i64,
    batch_sequence: i32,
) -> Result<()> {
    checked_header_size(bytes)?;
    let shift = header_field_shift(bytes[MAGIC_OFFSET]);

    // BytesMut reuses the allocation unless an earlier request still shares it.
    let mut buffer = BytesMut::from(std::mem::take(bytes));
    LittleEndian::write_i64(&mut buffer[WRITE_CLIENT_ID_OFFSET + shift..], writer_id);
    LittleEndian::write_i32(&mut buffer[BATCH_SEQUENCE_OFFSET + shift..], batch_sequence);
    write_batch_crc(&mut buffer);
    *bytes = buffer.freeze();
    Ok(())
}

/// Safely convert batch size from i32 to usize with validation.
///
/// Validates that:
/// - batch_size_bytes is non-negative
/// - batch_size_bytes + LOG_OVERHEAD doesn't overflow
/// - Result is within reasonable bounds
fn validate_batch_size(batch_size_bytes: i32) -> Result<usize> {
    // Check for negative size (corrupted data)
    if batch_size_bytes < 0 {
        return Err(Error::UnexpectedError {
            message: format!("Invalid negative batch size: {batch_size_bytes}"),
            source: None,
        });
    }

    let batch_size_u = batch_size_bytes as usize;

    // Check for overflow when adding LOG_OVERHEAD
    let total_size =
        batch_size_u
            .checked_add(LOG_OVERHEAD)
            .ok_or_else(|| Error::UnexpectedError {
                message: format!(
                    "Batch size {batch_size_u} + LOG_OVERHEAD {LOG_OVERHEAD} would overflow"
                ),
                source: None,
            })?;

    // Sanity check: reject unreasonably large batches
    if total_size > MAX_BATCH_SIZE {
        return Err(Error::UnexpectedError {
            message: format!(
                "Batch size {total_size} exceeds maximum allowed size {MAX_BATCH_SIZE}"
            ),
            source: None,
        });
    }

    Ok(total_size)
}

#[allow(
    dead_code,
    reason = "mirrors Java's LogRecordBatchFormat default magic"
)]
pub const CURRENT_LOG_MAGIC_VALUE: u8 = LOG_MAGIC_VALUE_V0;

/// Value used if writer ID is not available or non-idempotent.
pub const NO_WRITER_ID: i64 = -1;

/// Value used if batch sequence is not available.
pub const NO_BATCH_SEQUENCE: i32 = -1;

/// In-memory log record source.
/// Used for local tablet server fetches (existing path).
struct MemorySource {
    data: Bytes,
}

impl MemorySource {
    fn new(data: Vec<u8>) -> Self {
        Self {
            data: Bytes::from(data),
        }
    }

    fn read_batch_header(&mut self, pos: usize) -> Result<(i64, usize)> {
        if pos + LOG_OVERHEAD > self.data.len() {
            return Err(Error::UnexpectedError {
                message: format!(
                    "Position {} + LOG_OVERHEAD {} exceeds data size {}",
                    pos,
                    LOG_OVERHEAD,
                    self.data.len()
                ),
                source: None,
            });
        }

        let base_offset = LittleEndian::read_i64(&self.data[pos + BASE_OFFSET_OFFSET..]);
        let batch_size_bytes = LittleEndian::read_i32(&self.data[pos + LENGTH_OFFSET..]);

        // Validate batch size to prevent integer overflow and corruption
        let batch_size = validate_batch_size(batch_size_bytes)?;

        Ok((base_offset, batch_size))
    }

    fn read_batch_data(&mut self, pos: usize, size: usize) -> Result<Bytes> {
        if pos + size > self.data.len() {
            return Err(Error::UnexpectedError {
                message: format!(
                    "Read beyond data size: {} + {} > {}",
                    pos,
                    size,
                    self.data.len()
                ),
                source: None,
            });
        }
        // Zero-copy slice (Bytes is Arc-based)
        Ok(self.data.slice(pos..pos + size))
    }

    fn total_size(&self) -> usize {
        self.data.len()
    }
}

/// RAII guard that deletes a file when dropped.
/// Used to ensure file deletion happens AFTER the file handle is closed.
struct FileCleanupGuard {
    file_path: PathBuf,
}

impl Drop for FileCleanupGuard {
    fn drop(&mut self) {
        // File handle is already closed (this guard drops after the file field)
        if let Err(e) = std::fs::remove_file(&self.file_path) {
            log::warn!(
                "Failed to delete remote log file {}: {}",
                self.file_path.display(),
                e
            );
        } else {
            log::debug!("Deleted remote log file: {}", self.file_path.display());
        }
    }
}

/// File-backed log record source.
/// Used for remote log segments downloaded to local disk.
/// Streams data on-demand instead of loading entire file into memory.
///
/// Uses seek + read_exact for cross-platform compatibility.
/// Access pattern is sequential iteration (single consumer).
struct FileSource {
    file: File,
    file_size: usize,
    base_offset: usize,
    _cleanup: Option<FileCleanupGuard>, // Drops AFTER file (field order matters!)
    #[cfg(test)]
    bytes_read: Arc<std::sync::atomic::AtomicUsize>,
    #[cfg(test)]
    read_calls: usize,
}

impl FileSource {
    /// Create a new FileSource.
    ///
    /// The file at `file_path` will be deleted when this FileSource is dropped.
    fn new(file: File, base_offset: usize, file_path: PathBuf) -> Result<Self> {
        let file_size = file.metadata()?.len() as usize;

        // Validate base_offset to prevent underflow in total_size()
        if base_offset > file_size {
            return Err(Error::UnexpectedError {
                message: format!("base_offset ({base_offset}) exceeds file_size ({file_size})"),
                source: None,
            });
        }

        Ok(Self {
            file,
            file_size,
            base_offset,
            _cleanup: Some(FileCleanupGuard { file_path }),
            #[cfg(test)]
            bytes_read: Arc::default(),
            #[cfg(test)]
            read_calls: 0,
        })
    }

    /// Read data at a specific position using seek + read_exact.
    /// This is cross-platform and adequate for sequential access patterns.
    fn read_at(&mut self, pos: u64, buf: &mut [u8]) -> Result<()> {
        self.file.seek(SeekFrom::Start(pos))?;
        self.file.read_exact(buf)?;
        #[cfg(test)]
        {
            self.read_calls += 1;
            self.bytes_read
                .fetch_add(buf.len(), std::sync::atomic::Ordering::Relaxed);
        }
        Ok(())
    }

    fn read_batch_header(&mut self, pos: usize) -> Result<(i64, usize)> {
        let actual_pos = self.base_offset + pos;
        if actual_pos + LOG_OVERHEAD > self.file_size {
            return Err(Error::UnexpectedError {
                message: format!(
                    "Position {} exceeds file size {}",
                    actual_pos, self.file_size
                ),
                source: None,
            });
        }

        // Read only the header to extract base_offset and batch_size
        let mut header_buf = [0u8; LOG_OVERHEAD];
        self.read_at(actual_pos as u64, &mut header_buf)?;

        let base_offset = LittleEndian::read_i64(&header_buf[BASE_OFFSET_OFFSET..]);
        let batch_size_bytes = LittleEndian::read_i32(&header_buf[LENGTH_OFFSET..]);

        // Validate batch size to prevent integer overflow and corruption
        let batch_size = validate_batch_size(batch_size_bytes)?;

        Ok((base_offset, batch_size))
    }

    fn read_batch_data(&mut self, pos: usize, size: usize) -> Result<Bytes> {
        let actual_pos = self.base_offset + pos;
        if actual_pos + size > self.file_size {
            return Err(Error::UnexpectedError {
                message: format!(
                    "Read beyond file size: {} + {} > {}",
                    actual_pos, size, self.file_size
                ),
                source: None,
            });
        }

        let mut batch_buf = vec![0u8; size];
        self.read_at(actual_pos as u64, &mut batch_buf)?;

        Ok(Bytes::from(batch_buf))
    }

    fn total_size(&self) -> usize {
        self.file_size - self.base_offset
    }
}

/// Enum for different log record sources.
enum LogRecordsSource {
    Memory(MemorySource),
    File(Arc<Mutex<FileSource>>),
}

impl LogRecordsSource {
    fn read_batch_header(&mut self, pos: usize) -> Result<(i64, usize)> {
        match self {
            Self::Memory(s) => s.read_batch_header(pos),
            Self::File(s) => s.lock().read_batch_header(pos),
        }
    }

    fn read_batch_data(&mut self, pos: usize, size: usize) -> Result<Bytes> {
        match self {
            Self::Memory(s) => s.read_batch_data(pos, size),
            Self::File(s) => s.lock().read_batch_data(pos, size),
        }
    }

    fn total_size(&self) -> usize {
        match self {
            Self::Memory(s) => s.total_size(),
            Self::File(s) => s.lock().total_size(),
        }
    }
}

// For small batches, one contiguous read is cheaper than seeking to individual buffers.
const MIN_BATCH_SIZE_FOR_SELECTIVE_READ: usize = 64 * 1024;

pub struct LogRecordsBatches {
    source: LogRecordsSource,
    current_pos: usize,
    remaining_bytes: usize,
}

impl LogRecordsBatches {
    /// Create from in-memory Vec (existing path - backward compatible).
    pub fn new(data: Vec<u8>) -> Self {
        let source = LogRecordsSource::Memory(MemorySource::new(data));
        let remaining_bytes = source.total_size();
        Self {
            source,
            current_pos: 0,
            remaining_bytes,
        }
    }

    /// Create from file.
    /// Enables streaming without loading entire file into memory.
    ///
    /// The file at `file_path` will be deleted when dropped.
    /// This ensures the file is closed before deletion.
    pub fn from_file(file: File, base_offset: usize, file_path: PathBuf) -> Result<Self> {
        let source = FileSource::new(file, base_offset, file_path)?;
        let remaining_bytes = source.total_size();
        Ok(Self {
            source: LogRecordsSource::File(Arc::new(Mutex::new(source))),
            current_pos: 0,
            remaining_bytes,
        })
    }

    /// Reads the next batch's base offset without advancing the iterator or reading the full batch.
    pub(crate) fn peek_next_batch_base_offset(&mut self) -> Result<Option<i64>> {
        let Some(batch_size) = self.next_batch_size()? else {
            return Ok(None);
        };
        let prefix = self.source.read_batch_data(
            self.current_pos,
            batch_size.min(V2_RECORD_BATCH_HEADER_SIZE),
        )?;
        let header = LogRecordBatch::new(prefix);
        header.ensure_header_complete()?;
        Ok(Some(header.base_log_offset()))
    }

    #[cfg(test)]
    pub(crate) fn file_read_calls(&self) -> usize {
        let LogRecordsSource::File(source) = &self.source else {
            panic!("expected file source")
        };
        source.lock().read_calls
    }

    #[cfg(test)]
    pub(crate) fn file_bytes_read(&self) -> Arc<std::sync::atomic::AtomicUsize> {
        let LogRecordsSource::File(source) = &self.source else {
            panic!("expected file source")
        };
        Arc::clone(&source.lock().bytes_read)
    }

    /// Defer large file reads only for schemas that may need a subset of the buffers.
    pub(crate) fn next_for_scan(
        &mut self,
        check_crc: bool,
        may_prune: impl FnOnce(i16) -> bool,
    ) -> Option<Result<LogRecordBatch>> {
        let LogRecordsSource::File(source) = &self.source else {
            return self.next();
        };
        if check_crc {
            return self.next();
        }
        if self.remaining_bytes < LOG_OVERHEAD {
            return None;
        }

        let read = || -> Result<Option<(usize, LogRecordBatch)>> {
            let mut file = source.lock();
            // The smallest fixed header contains the batch length and schema ID for all magics.
            let prefix_len = self.remaining_bytes.min(RECORD_BATCH_HEADER_SIZE);
            let mut header = [0; V2_RECORD_BATCH_HEADER_SIZE];
            let start = file.base_offset + self.current_pos;
            file.read_at(start as u64, &mut header[..prefix_len])?;
            let size = validate_batch_size(LittleEndian::read_i32(&header[LENGTH_OFFSET..]))?;
            if size > self.remaining_bytes {
                return Ok(None);
            }
            if size >= MIN_BATCH_SIZE_FOR_SELECTIVE_READ {
                let Ok(header_size) = record_batch_header_size(header[MAGIC_OFFSET]) else {
                    // The scanner reports unsupported magic with the batch's offset.
                    let batch = LogRecordBatch::new(Bytes::copy_from_slice(&header[..prefix_len]));
                    return Ok(Some((size, batch)));
                };
                if may_prune(read_schema_id(&header[..prefix_len])) {
                    if header_size > prefix_len {
                        file.read_at(
                            (start + prefix_len) as u64,
                            &mut header[prefix_len..header_size],
                        )?;
                    }
                    let batch = LogRecordBatch {
                        data: Bytes::copy_from_slice(&header[..header_size]),
                        file: Some(FileBatch {
                            source: Arc::clone(source),
                            position: self.current_pos,
                            size,
                        }),
                    };
                    return Ok(Some((size, batch)));
                }
            }
            let data = file.read_batch_data(self.current_pos, size)?;
            Ok(Some((size, LogRecordBatch::new(data))))
        };
        Some(read().transpose()?.map(|(size, batch)| {
            self.current_pos += size;
            self.remaining_bytes -= size;
            batch
        }))
    }

    /// Try to get the size of the next batch.
    fn next_batch_size(&mut self) -> Result<Option<usize>> {
        if self.remaining_bytes < LOG_OVERHEAD {
            return Ok(None);
        }

        // Read only header to get size
        match self.source.read_batch_header(self.current_pos) {
            Ok((_base_offset, batch_size)) => {
                if batch_size > self.remaining_bytes {
                    Ok(None)
                } else {
                    Ok(Some(batch_size))
                }
            }
            Err(e) => Err(e),
        }
    }
}

impl Iterator for LogRecordsBatches {
    type Item = Result<LogRecordBatch>;

    fn next(&mut self) -> Option<Self::Item> {
        match self.next_batch_size() {
            Ok(Some(batch_size)) => {
                // Read full batch data on-demand
                match self.source.read_batch_data(self.current_pos, batch_size) {
                    Ok(data) => {
                        let record_batch = LogRecordBatch::new(data);
                        self.current_pos += batch_size;
                        self.remaining_bytes -= batch_size;
                        Some(Ok(record_batch))
                    }
                    Err(e) => Some(Err(e)),
                }
            }
            Ok(None) => None,
            Err(e) => Some(Err(e)),
        }
    }
}

struct FileBatch {
    source: Arc<Mutex<FileSource>>,
    position: usize,
    size: usize,
}

pub struct LogRecordBatch {
    // File-backed batches retain only the fixed header until decoded.
    data: Bytes,
    file: Option<FileBatch>,
}

#[allow(dead_code)]
impl LogRecordBatch {
    pub fn new(data: Bytes) -> Self {
        LogRecordBatch { data, file: None }
    }

    pub fn magic(&self) -> u8 {
        self.data[MAGIC_OFFSET]
    }

    fn header_field_shift(&self) -> usize {
        header_field_shift(self.magic())
    }

    pub fn commit_timestamp(&self) -> i64 {
        let offset = COMMIT_TIMESTAMP_OFFSET;
        LittleEndian::read_i64(&self.data[offset..offset + COMMIT_TIMESTAMP_LENGTH])
    }

    /// The leader epoch field of a V2 batch, or [`NO_LEADER_EPOCH`] for
    /// magics before V2.
    pub fn leader_epoch(&self) -> i32 {
        if self.magic() < LOG_MAGIC_VALUE_V2 {
            return NO_LEADER_EPOCH;
        }
        let offset = V2_LEADER_EPOCH_OFFSET;
        LittleEndian::read_i32(&self.data[offset..offset + LEADER_EPOCH_LENGTH])
    }

    pub fn writer_id(&self) -> i64 {
        let offset = WRITE_CLIENT_ID_OFFSET + self.header_field_shift();
        LittleEndian::read_i64(&self.data[offset..offset + WRITE_CLIENT_ID_LENGTH])
    }

    pub fn batch_sequence(&self) -> i32 {
        let offset = BATCH_SEQUENCE_OFFSET + self.header_field_shift();
        LittleEndian::read_i32(&self.data[offset..offset + BATCH_SEQUENCE_LENGTH])
    }

    /// Fails when the batch is shorter than its header or its CRC doesn't match its
    /// content, like Java `DefaultLogRecordBatch.ensureValid`.
    pub fn ensure_valid(&self) -> Result<()> {
        if let Some(file) = &self.file {
            let data = file
                .source
                .lock()
                .read_batch_data(file.position, file.size)?;
            return Self::new(data).ensure_valid();
        }
        let header_size = self.ensure_header_complete()?;
        let size_in_bytes = self.size_in_bytes();
        if size_in_bytes < header_size {
            return Err(Error::corrupt_message(format!(
                "Record batch is corrupt (the size {size_in_bytes} is smaller than the minimum allowed overhead {header_size})"
            )));
        }
        let stored = self.checksum();
        let computed = self.compute_checksum();
        if stored != computed {
            return Err(Error::corrupt_message(format!(
                "Record batch is corrupt (stored crc = {stored}, computed crc = {computed})"
            )));
        }
        Ok(())
    }

    pub fn is_valid(&self) -> bool {
        self.ensure_valid().is_ok()
    }

    /// Rejects unsupported magic versions and batches shorter than their
    /// magic's fixed header, so the fixed-offset accessors cannot slice past
    /// the buffer. Mirrors the guard in Java's `DefaultLogRecordBatch`.
    pub(crate) fn ensure_header_complete(&self) -> Result<usize> {
        checked_header_size(&self.data)
    }

    fn compute_checksum(&self) -> u32 {
        let start = SCHEMA_ID_OFFSET + self.header_field_shift();
        crc32c(&self.data[start..])
    }

    fn attributes(&self) -> u8 {
        self.data[ATTRIBUTES_OFFSET + self.header_field_shift()]
    }

    /// Whether this batch is append-only (see [`APPEND_ONLY_FLAG_MASK`]).
    fn is_append_only(&self) -> bool {
        self.attributes() & APPEND_ONLY_FLAG_MASK != 0
    }

    pub fn next_log_offset(&self) -> i64 {
        self.last_log_offset() + 1
    }

    /// Computes the next offset without overflow. Requires a complete batch header.
    pub(crate) fn checked_next_log_offset(&self) -> Option<i64> {
        let base_offset = self.base_log_offset();
        let delta = self.last_offset_delta();
        if base_offset < 0 || delta < 0 {
            return None;
        }
        base_offset.checked_add(i64::from(delta) + 1)
    }

    pub fn checksum(&self) -> u32 {
        let offset = CRC_OFFSET + self.header_field_shift();
        LittleEndian::read_u32(&self.data[offset..offset + CRC_LENGTH])
    }

    pub fn schema_id(&self) -> i16 {
        read_schema_id(&self.data)
    }

    pub fn base_log_offset(&self) -> i64 {
        let offset = BASE_OFFSET_OFFSET;
        LittleEndian::read_i64(&self.data[offset..offset + BASE_OFFSET_LENGTH])
    }

    pub fn last_log_offset(&self) -> i64 {
        self.base_log_offset() + self.last_offset_delta() as i64
    }

    fn last_offset_delta(&self) -> i32 {
        let offset = LAST_OFFSET_DELTA_OFFSET + self.header_field_shift();
        LittleEndian::read_i32(&self.data[offset..offset + LAST_OFFSET_DELTA_LENGTH])
    }

    pub fn size_in_bytes(&self) -> usize {
        let offset = LENGTH_OFFSET;
        LittleEndian::read_i32(&self.data[offset..offset + LENGTH_LENGTH]) as usize + LOG_OVERHEAD
    }

    pub fn record_count(&self) -> i32 {
        let offset = RECORDS_COUNT_OFFSET + self.header_field_shift();
        LittleEndian::read_i32(&self.data[offset..offset + RECORDS_COUNT_LENGTH])
    }

    /// Offset where the records data starts, mirroring Java's
    /// `DefaultLogRecordBatch.recordsDataOffset`.
    fn records_data_offset(&self) -> Result<usize> {
        let magic = self.magic();
        let header_size = record_batch_header_size(magic)?;
        if magic < LOG_MAGIC_VALUE_V1 {
            return Ok(header_size);
        }
        let offset = V1_STATISTICS_LENGTH_OFFSET + self.header_field_shift();
        let statistics_length = self
            .data
            .get(offset..offset + STATISTICS_LENGTH_LENGTH)
            .map(LittleEndian::read_i32)
            .ok_or_else(|| Error::UnexpectedError {
                message: format!(
                    "Corrupt log record batch: data length {} is less than the V{magic} header size {header_size}",
                    self.data.len(),
                ),
                source: None,
            })?;
        if statistics_length < 0 {
            return Err(Error::UnexpectedError {
                message: format!(
                    "Corrupt log record batch: negative statistics length {statistics_length}"
                ),
                source: None,
            });
        }
        Ok(header_size + statistics_length as usize)
    }

    /// Reads change types and the Arrow payload without loading file-backed statistics.
    fn read_records_data(&self, context: &ReadContext) -> Result<(BatchChangeTypes, IpcData)> {
        let records_offset = self.records_data_offset()?;
        let size = self.data_len();
        let body_len = size.checked_sub(records_offset).ok_or_else(|| Error::UnexpectedError {
            message: format!("Corrupt log record batch: data length {size} is less than the records offset {records_offset}"),
            source: None,
        })?;
        let count = self.record_count();
        let count = usize::try_from(count).map_err(|_| Error::UnexpectedError {
            message: format!("Corrupt log record batch: negative record count {count}"),
            source: None,
        })?;
        let read_range = |offset: usize, length: usize| -> Result<Bytes> {
            match &self.file {
                Some(file) => file
                    .source
                    .lock()
                    .read_batch_data(file.position + offset, length),
                None => Ok(self.data.slice(offset..offset + length)),
            }
        };
        let (change_types, arrow_offset) = if self.is_append_only() {
            (
                BatchChangeTypes::Uniform(ChangeType::AppendOnly),
                records_offset,
            )
        } else {
            if count > body_len {
                return Err(Error::UnexpectedError {
                    message: format!(
                        "Corrupt changelog batch: body length {body_len} is smaller than its {count}-record change-type vector"
                    ),
                    source: None,
                });
            }
            let bytes = read_range(records_offset, count)?;
            let mut changes = Vec::with_capacity(count);
            for &byte in &bytes {
                let change_type = ChangeType::from_byte_value(byte).map_err(|message| {
                    Error::UnexpectedError {
                        message,
                        source: None,
                    }
                })?;
                changes.push(change_type);
            }
            (BatchChangeTypes::PerRecord(changes), records_offset + count)
        };
        let arrow_len = size - arrow_offset;
        if let Some(file) = &self.file {
            let mut source = file.source.lock();
            let start = source.base_offset + file.position + arrow_offset;
            if let Some(data) = context.read_projected_ipc(arrow_len, |offset, buffer| {
                source.read_at((start + offset) as u64, buffer)
            })? {
                return Ok((change_types, data));
            }
        }
        Ok((change_types, read_range(arrow_offset, arrow_len)?.into()))
    }

    fn ensure_record_count(&self, arrow_row_count: usize) -> Result<()> {
        let record_count = self.record_count();
        if arrow_row_count != record_count as usize {
            return Err(Error::UnexpectedError {
                message: format!(
                    "Arrow row count {arrow_row_count} does not match log batch record count {record_count}"
                ),
                source: None,
            });
        }
        Ok(())
    }

    pub fn records(&self, read_context: &ReadContext) -> Result<LogRecordIterator> {
        self.records_with_projection(read_context, None)
    }

    pub(crate) fn records_with_projection(
        &self,
        read_context: &ReadContext,
        projection: Option<&super::VariantProjection>,
    ) -> Result<LogRecordIterator> {
        self.ensure_header_complete()?;
        if self.record_count() == 0 {
            self.ensure_empty_record_payload()?;
            return Ok(LogRecordIterator::empty());
        }
        let (change_types, data) = self.read_records_data(read_context)?;
        let reader = read_context.row_reader(data)?;
        self.ensure_record_count(reader.row_count())?;
        let arrow_reader = match projection {
            Some(plan) => plan.project(&reader)?,
            None => reader,
        };
        let iterator = ArrowLogRecordIterator::new(
            arrow_reader,
            self.base_log_offset(),
            self.commit_timestamp(),
            change_types,
        )?;

        Ok(LogRecordIterator::Arrow(iterator))
    }

    /// Returns the record batch directly without creating an iterator.
    /// This is more efficient when you need the entire batch rather than
    /// iterating row-by-row.
    pub fn record_batch(&self, read_context: &ReadContext) -> Result<RecordBatch> {
        Ok(self.record_batch_with_changes(read_context)?.0)
    }

    pub(crate) fn record_batch_with_changes(
        &self,
        read_context: &ReadContext,
    ) -> Result<(RecordBatch, BatchChangeTypes)> {
        self.ensure_header_complete()?;
        if self.record_count() == 0 {
            self.ensure_empty_record_payload()?;
            return Ok((
                RecordBatch::new_empty(read_context.target_schema()),
                BatchChangeTypes::Uniform(ChangeType::AppendOnly),
            ));
        }
        self.decode_record_batch(read_context)
    }

    fn data_len(&self) -> usize {
        self.file.as_ref().map_or(self.data.len(), |file| file.size)
    }

    fn ensure_empty_record_payload(&self) -> Result<()> {
        if self.records_data_offset()? != self.data_len() {
            return Err(Error::corrupt_message(
                "Invalid payload length for a log batch with zero record count",
            ));
        }
        Ok(())
    }

    fn decode_record_batch(
        &self,
        read_context: &ReadContext,
    ) -> Result<(RecordBatch, BatchChangeTypes)> {
        let (changes, arrow_data) = self.read_records_data(read_context)?;
        let record_batch = read_context.record_batch(arrow_data)?;
        self.ensure_record_count(record_batch.num_rows())?;
        Ok((record_batch, changes))
    }
}

pub enum LogRecordIterator {
    Empty,
    Arrow(ArrowLogRecordIterator),
}

impl LogRecordIterator {
    pub fn empty() -> Self {
        LogRecordIterator::Empty
    }
}

impl Iterator for LogRecordIterator {
    type Item = ScanRecord;

    fn next(&mut self) -> Option<Self::Item> {
        match self {
            LogRecordIterator::Empty => None,
            LogRecordIterator::Arrow(iter) => iter.next(),
        }
    }
}

/// Per-record change types decoded from a log batch.
///
/// Append-only batches carry no change-type vector on the wire, so a single
/// `AppendOnly` value covers every record without allocating. Changelog batches
/// (the CDC stream of a primary-key table) decode one change type per record,
/// in record order.
pub(crate) enum BatchChangeTypes {
    /// Every record shares this change type (append-only batches).
    Uniform(ChangeType),
    /// One change type per record, indexed by row id (changelog batches).
    PerRecord(Vec<ChangeType>),
}

impl BatchChangeTypes {
    pub(crate) fn get(&self, row_id: usize) -> ChangeType {
        match self {
            BatchChangeTypes::Uniform(change_type) => *change_type,
            BatchChangeTypes::PerRecord(change_types) => change_types[row_id],
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::error::{FlussError, Result};
    use crate::metadata::{DataField, DataTypes, RowType};
    use crate::record::{MemoryLogRecordsArrowBuilder, to_arrow_schema};
    use crate::row::DataGetters;
    use std::io::Write;

    use crate::test_utils::{
        build_append_only_batch, build_table_info, splice_change_type_vector, splice_leader_epoch,
        splice_statistics_section, uncompressed_arrow_batch_config,
    };
    fn file_batch_for_scan(data: &[u8]) -> Result<LogRecordBatch> {
        let mut temporary = tempfile::NamedTempFile::new()?;
        temporary.write_all(&[0xFF; 7])?;
        temporary.write_all(data)?;
        let (file, path) = temporary.keep().map_err(|e| e.error)?;
        let mut batches = LogRecordsBatches::from_file(file, 7, path.clone())?;
        let batch = batches.next_for_scan(false, |_| true).unwrap()?;
        drop(batches);
        assert_eq!(path.exists(), batch.file.is_some());
        Ok(batch)
    }

    #[test]
    fn small_file_batches_use_one_full_read_after_the_header() -> Result<()> {
        let (row_type, data) = build_append_only_batch(&[(1, "a")]);
        let context = ReadContext::with_projection_pushdown(
            to_arrow_schema(&row_type)?,
            Arc::new(row_type.project(&[0])?),
            vec![0],
            true,
        )?;
        let mut temporary = tempfile::NamedTempFile::new()?;
        for size in [65_535, 65_536] {
            let stats_len = size - data.len() - STATISTICS_LENGTH_LENGTH;
            temporary.write_all(&splice_statistics_section(&data, &vec![0; stats_len]))?;
        }
        let (file, path) = temporary.keep().map_err(|e| e.error)?;
        let mut batches = LogRecordsBatches::from_file(file, 0, path)?;
        let small = batches.next_for_scan(false, |_| true).unwrap()?;
        assert_eq!(small.records(&context)?.count(), 1);
        assert_eq!(small.record_batch(&context)?.num_rows(), 1);
        assert_eq!(batches.file_read_calls(), 2);
        let bytes = batches.file_bytes_read();
        let after_small = bytes.load(std::sync::atomic::Ordering::Relaxed);
        assert_eq!(after_small, RECORD_BATCH_HEADER_SIZE + 65_535);

        let large = batches.next_for_scan(false, |_| true).unwrap()?;
        assert_eq!(large.records(&context)?.count(), 1);
        assert_eq!(large.record_batch(&context)?.num_rows(), 1);
        assert!(bytes.load(std::sync::atomic::Ordering::Relaxed) - after_small < 65_536);
        assert!(batches.next_for_scan(false, |_| true).is_none());
        Ok(())
    }

    #[test]
    fn projected_changelog_file_skips_statistics_and_checks_change_types_first() -> Result<()> {
        let (row_type, data) = build_append_only_batch(&[(1, "a"), (2, "b")]);
        let context = ReadContext::with_projection_pushdown(
            to_arrow_schema(&row_type)?,
            Arc::new(row_type.project(&[0])?),
            vec![0],
            true,
        )?;
        let changes = [ChangeType::UpdateBefore, ChangeType::UpdateAfter];
        let stats = vec![0; 65536];
        let mut data =
            splice_statistics_section(&splice_change_type_vector(&data, &changes), &stats);
        let batch = file_batch_for_scan(&data)?;
        let records: Vec<_> = batch.records(&context)?.collect();
        assert_eq!(
            records.iter().map(|r| *r.change_type()).collect::<Vec<_>>(),
            changes
        );
        assert_eq!(batch.record_batch(&context)?.num_rows(), 2);
        let source = batch.file.as_ref().unwrap().source.lock();
        assert!(source.bytes_read.load(std::sync::atomic::Ordering::Relaxed) < stats.len());
        drop(source);

        let offset = V1_RECORD_BATCH_HEADER_SIZE + stats.len();
        data[offset..].fill(99);
        let batch = file_batch_for_scan(&data)?;
        assert!(
            batch
                .records(&context)
                .err()
                .unwrap()
                .to_string()
                .contains("change type")
        );
        assert!(
            batch
                .record_batch(&context)
                .unwrap_err()
                .to_string()
                .contains("change type")
        );
        Ok(())
    }

    #[test]
    fn rejects_invalid_arrow_record_counts() -> Result<()> {
        let (row_type, data) = build_append_only_batch(&[(1, &"a".repeat(64 * 1024)), (2, "b")]);
        let schema = to_arrow_schema(&row_type)?;
        let row_type = Arc::new(row_type);
        let contexts =
            [
                ReadContext::new(schema.clone(), row_type.clone(), false),
                ReadContext::with_projection_pushdown(
                    schema.clone(),
                    Arc::new(row_type.project(&[1])?),
                    vec![1],
                    true,
                )?,
                ReadContext::new(schema.clone(), row_type.clone(), true)
                    .with_target_schema_alignment(schema.clone(), Arc::from([-1, 1]), true),
                ReadContext::new(schema.clone(), row_type, true).with_target_schema_alignment(
                    schema,
                    Arc::from([-1, -1]),
                    true,
                ),
            ];
        for count in [0_i32, 1, 3, -1, 2] {
            for changelog in [false, true] {
                let mut bytes = if changelog {
                    // Keep the Arrow payload intact so only the row count is inconsistent.
                    splice_change_type_vector(
                        &data,
                        &vec![ChangeType::Insert; count.max(0) as usize],
                    )
                } else {
                    data.clone()
                };
                bytes[RECORDS_COUNT_OFFSET..RECORDS_COUNT_OFFSET + RECORDS_COUNT_LENGTH]
                    .copy_from_slice(&count.to_le_bytes());
                let crc = crc32c(&bytes[SCHEMA_ID_OFFSET..]);
                bytes[CRC_OFFSET..CRC_OFFSET + CRC_LENGTH].copy_from_slice(&crc.to_le_bytes());
                let v1 = splice_statistics_section(&bytes, &[0xAB; 8]);
                let v2 = splice_leader_epoch(&v1, 7);
                for bytes in [bytes, v1, v2] {
                    let file_batch = file_batch_for_scan(&bytes)?;
                    for batch in [LogRecordBatch::new(Bytes::from(bytes)), file_batch] {
                        assert!(batch.is_valid(), "the checksum must not cause the failure");
                        for context in &contexts {
                            if count == 2 {
                                assert_eq!(batch.records(context)?.count(), 2);
                                assert_eq!(batch.record_batch(context)?.num_rows(), 2);
                                continue;
                            }
                            let row_error = batch.records(context).err();
                            let batch_error = batch.record_batch(context).err();
                            assert!(
                                row_error.is_some() && batch_error.is_some(),
                                "count={count}, changelog={changelog}, magic={}: row={row_error:?}, batch={batch_error:?}",
                                batch.magic()
                            );
                            for error in [row_error.unwrap(), batch_error.unwrap()] {
                                assert!(error.to_string().contains("record count"), "{error}");
                            }
                        }
                    }
                }
            }
        }
        Ok(())
    }

    #[test]
    fn accepts_header_only_empty_batches() -> Result<()> {
        let (row_type, mut bytes) = build_append_only_batch(&[(1, "a")]);
        let context = ReadContext::new(to_arrow_schema(&row_type)?, Arc::new(row_type), false);
        bytes.truncate(RECORDS_OFFSET);
        bytes[RECORDS_COUNT_OFFSET..RECORDS_COUNT_OFFSET + RECORDS_COUNT_LENGTH]
            .copy_from_slice(&0_i32.to_le_bytes());
        bytes[LENGTH_OFFSET..LENGTH_OFFSET + LENGTH_LENGTH]
            .copy_from_slice(&((RECORDS_OFFSET - LOG_OVERHEAD) as i32).to_le_bytes());
        for append_only in [false, true] {
            bytes[ATTRIBUTES_OFFSET] = u8::from(append_only) * APPEND_ONLY_FLAG_MASK;
            let crc = crc32c(&bytes[SCHEMA_ID_OFFSET..]);
            bytes[CRC_OFFSET..CRC_OFFSET + CRC_LENGTH].copy_from_slice(&crc.to_le_bytes());
            let v1 = splice_statistics_section(&bytes, &[]);
            let v2 = splice_leader_epoch(&v1, 7);
            let with_statistics = splice_statistics_section(&bytes, &vec![0; 64 * 1024]);
            for bytes in [bytes.clone(), v1, v2, with_statistics] {
                let file_batch = file_batch_for_scan(&bytes)?;
                for batch in [LogRecordBatch::new(Bytes::from(bytes)), file_batch] {
                    assert!(batch.is_valid());
                    assert_eq!(batch.next_log_offset(), 1);
                    assert_eq!(batch.records(&context)?.count(), 0);
                    let decoded = batch.record_batch(&context)?;
                    assert_eq!(decoded.num_rows(), 0);
                    assert_eq!(decoded.schema(), context.target_schema());
                }
            }
        }
        Ok(())
    }

    #[test]
    fn checksum_and_schema_id_read_minimum_header() {
        // Header-only batches with record_count == 0 are valid; this covers the minimal bytes
        // needed for checksum/schema_id access.
        let mut data = vec![0u8; SCHEMA_ID_OFFSET + SCHEMA_ID_LENGTH];
        let crc = 0xA1B2C3D4u32;
        let schema_id = 42i16;
        LittleEndian::write_u32(&mut data[CRC_OFFSET..CRC_OFFSET + CRC_LENGTH], crc);
        LittleEndian::write_i16(
            &mut data[SCHEMA_ID_OFFSET..SCHEMA_ID_OFFSET + SCHEMA_ID_LENGTH],
            schema_id,
        );

        let batch = LogRecordBatch::new(Bytes::from(data));
        assert_eq!(batch.checksum(), crc);
        assert_eq!(batch.schema_id(), schema_id);

        let expected = crc32c(&batch.data[SCHEMA_ID_OFFSET..]);
        assert_eq!(batch.compute_checksum(), expected);
    }

    // Tests for file-backed streaming

    #[test]
    fn test_file_source_streaming() -> Result<()> {
        use tempfile::NamedTempFile;

        // Test 1: Basic file reads work
        let test_data = vec![1, 2, 3, 4, 5, 6, 7, 8, 9, 10];
        let mut tmp_file = NamedTempFile::new()?;
        tmp_file.write_all(&test_data)?;
        tmp_file.flush()?;

        let file_path = tmp_file.path().to_path_buf();
        let file = File::open(&file_path)?;
        let mut source = FileSource::new(file, 0, file_path)?;

        // Read full data
        let data = source.read_batch_data(0, 10)?;
        assert_eq!(data.to_vec(), test_data);

        // Read partial data
        let partial = source.read_batch_data(2, 5)?;
        assert_eq!(partial.to_vec(), vec![3, 4, 5, 6, 7]);

        // Test 2: base_offset works (critical for remote logs with pos_in_log_segment)
        let prefix = vec![0xFF; 100];
        let actual_data = vec![1, 2, 3, 4, 5];
        let mut tmp_file2 = NamedTempFile::new()?;
        tmp_file2.write_all(&prefix)?;
        tmp_file2.write_all(&actual_data)?;
        tmp_file2.flush()?;

        let file_path2 = tmp_file2.path().to_path_buf();
        let file2 = File::open(&file_path2)?;
        let mut source2 = FileSource::new(file2, 100, file_path2)?; // Skip first 100 bytes

        assert_eq!(source2.total_size(), 5); // Only counts data after offset
        let data2 = source2.read_batch_data(0, 5)?;
        assert_eq!(data2.to_vec(), actual_data);

        Ok(())
    }

    #[test]
    fn test_log_records_batches_from_file() -> Result<()> {
        use crate::client::WriteRecord;
        use crate::metadata::{PhysicalTablePath, TablePath};
        use crate::row::GenericRow;
        use tempfile::NamedTempFile;

        // Integration test: Real log record batch streamed from file
        let row_type = RowType::new(vec![
            DataField::new("id".to_string(), DataTypes::int(), None),
            DataField::new("name".to_string(), DataTypes::string(), None),
        ]);
        let table_path = TablePath::new("db".to_string(), "tbl".to_string());
        let table_info = Arc::new(build_table_info(table_path.clone(), 1, 1));
        let physical_table_path = Arc::new(PhysicalTablePath::of(Arc::new(table_path)));

        let mut builder = MemoryLogRecordsArrowBuilder::new(
            uncompressed_arrow_batch_config(1, &row_type, usize::MAX),
            false,
        )?;

        let mut row = GenericRow::new(2);
        row.set_field(0, 1_i32);
        row.set_field(1, "alice");
        let record = WriteRecord::for_append(
            Arc::clone(&table_info),
            physical_table_path.clone(),
            1,
            &row,
        );
        builder.append(&record)?;

        let mut row2 = GenericRow::new(2);
        row2.set_field(0, 2_i32);
        row2.set_field(1, "bob");
        let record2 =
            WriteRecord::for_append(Arc::clone(&table_info), physical_table_path, 2, &row2);
        builder.append(&record2)?;

        let data = builder.build()?;

        // Write to file
        let mut tmp_file = NamedTempFile::new()?;
        tmp_file.write_all(&data)?;
        tmp_file.flush()?;

        // Create file-backed LogRecordsBatches (should stream, not load all into memory)
        let file_path = tmp_file.path().to_path_buf();
        let file = File::open(&file_path)?;
        let mut batches = LogRecordsBatches::from_file(file, 0, file_path)?;

        // Iterate through batches (should work just like in-memory)
        let batch = batches.next().expect("Should have at least one batch")?;
        assert!(batch.size_in_bytes() > 0);
        assert_eq!(batch.record_count(), 2);

        Ok(())
    }

    #[test]
    fn decode_changelog_record_batch_applies_per_record_change_types() -> Result<()> {
        let (row_type, append_only) =
            build_append_only_batch(&[(1, "alice"), (2, "bob"), (3, "carol")]);
        let read_context = ReadContext::new(to_arrow_schema(&row_type)?, Arc::new(row_type), false);

        // Append-only batch: every record decodes as AppendOnly (regression guard).
        let batch = LogRecordsBatches::new(append_only.clone())
            .next()
            .expect("append-only batch")?;
        assert!(batch.is_append_only());
        let records: Vec<_> = batch.records(&read_context)?.collect();
        assert_eq!(records.len(), 3);
        assert!(
            records
                .iter()
                .all(|r| *r.change_type() == ChangeType::AppendOnly)
        );

        // Changelog variant: the spliced change-type vector drives per-record types.
        let change_types = [
            ChangeType::Insert,
            ChangeType::UpdateAfter,
            ChangeType::Delete,
        ];
        let changelog = splice_change_type_vector(&append_only, &change_types);
        let batch = LogRecordsBatches::new(changelog)
            .next()
            .expect("changelog batch")?;
        assert!(!batch.is_append_only());
        assert_eq!(batch.record_count(), 3);

        let records: Vec<_> = batch.records(&read_context)?.collect();
        let got: Vec<ChangeType> = records.iter().map(|r| *r.change_type()).collect();
        assert_eq!(got, change_types.to_vec());

        // The row payload and offsets survive the splice unchanged.
        let mut ids = Vec::new();
        for record in &records {
            ids.push(record.row().get_int(0)?);
        }
        assert_eq!(ids, vec![1, 2, 3]);
        let offsets: Vec<i64> = records.iter().map(|r| r.offset()).collect();
        assert_eq!(offsets, vec![0, 1, 2]);

        // Batch-level access skips the change-type vector and still decodes rows.
        let batch = LogRecordsBatches::new(splice_change_type_vector(&append_only, &change_types))
            .next()
            .expect("changelog batch")?;
        assert_eq!(batch.record_batch(&read_context)?.num_rows(), 3);

        Ok(())
    }

    #[test]
    fn decode_changelog_record_batch_rejects_invalid_change_type_byte() {
        let (row_type, append_only) = build_append_only_batch(&[(1, "a"), (2, "b")]);
        let read_context = ReadContext::new(
            to_arrow_schema(&row_type).unwrap(),
            Arc::new(row_type),
            false,
        );

        let mut changelog =
            splice_change_type_vector(&append_only, &[ChangeType::Insert, ChangeType::Insert]);
        // Corrupt the second change-type byte to an out-of-range value.
        changelog[RECORDS_OFFSET + 1] = 99;

        let batch = LogRecordBatch::new(Bytes::from(changelog));
        let err = batch
            .records(&read_context)
            .err()
            .expect("expected decode to reject an invalid change-type byte");
        assert!(matches!(err, Error::UnexpectedError { .. }));
        assert!(err.to_string().contains("change type"));
    }

    #[test]
    fn decode_changelog_record_batch_rejects_truncated_change_type_vector() {
        let (row_type, append_only) = build_append_only_batch(&[(1, "a"), (2, "b")]);
        let read_context = ReadContext::new(
            to_arrow_schema(&row_type).unwrap(),
            Arc::new(row_type),
            false,
        );

        // Clear the append-only flag, then cut the body shorter than the
        // record_count change-type bytes the decoder now expects.
        let mut data = append_only;
        data[ATTRIBUTES_OFFSET] &= !APPEND_ONLY_FLAG_MASK;
        data.truncate(RECORDS_OFFSET + 1);

        let batch = LogRecordBatch::new(Bytes::from(data));
        assert_eq!(batch.record_count(), 2);
        let err = batch
            .records(&read_context)
            .err()
            .expect("expected decode to reject a truncated change-type vector");
        assert!(matches!(err, Error::UnexpectedError { .. }));
    }

    #[test]
    fn header_size_follows_the_magic_version() {
        assert_eq!(record_batch_header_size(LOG_MAGIC_VALUE_V0).unwrap(), 48);
        assert_eq!(record_batch_header_size(LOG_MAGIC_VALUE_V1).unwrap(), 52);
        assert_eq!(record_batch_header_size(LOG_MAGIC_VALUE_V2).unwrap(), 56);
        let err = record_batch_header_size(3).expect_err("V3 is not supported");
        assert!(err.to_string().contains("Unsupported magic value 3"));
    }

    #[test]
    fn decode_v1_batch_skips_the_statistics_section() -> Result<()> {
        let (row_type, append_only) = build_append_only_batch(&[(1, "alice"), (2, "bob")]);
        let read_context = ReadContext::new(to_arrow_schema(&row_type)?, Arc::new(row_type), false);

        // The reader must step over the statistics blindly, whatever they hold.
        let statistics = vec![0xAB_u8; 37];
        let v1 = splice_statistics_section(&append_only, &statistics);
        let batch = LogRecordsBatches::new(v1).next().expect("V1 batch")?;
        assert_eq!(batch.magic(), LOG_MAGIC_VALUE_V1);
        assert!(
            batch.is_valid(),
            "the CRC must cover the spliced statistics"
        );

        let records: Vec<_> = batch.records(&read_context)?.collect();
        let mut ids = Vec::new();
        for record in &records {
            ids.push(record.row().get_int(0)?);
        }
        assert_eq!(ids, vec![1, 2]);
        assert_eq!(batch.record_batch(&read_context)?.num_rows(), 2);

        // The server's projection path emits V1 with an empty statistics section.
        let v1_empty = splice_statistics_section(&append_only, &[]);
        let batch = LogRecordsBatches::new(v1_empty).next().expect("V1 batch")?;
        assert_eq!(batch.magic(), LOG_MAGIC_VALUE_V1);
        assert_eq!(batch.record_batch(&read_context)?.num_rows(), 2);
        Ok(())
    }

    #[test]
    fn decode_v1_changelog_record_batch_reads_change_types_after_statistics() -> Result<()> {
        let (row_type, append_only) = build_append_only_batch(&[(1, "a"), (2, "b")]);
        let read_context = ReadContext::new(to_arrow_schema(&row_type)?, Arc::new(row_type), false);

        // Change types first (a V0 changelog), then the statistics in front of
        // them, giving the V1 layout [header][statistics][changeTypes][arrow].
        let change_types = [ChangeType::Insert, ChangeType::Delete];
        let changelog = splice_change_type_vector(&append_only, &change_types);
        let v1 = splice_statistics_section(&changelog, &[0xCD_u8; 21]);

        let batch = LogRecordsBatches::new(v1).next().expect("V1 changelog")?;
        assert!(!batch.is_append_only());
        let records: Vec<_> = batch.records(&read_context)?.collect();
        let got: Vec<ChangeType> = records.iter().map(|r| *r.change_type()).collect();
        assert_eq!(got, change_types.to_vec());
        Ok(())
    }

    #[test]
    fn decode_rejects_an_unsupported_magic_version() {
        let (row_type, append_only) = build_append_only_batch(&[(1, "a")]);
        let read_context = ReadContext::new(
            to_arrow_schema(&row_type).unwrap(),
            Arc::new(row_type),
            false,
        );

        let mut data = append_only;
        data[MAGIC_OFFSET] = 3;
        // A future magic shifting the header would leave a stale value at this
        // offset, so a zero here made the batch read as empty and get silently
        // dropped before the magic gate.
        data[RECORDS_COUNT_OFFSET..RECORDS_COUNT_OFFSET + RECORDS_COUNT_LENGTH]
            .copy_from_slice(&0_i32.to_le_bytes());
        let batch = LogRecordBatch::new(Bytes::from(data));
        let err = batch
            .records(&read_context)
            .err()
            .expect("V3 batches must be rejected, not misparsed");
        assert!(err.to_string().contains("Unsupported magic value 3"));
        let err = batch
            .record_batch(&read_context)
            .expect_err("batch mode must reject V3 too");
        assert!(err.to_string().contains("Unsupported magic value 3"));
    }

    #[test]
    fn decode_rejects_a_batch_shorter_than_its_header() {
        let (row_type, append_only) = build_append_only_batch(&[(1, "a")]);
        let read_context = ReadContext::new(
            to_arrow_schema(&row_type).unwrap(),
            Arc::new(row_type),
            false,
        );

        // A corrupt length field can hand the iterator a batch shorter than
        // the fixed header; decoding must error instead of panicking.
        let mut truncated = append_only[..RECORD_BATCH_HEADER_SIZE - 8].to_vec();
        let declared = (truncated.len() - LOG_OVERHEAD) as i32;
        truncated[LENGTH_OFFSET..LENGTH_OFFSET + LENGTH_LENGTH]
            .copy_from_slice(&declared.to_le_bytes());
        let batch = LogRecordsBatches::new(truncated)
            .next()
            .expect("the iterator must yield the truncated batch")
            .expect("reading the truncated batch bytes must succeed");
        let err = batch
            .records(&read_context)
            .err()
            .expect("a batch shorter than its header must be rejected");
        assert!(err.to_string().contains("less than the V0 header size"));
        assert!(!batch.is_valid());

        // A V1 batch cut between the V0 and V1 header sizes.
        let v1 = splice_statistics_section(&append_only, &[]);
        let batch = LogRecordBatch::new(Bytes::from(v1[..RECORD_BATCH_HEADER_SIZE + 2].to_vec()));
        let err = batch
            .records(&read_context)
            .err()
            .expect("a truncated V1 batch must be rejected");
        assert!(err.to_string().contains("less than the V1 header size"));
        assert!(!batch.is_valid());

        // A buffer that does not even reach the magic byte.
        let batch = LogRecordBatch::new(Bytes::from(vec![0_u8; MAGIC_OFFSET]));
        assert!(!batch.is_valid());
        let err = batch
            .records(&read_context)
            .err()
            .expect("a batch without a magic byte must be rejected");
        assert!(err.to_string().contains("does not reach the magic byte"));
    }

    #[test]
    fn is_valid_is_false_for_an_unsupported_magic() {
        let (_, append_only) = build_append_only_batch(&[(1, "a")]);
        let mut data = append_only;
        data[MAGIC_OFFSET] = 3;
        assert!(!LogRecordBatch::new(Bytes::from(data)).is_valid());
    }

    #[test]
    fn ensure_valid_rejects_a_batch_whose_bytes_changed() {
        let (_, append_only) = build_append_only_batch(&[(1, "a")]);
        LogRecordBatch::new(Bytes::from(append_only.clone()))
            .ensure_valid()
            .unwrap();

        // One flipped bit.
        let mut data = append_only.clone();
        let last = data.len() - 1;
        data[last] ^= 1;
        let err = LogRecordBatch::new(Bytes::from(data))
            .ensure_valid()
            .unwrap_err();
        assert_eq!(err.api_error(), Some(FlussError::CorruptMessage));
        assert!(
            err.to_string()
                .contains("Record batch is corrupt (stored crc = "),
            "{err}"
        );

        // A length field that ends the batch inside its own header.
        let mut data = append_only;
        data[LENGTH_OFFSET..LENGTH_OFFSET + LENGTH_LENGTH].copy_from_slice(&0_i32.to_le_bytes());
        let err = LogRecordBatch::new(Bytes::from(data))
            .ensure_valid()
            .unwrap_err();
        assert!(
            err.to_string()
                .contains("smaller than the minimum allowed overhead"),
            "{err}"
        );
    }
    #[test]
    fn decode_v2_batch_reads_records_after_the_leader_epoch() -> Result<()> {
        let (row_type, append_only) = build_append_only_batch(&[(1, "alice"), (2, "bob")]);
        let read_context = ReadContext::new(to_arrow_schema(&row_type)?, Arc::new(row_type), false);

        let v1 = splice_statistics_section(&append_only, &[0xAB_u8; 19]);
        let v2 = splice_leader_epoch(&v1, 7);
        let batch = LogRecordsBatches::new(v2).next().expect("V2 batch")?;
        assert_eq!(batch.magic(), LOG_MAGIC_VALUE_V2);
        assert_eq!(batch.leader_epoch(), 7);
        assert!(
            batch.is_valid(),
            "the CRC must be read from its shifted V2 offset"
        );
        // Every post-CRC header field must come from its shifted offset.
        assert_eq!(batch.record_count(), 2);
        assert_eq!(batch.schema_id(), 1);
        assert_eq!(batch.writer_id(), NO_WRITER_ID);
        assert_eq!(batch.batch_sequence(), NO_BATCH_SEQUENCE);
        assert_eq!(batch.last_log_offset(), 1);

        let records: Vec<_> = batch.records(&read_context)?.collect();
        let mut ids = Vec::new();
        for record in &records {
            ids.push(record.row().get_int(0)?);
        }
        assert_eq!(ids, vec![1, 2]);
        assert_eq!(batch.record_batch(&read_context)?.num_rows(), 2);

        // The server can also emit V2 with an empty statistics section.
        let v2_empty = splice_leader_epoch(&splice_statistics_section(&append_only, &[]), 7);
        let batch = LogRecordsBatches::new(v2_empty).next().expect("V2 batch")?;
        assert_eq!(batch.record_batch(&read_context)?.num_rows(), 2);
        Ok(())
    }

    #[test]
    fn decode_v2_changelog_batch_reads_change_types_after_statistics() -> Result<()> {
        let (row_type, append_only) = build_append_only_batch(&[(1, "a"), (2, "b")]);
        let read_context = ReadContext::new(to_arrow_schema(&row_type)?, Arc::new(row_type), false);

        let change_types = [ChangeType::Insert, ChangeType::Delete];
        let changelog = splice_change_type_vector(&append_only, &change_types);
        let v1 = splice_statistics_section(&changelog, &[0xCD_u8; 11]);
        let v2 = splice_leader_epoch(&v1, 3);

        let batch = LogRecordsBatches::new(v2).next().expect("V2 changelog")?;
        assert!(!batch.is_append_only());
        let records: Vec<_> = batch.records(&read_context)?.collect();
        let got: Vec<ChangeType> = records.iter().map(|r| *r.change_type()).collect();
        assert_eq!(got, change_types.to_vec());
        Ok(())
    }

    #[test]
    fn pre_v2_batches_report_no_leader_epoch() {
        let (_, append_only) = build_append_only_batch(&[(1, "a")]);
        let batch = LogRecordBatch::new(Bytes::from(append_only.clone()));
        assert_eq!(batch.leader_epoch(), NO_LEADER_EPOCH);

        let v1 = splice_statistics_section(&append_only, &[]);
        let batch = LogRecordBatch::new(Bytes::from(v1));
        assert_eq!(batch.leader_epoch(), NO_LEADER_EPOCH);
    }

    #[test]
    fn decode_rejects_a_negative_statistics_length() {
        let (row_type, append_only) = build_append_only_batch(&[(1, "a")]);
        let read_context = ReadContext::new(
            to_arrow_schema(&row_type).unwrap(),
            Arc::new(row_type),
            false,
        );

        let mut v1 = splice_statistics_section(&append_only, &[]);
        v1[V1_STATISTICS_LENGTH_OFFSET..V1_STATISTICS_LENGTH_OFFSET + STATISTICS_LENGTH_LENGTH]
            .copy_from_slice(&(-1_i32).to_le_bytes());
        let batch = LogRecordBatch::new(Bytes::from(v1));
        let err = batch
            .records(&read_context)
            .err()
            .expect("a negative statistics length must be rejected");
        assert!(err.to_string().contains("negative statistics length"));
    }

    #[test]
    fn decode_rejects_a_statistics_length_past_the_batch_end() {
        let (row_type, append_only) = build_append_only_batch(&[(1, "a")]);
        let read_context = ReadContext::new(
            to_arrow_schema(&row_type).unwrap(),
            Arc::new(row_type),
            false,
        );

        let mut v1 = splice_statistics_section(&append_only, &[]);
        let past_the_end = v1.len() as i32;
        v1[V1_STATISTICS_LENGTH_OFFSET..V1_STATISTICS_LENGTH_OFFSET + STATISTICS_LENGTH_LENGTH]
            .copy_from_slice(&past_the_end.to_le_bytes());
        let batch = LogRecordBatch::new(Bytes::from(v1));
        let err = batch
            .records(&read_context)
            .err()
            .expect("a statistics length past the batch end must be rejected");
        assert!(err.to_string().contains("records offset"));
    }
    /// Changelog batches put a record_count-byte change-type vector before the
    /// Arrow payload, so the payload's offset - and its alignment - shifts with
    /// the record count. Decode every count from 1..=16 to cover each residue.
    #[test]
    fn decodes_changelog_at_every_payload_alignment() -> Result<()> {
        for n in 1usize..=16 {
            let rows: Vec<(i32, String)> = (0..n).map(|i| (i as i32, format!("v{i}"))).collect();
            let row_refs: Vec<(i32, &str)> = rows.iter().map(|(i, s)| (*i, s.as_str())).collect();
            let (row_type, append_only) = build_append_only_batch(&row_refs);
            let change_types = vec![ChangeType::Insert; n];
            let changelog = splice_change_type_vector(&append_only, &change_types);

            let batch = LogRecordsBatches::new(changelog)
                .next()
                .expect("changelog batch")?;
            let read_context =
                ReadContext::new(to_arrow_schema(&row_type)?, Arc::new(row_type), false);

            let decoded = batch.record_batch(&read_context)?;
            assert_eq!(decoded.num_rows(), n, "row count for {n} records");

            let ids: Vec<i32> = batch
                .records(&read_context)?
                .map(|r| r.row().get_int(0).expect("id"))
                .collect();
            let expected: Vec<i32> = (0..n as i32).collect();
            assert_eq!(ids, expected, "values for {n} records");
        }
        Ok(())
    }

    #[test]
    fn rewrite_log_batch_writer_state_updates_header_and_crc() -> Result<()> {
        let (row_type, v0) = build_append_only_batch(&[(1, "a"), (2, "b")]);
        let context = ReadContext::new(to_arrow_schema(&row_type)?, Arc::new(row_type), false);
        let v1 = splice_statistics_section(&v0, &[0xCD; 11]);
        let v2 = splice_leader_epoch(&v1, 7);

        for (raw, magic, epoch) in [
            (v0, LOG_MAGIC_VALUE_V0, NO_LEADER_EPOCH),
            (v1, LOG_MAGIC_VALUE_V1, NO_LEADER_EPOCH),
            (v2, LOG_MAGIC_VALUE_V2, 7),
        ] {
            let original = Bytes::from(raw);
            let mut bytes = original.clone();
            rewrite_log_batch_writer_state(&mut bytes, 99, 5)?;
            let batch = LogRecordBatch::new(bytes.clone());
            batch.ensure_valid()?;
            assert_eq!(batch.magic(), magic);
            assert_eq!(batch.leader_epoch(), epoch);
            assert_eq!((batch.writer_id(), batch.batch_sequence()), (99, 5));
            let ids: Vec<_> = batch
                .records(&context)?
                .map(|record| record.row().get_int(0).unwrap())
                .collect();
            assert_eq!(ids, [1, 2]);
            drop(batch);

            let ptr = bytes.as_ptr();
            rewrite_log_batch_writer_state(&mut bytes, NO_WRITER_ID, NO_BATCH_SEQUENCE)?;
            assert_eq!(bytes.as_ptr(), ptr);
            assert_eq!(bytes, original);
        }
        Ok(())
    }

    #[test]
    fn rewrite_log_batch_writer_state_rejects_invalid_headers() {
        let check_rejected = |data: Vec<u8>| {
            let mut bytes = Bytes::copy_from_slice(&data);
            assert!(rewrite_log_batch_writer_state(&mut bytes, 1, 0).is_err());
            assert_eq!(bytes, data);
        };

        check_rejected(vec![0; MAGIC_OFFSET]);
        for (magic, length) in [
            (LOG_MAGIC_VALUE_V0, RECORD_BATCH_HEADER_SIZE - 1),
            (LOG_MAGIC_VALUE_V1, V1_RECORD_BATCH_HEADER_SIZE - 1),
            (LOG_MAGIC_VALUE_V2, V2_RECORD_BATCH_HEADER_SIZE - 1),
            (99, V2_RECORD_BATCH_HEADER_SIZE),
        ] {
            let mut data = vec![0; length];
            data[MAGIC_OFFSET] = magic;
            check_rejected(data);
        }
    }
}
