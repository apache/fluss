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

use super::*;
use fcore::client::{OffsetAndMetadata, OffsetCommitError, OffsetCommitOutcome};
use fcore::metadata::TableBucket;

fn bucket(value: &ffi::FfiConsumerOffset) -> TableBucket {
    TableBucket::new_with_partition(
        value.table_id,
        value.has_partition.then_some(value.partition_id),
        value.bucket_id,
    )
}

fn entry(
    bucket: TableBucket,
    value: Option<OffsetAndMetadata>,
    result: ffi::FfiResult,
    unknown: bool,
) -> ffi::FfiConsumerOffset {
    ffi::FfiConsumerOffset {
        table_id: bucket.table_id(),
        bucket_id: bucket.bucket_id(),
        has_partition: bucket.partition_id().is_some(),
        partition_id: bucket.partition_id().unwrap_or(0),
        has_offset: value.is_some(),
        offset: value.as_ref().map_or(0, |v| v.offset),
        has_metadata: value.as_ref().is_some_and(|v| v.metadata.is_some()),
        metadata: value.and_then(|v| v.metadata).unwrap_or_default(),
        result,
        unknown,
    }
}

impl ffi::FfiConsumerOffsetsResult {
    fn success(offsets: Vec<ffi::FfiConsumerOffset>) -> Self {
        Self {
            result: ok_result(),
            unknown: offsets.iter().any(|offset| offset.unknown),
            needs_recovery: false,
            offsets,
        }
    }

    fn failure(error: OffsetCommitError) -> Self {
        Self {
            unknown: matches!(&error, OffsetCommitError::Unknown(_)),
            needs_recovery: matches!(&error, OffsetCommitError::NeedsRecovery),
            result: match error {
                OffsetCommitError::BucketFailures(outcomes) => {
                    return commit_response(Ok(outcomes));
                }
                OffsetCommitError::Rejected(error) | OffsetCommitError::Unknown(error) => {
                    err_from_core_error(&error)
                }
                OffsetCommitError::NeedsRecovery => ffi::FfiResult {
                    error_code: CLIENT_ERROR_CODE,
                    error_message: error.to_string(),
                },
            },
            offsets: Vec::new(),
        }
    }
}

impl Admin {
    pub(super) fn get_consumer_offsets(
        &self,
        group_id: &str,
        buckets: Vec<ffi::FfiConsumerOffset>,
    ) -> ffi::FfiConsumerOffsetsResult {
        let buckets: Vec<_> = buckets.iter().map(bucket).collect();
        match RUNTIME.block_on(self.inner.get_consumer_offsets(group_id, &buckets)) {
            Ok(offsets) => ffi::FfiConsumerOffsetsResult::success(
                offsets
                    .into_iter()
                    .map(|(bucket, value)| entry(bucket, value, ok_result(), false))
                    .collect(),
            ),
            Err(error) => {
                ffi::FfiConsumerOffsetsResult::failure(OffsetCommitError::Rejected(error))
            }
        }
    }
}

macro_rules! with_commit_scanner {
    ($kind:expr, $s:ident, $body:expr) => {
        match $kind {
            ScannerKind::Record($s) => $body,
            ScannerKind::Batch($s) => $body,
        }
    };
}

impl LogScanner {
    pub(super) fn check_delivery(&self) -> fcore::error::Result<()> {
        if self
            .delivery_pending
            .as_ref()
            .is_some_and(|v| v.load(std::sync::atomic::Ordering::Acquire))
        {
            return Err(fcore::error::Error::IllegalArgument {
                message:
                    "Poll result was not delivered; recreate the scanner from committed offsets"
                        .into(),
            });
        }
        Ok(())
    }
    pub(super) fn await_delivery(&self) {
        if let Some(flag) = &self.delivery_pending {
            flag.store(true, std::sync::atomic::Ordering::Release);
        }
    }
    pub(super) fn delivered(&self) {
        if let Some(flag) = &self.delivery_pending {
            flag.store(false, std::sync::atomic::Ordering::Release);
        }
    }

    pub(super) fn subscribe_from_committed(
        &self,
        buckets: Vec<ffi::FfiConsumerOffset>,
    ) -> ffi::FfiResult {
        let buckets: Vec<_> = buckets.iter().map(bucket).collect();
        let result = match &self.scanner {
            ScannerKind::Record(s) => s.subscribe_buckets_from_committed(&buckets),
            ScannerKind::Batch(s) => s.subscribe_buckets_from_committed(&buckets),
        };
        match result {
            Ok(()) => ok_result(),
            Err(error) => err_from_core_error(&error),
        }
    }

    pub(super) fn close(self: Box<Self>) -> ffi::FfiResult {
        if let Err(error) = self.check_delivery() {
            return err_from_core_error(&error);
        }
        match RUNTIME.block_on(async {
            match self.scanner {
                ScannerKind::Record(s) => s.close().await,
                ScannerKind::Batch(s) => s.close().await,
            }
        }) {
            Ok(()) => ok_result(),
            Err(error) => err_from_core_error(&error),
        }
    }

    pub(super) fn begin_commit(
        &self,
        current: bool,
        offsets: Vec<ffi::FfiConsumerOffset>,
        mut callback: cxx::UniquePtr<ffi::CommitCallback>,
    ) -> ffi::FfiResult {
        let _enter = RUNTIME.enter();
        let result = self.check_delivery().and_then(|()| {
            let values = commit_offsets(offsets)?;
            let done = move |result| callback.pin_mut().complete(&mut commit_response(result));
            with_commit_scanner!(
                &self.scanner,
                s,
                if current {
                    s.commit_async(done)
                } else {
                    s.commit_offsets_async(values, done)
                }
            )
        });
        match result {
            Ok(()) => ok_result(),
            Err(error) => err_from_core_error(&error),
        }
    }

    pub(super) fn commit_sync(
        &self,
        current: bool,
        offsets: Vec<ffi::FfiConsumerOffset>,
    ) -> ffi::FfiConsumerOffsetsResult {
        commit_response(RUNTIME.block_on(async {
            self.check_delivery().map_err(OffsetCommitError::Rejected)?;
            let values = commit_offsets(offsets).map_err(OffsetCommitError::Rejected)?;
            with_commit_scanner!(
                &self.scanner,
                s,
                if current {
                    s.commit_sync().await
                } else {
                    s.commit_offsets_sync(values).await
                }
            )
        }))
    }
}

// The closure exclusively owns this callback; the C++ trampoline contains exceptions.
unsafe impl Send for ffi::CommitCallback {}

fn commit_offsets(
    values: Vec<ffi::FfiConsumerOffset>,
) -> fcore::error::Result<HashMap<TableBucket, OffsetAndMetadata>> {
    let mut result = HashMap::new();
    for value in values {
        let key = bucket(&value);
        if result
            .insert(
                key,
                OffsetAndMetadata {
                    offset: value.offset,
                    metadata: value.has_metadata.then_some(value.metadata),
                },
            )
            .is_some()
        {
            return Err(fcore::error::Error::IllegalArgument {
                message: "Duplicate offset bucket".into(),
            });
        }
    }
    Ok(result)
}

fn commit_response(
    result: std::result::Result<fcore::client::OffsetCommitResult, OffsetCommitError>,
) -> ffi::FfiConsumerOffsetsResult {
    match result {
        Ok(offsets) => ffi::FfiConsumerOffsetsResult::success(
            offsets
                .into_iter()
                .map(|(bucket, outcome)| {
                    let unknown = matches!(&outcome, OffsetCommitOutcome::Unknown(_));
                    let result = match outcome {
                        OffsetCommitOutcome::Committed => ok_result(),
                        OffsetCommitOutcome::Rejected(error)
                        | OffsetCommitOutcome::Unknown(error) => ffi::FfiResult {
                            error_code: error.code,
                            error_message: error.message,
                        },
                    };
                    entry(bucket, None, result, unknown)
                })
                .collect(),
        ),
        Err(error) => ffi::FfiConsumerOffsetsResult::failure(error),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rewind_guard_is_distinct_from_an_unknown_write() {
        let refused = ffi::FfiConsumerOffsetsResult::failure(OffsetCommitError::NeedsRecovery);
        assert!(refused.needs_recovery && !refused.unknown);
        let unknown = ffi::FfiConsumerOffsetsResult::failure(OffsetCommitError::Unknown(
            fcore::error::Error::IllegalArgument {
                message: "test".into(),
            },
        ));
        assert!(unknown.unknown && !unknown.needs_recovery);
    }
}
