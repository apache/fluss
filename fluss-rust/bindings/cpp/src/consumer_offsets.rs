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
use fcore::client::{
    DeleteConsumerError, DeleteConsumerResult, OffsetAndMetadata, OffsetCommitError,
    OffsetCommitOutcome,
};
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
                OffsetCommitError::NeedsRecovery => client_err(error.to_string()),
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
    pub(super) fn subscribe_from_committed(
        &self,
        buckets: Vec<ffi::FfiConsumerOffset>,
    ) -> ffi::FfiResult {
        let buckets: Vec<_> = buckets.iter().map(bucket).collect();
        to_ffi_result(with_commit_scanner!(
            &self.scanner,
            s,
            s.subscribe_buckets_from_committed(&buckets)
        ))
    }

    pub(super) fn begin_commit(
        &self,
        current: bool,
        offsets: Vec<ffi::FfiConsumerOffset>,
        mut callback: cxx::UniquePtr<ffi::CommitCallback>,
    ) -> ffi::FfiResult {
        let _enter = RUNTIME.enter();
        let result = commit_offsets(offsets).and_then(|values| {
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
        to_ffi_result(result)
    }

    pub(super) fn commit_sync(
        &self,
        current: bool,
        offsets: Vec<ffi::FfiConsumerOffset>,
    ) -> ffi::FfiConsumerOffsetsResult {
        commit_response(RUNTIME.block_on(async {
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

impl ffi::FfiConsumerGroupOptions {
    pub(super) fn core_options(&self) -> fcore::error::Result<fcore::client::ConsumerGroupOptions> {
        Ok(fcore::client::ConsumerGroupOptions {
            group_id: self.group_id.clone(),
            timeout: Duration::from_millis(self.timeout_ms),
            auto_commit_enabled: self.auto_commit_enabled,
            auto_commit_interval: Duration::from_millis(self.auto_commit_ms),
            auto_offset_reset: self.auto_offset_reset.parse().map_err(|_| {
                fcore::error::Error::IllegalArgument {
                    message: format!(
                        "Invalid auto_offset_reset {:?}; expected earliest, latest or none",
                        self.auto_offset_reset
                    ),
                }
            })?,
        })
    }
}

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

impl Admin {
    pub(super) fn list_consumer_group_offsets(
        &self,
        group_id: &str,
    ) -> ffi::FfiConsumerOffsetsResult {
        match RUNTIME.block_on(self.inner.list_consumer_group_offsets(group_id)) {
            Ok(offsets) => ffi::FfiConsumerOffsetsResult::success(
                offsets
                    .into_iter()
                    .map(|(bucket, value)| entry(bucket, Some(value), ok_result(), false))
                    .collect(),
            ),
            Err(error) => {
                ffi::FfiConsumerOffsetsResult::failure(OffsetCommitError::Rejected(error))
            }
        }
    }
    pub(super) fn alter_consumer_group_offsets(
        &self,
        group_id: &str,
        values: Vec<ffi::FfiConsumerOffset>,
    ) -> ffi::FfiConsumerOffsetsResult {
        let result = RUNTIME.block_on(async {
            self.inner
                .alter_consumer_group_offsets(
                    group_id,
                    commit_offsets(values).map_err(OffsetCommitError::Rejected)?,
                )
                .await
        });
        commit_response(result)
    }
    pub(super) fn delete_consumer_group_offsets(
        &self,
        group_id: &str,
        values: Vec<ffi::FfiConsumerOffset>,
    ) -> ffi::FfiConsumerOffsetsResult {
        let buckets: Vec<_> = values.iter().map(bucket).collect();
        let response =
            RUNTIME.block_on(self.inner.delete_consumer_group_offsets(group_id, &buckets));
        let (result, unknown, offsets) = delete_response(response, |bucket, result, unknown| {
            entry(bucket, None, result, unknown)
        });
        ffi::FfiConsumerOffsetsResult {
            result,
            unknown,
            offsets,
            needs_recovery: false,
        }
    }
    pub(super) fn list_consumer_groups(&self) -> ffi::FfiConsumerGroupsResult {
        match RUNTIME.block_on(self.inner.list_consumer_groups()) {
            Ok(groups) => ffi::FfiConsumerGroupsResult {
                result: ok_result(),
                groups: groups
                    .into_iter()
                    .map(|group_id| ffi::FfiConsumerGroupResult {
                        group_id,
                        result: ok_result(),
                        unknown: false,
                    })
                    .collect(),
            },
            Err(error) => ffi::FfiConsumerGroupsResult {
                result: err_from_core_error(&error),
                groups: Vec::new(),
            },
        }
    }
    pub(super) fn delete_consumer_groups(
        &self,
        groups: Vec<String>,
    ) -> ffi::FfiConsumerGroupsResult {
        let response = RUNTIME.block_on(self.inner.delete_consumer_groups(&groups));
        let (result, _, groups) = delete_response(response, |group_id, result, unknown| {
            ffi::FfiConsumerGroupResult {
                group_id,
                result,
                unknown,
            }
        });
        ffi::FfiConsumerGroupsResult { result, groups }
    }
}

fn delete_response<K: std::fmt::Debug, T>(
    response: Result<DeleteConsumerResult<K>, DeleteConsumerError<K>>,
    entry: impl Fn(K, ffi::FfiResult, bool) -> T,
) -> (ffi::FfiResult, bool, Vec<T>) {
    let outcomes = match response {
        Ok(outcomes) | Err(DeleteConsumerError::ItemFailures(outcomes)) => outcomes,
        Err(DeleteConsumerError::Request(error)) => {
            let (result, unknown) = deletion_status(Err(error));
            return (result, unknown, Vec::new());
        }
    };
    let mut result = ok_result();
    let mut unknown = false;
    let entries = outcomes
        .into_iter()
        .map(|(key, outcome)| {
            let (item, item_unknown) = deletion_status(outcome);
            if result.error_code == 0 && item.error_code != 0 {
                result = err_result(item.error_code, item.error_message.clone());
            }
            unknown |= item_unknown;
            entry(key, item, item_unknown)
        })
        .collect();
    (result, unknown, entries)
}

fn deletion_status(result: std::result::Result<(), OffsetCommitError>) -> (ffi::FfiResult, bool) {
    match result {
        Ok(()) => (ok_result(), false),
        Err(error) => {
            let value = ffi::FfiConsumerOffsetsResult::failure(error);
            (value.result, value.unknown)
        }
    }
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
                        | OffsetCommitOutcome::Unknown(error) => {
                            err_result(error.code, error.message)
                        }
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
    fn partial_delete_crosses_the_bridge_with_its_status_and_entries() {
        let timeout = fcore::rpc::FlussError::RequestTimeOut.to_api_error(None);
        let response = Err(DeleteConsumerError::ItemFailures(HashMap::from([
            (0, Ok(())),
            (1, Err(OffsetCommitError::Unknown(timeout.into()))),
        ])));
        let (status, unknown, mut entries) = delete_response(response, |id, status, unknown| {
            (id, status.error_code, unknown)
        });
        let code = fcore::rpc::FlussError::RequestTimeOut.code();
        assert_eq!(status.error_code, code);
        assert!(unknown);
        entries.sort_unstable();
        assert_eq!(entries, [(0, 0, false), (1, code, true)]);
    }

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
