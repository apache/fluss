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

use crate::*;
use fcore::client::{OffsetCommitError as CoreCommitError, OffsetCommitOutcome};
use std::collections::HashMap;

/// Saved next offset and optional metadata. None differs from an empty string.
#[pyclass(from_py_object, get_all)]
#[derive(Clone)]
pub struct OffsetAndMetadata {
    pub offset: i64,
    pub metadata: Option<String>,
}
#[pymethods]
impl OffsetAndMetadata {
    #[new]
    #[pyo3(signature=(offset, metadata=None))]
    fn new(offset: i64, metadata: Option<String>) -> Self {
        Self { offset, metadata }
    }
}

/// status is success, rejected, unknown, or needs_recovery. Check every bucket as well.
#[pyclass(from_py_object, get_all)]
#[derive(Clone)]
pub struct OffsetOperationOutcome {
    pub status: String,
    pub error_code: Option<i32>,
    pub message: String,
}
impl OffsetOperationOutcome {
    pub(crate) fn success() -> Self {
        Self {
            status: "success".into(),
            error_code: None,
            message: String::new(),
        }
    }
}
#[pyclass(get_all)]
pub struct OffsetCommitResult {
    pub request: OffsetOperationOutcome,
    pub buckets: HashMap<TableBucket, OffsetOperationOutcome>,
}

pub(crate) fn values(
    offsets: Vec<(TableBucket, OffsetAndMetadata)>,
) -> PyResult<HashMap<fcore::metadata::TableBucket, fcore::client::OffsetAndMetadata>> {
    let mut result = HashMap::new();
    for (bucket, offset) in offsets {
        if result
            .insert(
                bucket.to_core(),
                fcore::client::OffsetAndMetadata {
                    offset: offset.offset,
                    metadata: offset.metadata,
                },
            )
            .is_some()
        {
            return Err(FlussError::new_err("Duplicate consumer offset bucket"));
        }
    }
    Ok(result)
}

pub(crate) fn commit_result(
    result: Result<fcore::client::OffsetCommitResult, CoreCommitError>,
) -> OffsetCommitResult {
    let (status, error) = match result {
        Ok(results) | Err(CoreCommitError::BucketFailures(results)) => {
            return OffsetCommitResult {
                request: OffsetOperationOutcome::success(),
                buckets: results
                    .into_iter()
                    .map(|(bucket, result)| {
                        (
                            TableBucket::from_core(bucket),
                            match result {
                                OffsetCommitOutcome::Committed => OffsetOperationOutcome::success(),
                                OffsetCommitOutcome::Rejected(error) => OffsetOperationOutcome {
                                    status: "rejected".into(),
                                    error_code: Some(error.code),
                                    message: error.message,
                                },
                                OffsetCommitOutcome::Unknown(error) => OffsetOperationOutcome {
                                    status: "unknown".into(),
                                    error_code: Some(error.code),
                                    message: error.message,
                                },
                            },
                        )
                    })
                    .collect(),
            };
        }
        Err(error @ CoreCommitError::Rejected(_)) => ("rejected", error),
        Err(error @ CoreCommitError::Unknown(_)) => ("unknown", error),
        Err(error @ CoreCommitError::NeedsRecovery) => ("needs_recovery", error),
    };
    let error_code = match &error {
        CoreCommitError::Rejected(fcore::error::Error::FlussAPIError { api_error })
        | CoreCommitError::Unknown(fcore::error::Error::FlussAPIError { api_error }) => {
            Some(api_error.code)
        }
        _ => None,
    };
    OffsetCommitResult {
        request: OffsetOperationOutcome {
            status: status.into(),
            error_code,
            message: error.to_string(),
        },
        buckets: HashMap::new(),
    }
}

pub(crate) fn saved(
    offsets: HashMap<fcore::metadata::TableBucket, Option<fcore::client::OffsetAndMetadata>>,
) -> HashMap<TableBucket, Option<OffsetAndMetadata>> {
    offsets
        .into_iter()
        .map(|(bucket, value)| {
            (
                TableBucket::from_core(bucket),
                value.map(|value| OffsetAndMetadata {
                    offset: value.offset,
                    metadata: value.metadata,
                }),
            )
        })
        .collect()
}

impl crate::table::ScannerKind {
    pub(crate) fn enqueue(
        &self,
        py: Python<'_>,
        callback: Py<PyAny>,
        offsets: Option<Vec<(TableBucket, OffsetAndMetadata)>>,
    ) -> PyResult<()> {
        if !callback.bind(py).is_callable() {
            return Err(pyo3::exceptions::PyTypeError::new_err(
                "callback must be callable",
            ));
        }
        let offsets = offsets.map(values).transpose()?;
        let done = move |result| {
            Python::attach(|py| {
                if let Err(err) = callback.call1(py, (commit_result(result),)) {
                    err.write_unraisable(py, Some(callback.bind(py)));
                }
            })
        };
        let _guard = TOKIO_RUNTIME.enter();
        match self {
            Self::Record(s) => match offsets {
                Some(v) => s.commit_offsets_async(v, done),
                None => s.commit_async(done),
            },
            Self::Batch(s) => match offsets {
                Some(v) => s.commit_offsets_async(v, done),
                None => s.commit_async(done),
            },
        }
        .map_err(|error| FlussError::from_core_error(&error))
    }

    pub(crate) fn commit_sync(
        &self,
        py: Python<'_>,
        offsets: Option<Vec<(TableBucket, OffsetAndMetadata)>>,
    ) -> PyResult<OffsetCommitResult> {
        let offsets = offsets.map(values).transpose()?;
        Ok(py.detach(|| {
            commit_result(TOKIO_RUNTIME.block_on(async {
                match self {
                    Self::Record(s) => match offsets {
                        Some(v) => s.commit_offsets_sync(v).await,
                        None => s.commit_sync().await,
                    },
                    Self::Batch(s) => match offsets {
                        Some(v) => s.commit_offsets_sync(v).await,
                        None => s.commit_sync().await,
                    },
                }
            }))
        }))
    }
}

pub(crate) struct PollDelivery(Option<Py<PyAny>>);

impl PollDelivery {
    pub(crate) fn new(enabled: bool) -> PyResult<Self> {
        Python::attach(|py| {
            Ok(Self(if enabled {
                Some(
                    py.import("fluss._delivery")?
                        .getattr("PollDelivery")?
                        .call0()?
                        .unbind(),
                )
            } else {
                None
            }))
        })
    }

    pub(crate) fn check(&self, py: Python<'_>) -> PyResult<()> {
        if let Some(state) = &self.0 {
            state.bind(py).call_method0("check")?;
        }
        Ok(())
    }

    pub(crate) fn poll<'py>(
        &self,
        py: Python<'py>,
        start: impl FnOnce() -> PyResult<Bound<'py, PyAny>>,
    ) -> PyResult<Bound<'py, PyAny>> {
        let Some(state) = &self.0 else { return start() };
        let state = state.bind(py);
        state.call_method0("begin")?;
        state.call_method1("deliver", (start()?,))
    }
}
