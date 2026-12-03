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

use crate::admin::AdminResource;
use crate::table::TableResource;
use crate::{RUNTIME, async_nif, atoms};
use fluss::client::{
    ConsumerGroupOptions, LogScanner, OffsetAndMetadata, OffsetCommitError, OffsetCommitOutcome,
};
use fluss::metadata::{TableBucket, TableInfo};
use rustler::{Encoder, Env, NifMap, NifUnitEnum, ResourceArc, Term};
use std::collections::HashMap;
use std::time::Duration;

type Bucket = (i64, Option<i64>, i32);
type SavedOffset = (i64, Option<String>);
fn bucket(value: Bucket) -> TableBucket {
    TableBucket::new_with_partition(value.0, value.1, value.2)
}
fn bucket_value(value: TableBucket) -> Bucket {
    (value.table_id(), value.partition_id(), value.bucket_id())
}
fn invalid(message: &str) -> fluss::error::Error {
    fluss::error::Error::IllegalArgument {
        message: message.into(),
    }
}

#[derive(NifUnitEnum)]
pub enum Status {
    Success,
    Rejected,
    Unknown,
    NeedsRecovery,
}
#[derive(NifMap)]
pub struct Outcome {
    status: Status,
    error_code: Option<i32>,
    message: String,
}
impl Outcome {
    fn success() -> Self {
        Self {
            status: Status::Success,
            error_code: None,
            message: String::new(),
        }
    }
}
#[derive(NifMap)]
pub struct CommitResult {
    request: Outcome,
    buckets: HashMap<Bucket, Outcome>,
}
fn commit_result(
    result: Result<fluss::client::OffsetCommitResult, OffsetCommitError>,
) -> CommitResult {
    let (status, error) = match result {
        Ok(results) | Err(OffsetCommitError::BucketFailures(results)) => {
            return CommitResult {
                request: Outcome::success(),
                buckets: results
                    .into_iter()
                    .map(|(bucket, result)| {
                        (
                            bucket_value(bucket),
                            match result {
                                OffsetCommitOutcome::Committed => Outcome::success(),
                                OffsetCommitOutcome::Rejected(error) => Outcome {
                                    status: Status::Rejected,
                                    error_code: Some(error.code),
                                    message: error.message,
                                },
                                OffsetCommitOutcome::Unknown(error) => Outcome {
                                    status: Status::Unknown,
                                    error_code: Some(error.code),
                                    message: error.message,
                                },
                            },
                        )
                    })
                    .collect(),
            };
        }
        Err(error @ OffsetCommitError::Rejected(_)) => (Status::Rejected, error),
        Err(error @ OffsetCommitError::Unknown(_)) => (Status::Unknown, error),
        Err(error @ OffsetCommitError::NeedsRecovery) => (Status::NeedsRecovery, error),
    };
    let error_code = match &error {
        OffsetCommitError::Rejected(fluss::error::Error::FlussAPIError { api_error })
        | OffsetCommitError::Unknown(fluss::error::Error::FlussAPIError { api_error }) => {
            Some(api_error.code)
        }
        _ => None,
    };
    CommitResult {
        request: Outcome {
            status,
            error_code,
            message: error.to_string(),
        },
        buckets: HashMap::new(),
    }
}
fn values(
    offsets: Vec<(Bucket, SavedOffset)>,
) -> fluss::error::Result<HashMap<TableBucket, OffsetAndMetadata>> {
    let mut values = HashMap::new();
    for (key, (offset, metadata)) in offsets {
        if values
            .insert(bucket(key), OffsetAndMetadata { offset, metadata })
            .is_some()
        {
            return Err(invalid("Duplicate consumer offset bucket"));
        }
    }
    Ok(values)
}
#[derive(Default)]
struct Delivery {
    owner: Option<rustler::LocalPid>,
    pending: bool,
}

impl Delivery {
    fn check(&self, pid: rustler::LocalPid) -> fluss::error::Result<()> {
        if self.owner.is_some_and(|owner| owner != pid) {
            return Err(invalid(
                "Continue from the process that polled this scanner, or create a new scanner",
            ));
        }
        if self.pending {
            return Err(invalid(
                "Await the poll reply before continuing; recreate the scanner if delivery failed",
            ));
        }
        Ok(())
    }
}

pub struct ConsumerScannerResource {
    delivery: std::sync::Mutex<Delivery>,
    inner: LogScanner,
    table_info: TableInfo,
}
impl std::panic::RefUnwindSafe for ConsumerScannerResource {}
#[rustler::resource_impl]
impl rustler::Resource for ConsumerScannerResource {}

#[derive(NifMap)]
struct GroupOptions {
    group_id: String,
    timeout_ms: u64,
}

#[rustler::nif]
fn consumer_scanner_new(
    env: Env<'_>,
    table: ResourceArc<TableResource>,
    options: GroupOptions,
) -> Term<'_> {
    async_nif::spawn_task_with_result(env, async move {
        let inner = table.with_table(|t| {
            t.new_scan()
                .with_consumer_group(ConsumerGroupOptions {
                    group_id: options.group_id,
                    timeout: Duration::from_millis(options.timeout_ms),
                })?
                .create_log_scanner()
        })?;
        Ok(ResourceArc::new(ConsumerScannerResource {
            inner,
            table_info: table.table_info.clone(),
            delivery: Default::default(),
        }))
    })
}
#[rustler::nif]
fn consumer_scanner_subscribe_from_committed(
    env: Env<'_>,
    scanner: ResourceArc<ConsumerScannerResource>,
    buckets: Vec<Bucket>,
) -> Term<'_> {
    async_nif::spawn_task(env, async move {
        scanner
            .inner
            .subscribe_buckets_from_committed(&buckets.into_iter().map(bucket).collect::<Vec<_>>())
    })
}
#[rustler::nif]
fn consumer_scanner_subscribe(
    env: Env<'_>,
    scanner: ResourceArc<ConsumerScannerResource>,
    value: Bucket,
    offset: i64,
) -> Term<'_> {
    async_nif::spawn_task(env, async move {
        if value.0 != scanner.table_info.table_id {
            return Err(invalid("Bucket belongs to another table"));
        }
        match value.1 {
            Some(p) => scanner.inner.subscribe_partition(p, value.2, offset).await,
            None => scanner.inner.subscribe(value.2, offset).await,
        }
    })
}
#[rustler::nif]
fn consumer_scanner_unsubscribe(
    env: Env<'_>,
    scanner: ResourceArc<ConsumerScannerResource>,
    value: Bucket,
) -> Term<'_> {
    async_nif::spawn_task(env, async move {
        if value.0 != scanner.table_info.table_id {
            return Err(invalid("Bucket belongs to another table"));
        }
        match value.1 {
            Some(p) => scanner.inner.unsubscribe_partition(p, value.2).await,
            None => scanner.inner.unsubscribe(value.2).await,
        }
    })
}
#[rustler::nif]
fn consumer_scanner_commit(
    env: Env<'_>,
    scanner: ResourceArc<ConsumerScannerResource>,
    offsets: Option<Vec<(Bucket, SavedOffset)>>,
    sync: bool,
) -> Term<'_> {
    let checked = scanner
        .delivery
        .lock()
        .unwrap()
        .check(env.pid())
        .and_then(|()| offsets.map(values).transpose());
    if sync {
        return async_nif::spawn_task_with_result(env, async move {
            let result = match checked {
                Ok(None) => scanner.inner.commit_sync().await,
                Ok(Some(v)) => scanner.inner.commit_offsets_sync(v).await,
                Err(error) => Err(OffsetCommitError::Rejected(error)),
            };
            Ok(commit_result(result))
        });
    }
    let _guard = RUNTIME.enter();
    let (tx, rx) = tokio::sync::oneshot::channel();
    let done = move |result| {
        let _ = tx.send(result);
    };
    let queued = checked.and_then(|offsets| match offsets {
        None => scanner.inner.commit_async(done),
        Some(v) => scanner.inner.commit_offsets_async(v, done),
    });
    async_nif::spawn_task_with_result(env, async move {
        match queued {
            Err(error) => Ok(commit_result(Err(OffsetCommitError::Rejected(error)))),
            Ok(()) => {
                rx.await
                    .map(commit_result)
                    .map_err(|_| fluss::error::Error::IllegalArgument {
                        message: "Scanner dropped before commit callback delivery".into(),
                    })
            }
        }
    })
}
#[rustler::nif]
fn consumer_scanner_poll(
    env: Env<'_>,
    scanner: ResourceArc<ConsumerScannerResource>,
    timeout_ms: u64,
) -> rustler::Atom {
    let pid = env.pid();
    {
        let mut state = scanner.delivery.lock().unwrap();
        if let Err(error) = state.check(pid) {
            let _ = env.send(
                &pid,
                (
                    atoms::fluss_poll_error(),
                    atoms::NifFlussError::from_core(&error),
                ),
            );
            return atoms::ok();
        }
        state.owner = Some(pid);
        state.pending = true;
    }
    RUNTIME.spawn(async move {
        let result = scanner.inner.poll(Duration::from_millis(timeout_ms)).await;
        let mut owned = rustler::env::OwnedEnv::new();
        let (message, can_continue) = owned.run(|env| {
            let (term, can_continue) = match result {
                Err(error) => (
                    (
                        atoms::fluss_poll_error(),
                        atoms::NifFlussError::from_core(&error),
                    )
                        .encode(env),
                    false,
                ),
                Ok(records) => match encode_records(env, records, &scanner.table_info) {
                    Ok(records) => ((atoms::fluss_records(), records).encode(env), true),
                    Err(message) => (
                        (
                            atoms::fluss_poll_error(),
                            atoms::NifFlussError::client(message),
                        )
                            .encode(env),
                        false,
                    ),
                },
            };
            (owned.save(term), can_continue)
        });
        // Publish the reply and release the next poll/commit together.
        let mut state = scanner.delivery.lock().unwrap();
        if owned.send_and_clear(&pid, |env| message.load(env)).is_ok() && can_continue {
            state.pending = false;
        }
    });
    atoms::ok()
}
fn encode_records<'a>(
    env: Env<'a>,
    records: fluss::record::ScanRecords,
    info: &TableInfo,
) -> Result<Vec<Term<'a>>, String> {
    let mut result = Vec::new();
    let buckets = records.into_records_by_buckets();
    let schema = info.schema.columns();
    let column_atoms = crate::row_convert::intern_column_atoms(env, schema);
    for (bucket, records) in buckets {
        let key = bucket_value(bucket);
        for record in records {
            let encoded = crate::log_scanner::encode_record(env, &record, schema, &column_atoms)?;
            result.push(
                encoded
                    .map_put(atoms::table_bucket(), key)
                    .map_err(|_| "Failed to encode table bucket".to_string())?,
            );
        }
    }
    Ok(result)
}

#[rustler::nif]
fn admin_get_consumer_offsets(
    env: Env<'_>,
    admin: ResourceArc<AdminResource>,
    group: String,
    buckets: Vec<Bucket>,
) -> Term<'_> {
    async_nif::spawn_task_with_result(env, async move {
        admin
            .inner
            .get_consumer_offsets(&group, &buckets.into_iter().map(bucket).collect::<Vec<_>>())
            .await
            .map(|values| {
                values
                    .into_iter()
                    .map(|(key, value)| (bucket_value(key), value.map(|v| (v.offset, v.metadata))))
                    .collect::<HashMap<_, _>>()
            })
    })
}
