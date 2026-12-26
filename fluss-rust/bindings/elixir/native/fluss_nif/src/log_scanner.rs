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

use crate::RUNTIME;
use crate::async_nif;
use crate::atoms::{self, NifFlussError, client_err, to_nif_err};
use crate::row_convert;
use crate::table::TableResource;
use fluss::client::{EARLIEST_OFFSET, LATEST_OFFSET, LogScanner};
use fluss::error::Error;
use fluss::metadata::{Column, TableBucket};
use fluss::record::{ChangeType, ScanRecords};
use rustler::env::OwnedEnv;
use rustler::{Atom, Encoder, Env, LocalPid, Monitor, NifStruct, ResourceArc, Term};
use std::collections::HashMap;
use std::panic::AssertUnwindSafe;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Mutex, MutexGuard};
use std::time::Duration;
use tokio::task::AbortHandle;

pub struct LogScannerResource {
    pub inner: LogScanner,
    pub columns: Vec<Column>,
    table_id: i64,
    /// Set while a poll runs; core's scanner is single-consumer.
    polling: AtomicBool,
    running_poll: Mutex<Option<RunningPoll>>,
}

/// The running poll's monitor on its caller, and the handle to cancel it.
struct RunningPoll {
    monitor: Monitor,
    abort: AbortHandle,
}

impl LogScannerResource {
    fn running_poll(&self) -> MutexGuard<'_, Option<RunningPoll>> {
        self.running_poll
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }
}

impl std::panic::RefUnwindSafe for LogScannerResource {}

#[rustler::resource_impl]
impl rustler::Resource for LogScannerResource {
    const IMPLEMENTS_DOWN: bool = true;

    /// The polling process exited: cancel its poll, so the scanner is free at once.
    fn down<'a>(&'a self, _env: Env<'a>, _pid: LocalPid, monitor: Monitor) {
        let mut running = self.running_poll();
        // A stale monitor (its poll already finished) must not cancel a newer poll.
        if running.as_ref().is_some_and(|poll| poll.monitor == monitor)
            && let Some(poll) = running.take()
        {
            poll.abort.abort();
        }
    }
}

/// Clears `polling` on drop, also when the poll task panics.
struct PollClaim(ResourceArc<LogScannerResource>);

impl Drop for PollClaim {
    fn drop(&mut self) {
        self.0.polling.store(false, Ordering::Release);
    }
}

#[derive(NifStruct)]
#[module = "Fluss.TableBucket"]
struct NifTableBucket {
    table_id: i64,
    partition_id: Option<i64>,
    bucket_id: i32,
}

impl From<&TableBucket> for NifTableBucket {
    fn from(bucket: &TableBucket) -> Self {
        Self {
            table_id: bucket.table_id(),
            partition_id: bucket.partition_id(),
            bucket_id: bucket.bucket_id(),
        }
    }
}

#[derive(NifStruct)]
#[module = "Fluss.ScanRecords"]
struct NifScanRecords<'a> {
    records: Term<'a>,
    next_offsets: Term<'a>,
}

#[rustler::nif]
fn log_scanner_new(
    table: ResourceArc<TableResource>,
) -> Result<ResourceArc<LogScannerResource>, rustler::Error> {
    let _guard = RUNTIME.enter();
    let (inner, columns, table_id) = table.with_table(|t| {
        let inner = t.new_scan().create_log_scanner().map_err(to_nif_err)?;
        let info = t.get_table_info();
        Ok((inner, info.schema.columns().to_vec(), info.table_id))
    })?;
    Ok(ResourceArc::new(LogScannerResource {
        inner,
        columns,
        table_id,
        polling: AtomicBool::new(false),
        running_poll: Mutex::new(None),
    }))
}

/// Checks the table ids of `Fluss.TableBucket` keys against the scanner's table.
#[rustler::nif]
fn log_scanner_check_table_ids(
    scanner: ResourceArc<LogScannerResource>,
    table_ids: Vec<i64>,
) -> Result<Atom, rustler::Error> {
    match table_ids.iter().find(|id| **id != scanner.table_id) {
        Some(id) => Err(client_err(format!(
            "the offsets are for table id {id}, but the scanner's table id is {}",
            scanner.table_id
        ))),
        None => Ok(atoms::ok()),
    }
}

#[rustler::nif]
fn log_scanner_subscribe<'a>(
    env: Env<'a>,
    scanner: ResourceArc<LogScannerResource>,
    bucket: i32,
    offset: i64,
) -> Term<'a> {
    async_nif::spawn_task(
        env,
        async move { scanner.inner.subscribe(bucket, offset).await },
    )
}

#[rustler::nif]
fn log_scanner_subscribe_buckets<'a>(
    env: Env<'a>,
    scanner: ResourceArc<LogScannerResource>,
    bucket_offsets: HashMap<i32, i64>,
) -> Term<'a> {
    async_nif::spawn_task(env, async move {
        scanner.inner.subscribe_buckets(&bucket_offsets).await
    })
}

#[rustler::nif]
fn log_scanner_subscribe_partition<'a>(
    env: Env<'a>,
    scanner: ResourceArc<LogScannerResource>,
    partition_id: i64,
    bucket: i32,
    offset: i64,
) -> Term<'a> {
    async_nif::spawn_task(env, async move {
        scanner
            .inner
            .subscribe_partition(partition_id, bucket, offset)
            .await
    })
}

#[rustler::nif]
fn log_scanner_subscribe_partition_buckets<'a>(
    env: Env<'a>,
    scanner: ResourceArc<LogScannerResource>,
    partition_bucket_offsets: HashMap<(i64, i32), i64>,
) -> Term<'a> {
    async_nif::spawn_task(env, async move {
        scanner
            .inner
            .subscribe_partition_buckets(&partition_bucket_offsets)
            .await
    })
}

#[rustler::nif]
fn log_scanner_unsubscribe<'a>(
    env: Env<'a>,
    scanner: ResourceArc<LogScannerResource>,
    bucket: i32,
) -> Term<'a> {
    async_nif::spawn_task(env, async move { scanner.inner.unsubscribe(bucket).await })
}

#[rustler::nif]
fn log_scanner_unsubscribe_partition<'a>(
    env: Env<'a>,
    scanner: ResourceArc<LogScannerResource>,
    partition_id: i64,
    bucket: i32,
) -> Term<'a> {
    async_nif::spawn_task(env, async move {
        scanner
            .inner
            .unsubscribe_partition(partition_id, bucket)
            .await
    })
}

/// Starts a poll; returns its reply ref.
#[rustler::nif]
fn log_scanner_poll<'a>(
    env: Env<'a>,
    scanner: ResourceArc<LogScannerResource>,
    timeout_ms: u64,
) -> Result<Term<'a>, rustler::Error> {
    if scanner
        .polling
        .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
        .is_err()
    {
        return Err(client_err("a poll is already in progress on this scanner"));
    }
    let claim = PollClaim(scanner.clone());

    let pid = env.pid();
    let ref_term: Term<'a> = *env.make_ref();
    let mut msg_env = OwnedEnv::new();
    let saved_ref = msg_env.save(ref_term);

    // Its own task: a panic becomes a poll error, and `down` can cancel it.
    let polled = scanner.clone();
    let poll_task =
        RUNTIME.spawn(async move { polled.inner.poll(Duration::from_millis(timeout_ms)).await });
    // The monitor is stored after it's created. That's safe only because this is a normal
    // (not dirty) NIF: the caller can't exit until the NIF returns, so `down` can't run in
    // between and miss the stored poll.
    match scanner.monitor(Some(env), &pid) {
        Some(monitor) => {
            *scanner.running_poll() = Some(RunningPoll {
                monitor,
                abort: poll_task.abort_handle(),
            })
        }
        // The caller isn't alive.
        None => poll_task.abort(),
    }

    RUNTIME.spawn(async move {
        let result = poll_task.await.unwrap_or_else(|error| {
            let message = if error.is_cancelled() {
                "poll cancelled: the polling process exited"
            } else {
                "poll panicked"
            };
            Err(Error::UnexpectedError {
                message: message.to_string(),
                source: None,
            })
        });
        // Unlock before demonitoring: `down` takes the same lock.
        let finished = scanner.running_poll().take();
        if let Some(poll) = finished {
            scanner.demonitor(None, &poll.monitor);
        }
        // Released before replying, so polling again on receipt works.
        drop(claim);
        let _ = msg_env.send_and_clear(&pid, |env| {
            let r = saved_ref.load(env);
            let encoded = match result {
                Ok(scan_records) => std::panic::catch_unwind(AssertUnwindSafe(|| {
                    encode_scan_records(env, scan_records, &scanner.columns)
                }))
                .unwrap_or_else(|_| Err("poll reply encoding panicked".to_string()))
                .map_err(NifFlussError::client),
                Err(e) => Err(NifFlussError::from_core(&e)),
            };
            match encoded {
                Ok(records) => (atoms::fluss_records(), r, records).encode(env),
                Err(error) => (atoms::fluss_poll_error(), r, error).encode(env),
            }
        });
    });

    Ok(ref_term)
}

fn encode_scan_records<'a>(
    env: Env<'a>,
    scan_records: ScanRecords,
    columns: &[Column],
) -> Result<Term<'a>, String> {
    let column_atoms = row_convert::intern_column_atoms(env, columns);
    let mut next_offsets = Vec::new();
    let mut records = Vec::new();

    // Buckets with a consumed offset are also `records` keys.
    for bucket in scan_records.records_by_buckets().keys() {
        if let Some(offset) = scan_records.consumed_up_to_offset(bucket) {
            next_offsets.push((NifTableBucket::from(bucket).encode(env), offset.encode(env)));
        }
    }

    for (bucket, bucket_records) in scan_records.into_records_by_buckets() {
        let mut encoded = Vec::with_capacity(bucket_records.len());
        for record in bucket_records {
            let row_map = row_convert::row_to_term(env, record.row(), columns, &column_atoms)
                .map_err(|e| format!("failed to convert row at offset {}: {e}", record.offset()))?;
            let change_type_atom = match record.change_type() {
                ChangeType::AppendOnly => atoms::append_only(),
                ChangeType::Insert => atoms::insert(),
                ChangeType::UpdateBefore => atoms::update_before(),
                ChangeType::UpdateAfter => atoms::update_after(),
                ChangeType::Delete => atoms::delete(),
            };
            let record_map = Term::map_from_pairs(
                env,
                &[
                    (atoms::offset().encode(env), record.offset().encode(env)),
                    (
                        atoms::timestamp().encode(env),
                        record.timestamp().encode(env),
                    ),
                    (
                        atoms::change_type().encode(env),
                        change_type_atom.encode(env),
                    ),
                    (atoms::row().encode(env), row_map),
                ],
            )
            .map_err(|_| "failed to create record map".to_string())?;
            encoded.push(record_map);
        }
        records.push((
            NifTableBucket::from(&bucket).encode(env),
            encoded.encode(env),
        ));
    }

    let to_map = |pairs: &[(Term<'a>, Term<'a>)]| {
        Term::map_from_pairs(env, pairs).map_err(|_| "failed to create bucket map".to_string())
    };
    Ok(NifScanRecords {
        records: to_map(&records)?,
        next_offsets: to_map(&next_offsets)?,
    }
    .encode(env))
}

#[rustler::nif]
fn earliest_offset() -> i64 {
    EARLIEST_OFFSET
}

#[rustler::nif]
fn latest_offset() -> i64 {
    LATEST_OFFSET
}
