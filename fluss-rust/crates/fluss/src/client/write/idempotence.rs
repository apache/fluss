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

use crate::client::write::batch::WriteBatch;
use crate::metadata::TableBucket;
use crate::record::{NO_BATCH_SEQUENCE, NO_WRITER_ID};
use crate::rpc::FlussError;
use log::{debug, info, warn};
use parking_lot::Mutex;
use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicI64, Ordering};

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RecoveryCause {
    pub error: FlussError,
    pub message: String,
}

impl RecoveryCause {
    pub(crate) fn into_error(self) -> crate::error::Error {
        crate::error::Error::FlussAPIError {
            api_error: self.error.to_api_error(Some(self.message)),
        }
    }
}

struct InFlightBatch {
    batch_sequence: i32,
    batch_id: i64,
    delivery_uncertain: bool,
}

struct BucketEntry {
    writer_id: i64,
    next_sequence: i32,
    last_acked_sequence: i32,
    in_flight: Vec<InFlightBatch>,
}

impl BucketEntry {
    fn new() -> Self {
        Self {
            writer_id: NO_WRITER_ID,
            next_sequence: 0,
            last_acked_sequence: -1,
            in_flight: Vec::new(),
        }
    }

    fn sequence_for_batch(&self, batch_id: i64) -> Option<i32> {
        self.in_flight
            .iter()
            .find(|batch| batch.batch_id == batch_id)
            .map(|batch| batch.batch_sequence)
    }

    fn can_recover_writer_id(&self) -> bool {
        for batch in &self.in_flight {
            if batch.delivery_uncertain || batch.batch_sequence <= self.last_acked_sequence {
                return false;
            }
        }
        true
    }

    fn restart_sequences(&mut self, new_writer_id: i64) {
        self.writer_id = new_writer_id;
        self.last_acked_sequence = -1;
        let mut next_sequence = 0;
        for batch in &mut self.in_flight {
            batch.batch_sequence = next_sequence;
            next_sequence += 1;
        }
        self.next_sequence = next_sequence;
    }

    fn writer_state_for_batch(&self, fallback_writer_id: i64, batch_id: i64) -> Option<(i64, i32)> {
        let writer_id = if self.writer_id != NO_WRITER_ID {
            self.writer_id
        } else {
            fallback_writer_id
        };
        self.sequence_for_batch(batch_id)
            .map(|seq| (writer_id, seq))
    }

    fn remove_rejected_tail(&mut self, batch_id: i64, batch_sequence: i32) -> bool {
        if batch_sequence != self.next_sequence - 1 || batch_sequence <= self.last_acked_sequence {
            return false;
        }
        let Some(pos) = self.in_flight.iter().position(|b| b.batch_id == batch_id) else {
            return false;
        };
        if self.in_flight[pos].delivery_uncertain
            || self.in_flight[pos].batch_sequence != batch_sequence
        {
            return false;
        }
        self.in_flight.remove(pos);
        self.next_sequence = batch_sequence;
        true
    }
}

struct IdempotenceState {
    bucket_entries: HashMap<TableBucket, BucketEntry>,
    recovery_cause: Option<RecoveryCause>,
    /// Batch IDs whose latest failure was a bucket-level `OutOfOrderSequenceException`
    /// (including ordinary retries waiting behind an earlier in-flight batch on the same
    /// bucket). Cleared on completion, failure, tail reclamation, removal by ID, non-OOS
    /// retry, recovery completion, or writer reset.
    sequence_rejected_batch_ids: HashSet<i64>,
    /// Writer-lifetime flag: once set (after an RPC may still arrive later or a sequenced
    /// batch is aborted), stays set for the lifetime of this manager because even an ACKed
    /// retry cannot rule out a late arrival under the old writer ID. Contrast with
    /// `InFlightBatch::delivery_uncertain`, which tracks whether that specific batch may
    /// already have been appended.
    writer_id_recovery_blocked: bool,
}

impl IdempotenceState {
    fn new() -> Self {
        Self {
            bucket_entries: HashMap::new(),
            recovery_cause: None,
            sequence_rejected_batch_ids: HashSet::new(),
            writer_id_recovery_blocked: false,
        }
    }

    fn mark_batch_uncertain(&mut self, bucket: &TableBucket, batch_id: i64) {
        if let Some(entry) = self.bucket_entries.get_mut(bucket) {
            if let Some(in_flight) = entry.in_flight.iter_mut().find(|b| b.batch_id == batch_id) {
                in_flight.delivery_uncertain = true;
            }
        }
    }

    fn ensure_can_recover(&self) -> std::result::Result<(), RecoveryCause> {
        let Some(cause) = self.recovery_cause.as_ref() else {
            return Err(RecoveryCause {
                error: FlussError::OutOfOrderSequenceException,
                message: "Writer ID recovery is not active".to_string(),
            });
        };
        if self.writer_id_recovery_blocked
            || !self
                .bucket_entries
                .values()
                .all(BucketEntry::can_recover_writer_id)
        {
            return Err(cause.clone());
        }
        Ok(())
    }
}

pub struct IdempotenceManager {
    writer_id: AtomicI64,
    state: Mutex<IdempotenceState>,
    enabled: bool,
    recover_on_out_of_order_sequence: bool,
    max_in_flight_requests_per_bucket: usize,
}

impl IdempotenceManager {
    pub fn new(
        enabled: bool,
        max_in_flight_requests_per_bucket: usize,
        recover_on_out_of_order_sequence: bool,
    ) -> Self {
        Self {
            writer_id: AtomicI64::new(NO_WRITER_ID),
            state: Mutex::new(IdempotenceState::new()),
            enabled,
            recover_on_out_of_order_sequence,
            max_in_flight_requests_per_bucket,
        }
    }

    pub fn is_enabled(&self) -> bool {
        self.enabled
    }

    pub fn recovery_enabled(&self) -> bool {
        self.enabled && self.recover_on_out_of_order_sequence
    }

    pub fn is_recovering_writer_id(&self) -> bool {
        self.recovery_enabled() && self.state.lock().recovery_cause.is_some()
    }

    pub fn recovery_cause(&self) -> Option<RecoveryCause> {
        self.state.lock().recovery_cause.clone()
    }

    pub fn writer_id(&self) -> i64 {
        self.writer_id.load(Ordering::Acquire)
    }

    pub fn has_writer_id(&self) -> bool {
        self.writer_id() != NO_WRITER_ID
    }

    pub fn is_writer_id_valid(&self) -> bool {
        self.has_writer_id()
    }

    pub fn has_uncertain_delivery(&self, bucket: &TableBucket, batch: &WriteBatch) -> bool {
        if !self.enabled || !batch.has_batch_sequence() || batch.writer_id() != self.writer_id() {
            return false;
        }
        let state = self.state.lock();
        state
            .bucket_entries
            .get(bucket)
            .and_then(|entry| {
                entry
                    .in_flight
                    .iter()
                    .find(|b| b.batch_id == batch.batch_id())
            })
            .is_some_and(|b| b.delivery_uncertain)
    }

    pub fn mark_uncertain_delivery(&self, bucket: &TableBucket, batch: &WriteBatch) {
        if !self.enabled || !batch.has_batch_sequence() || batch.writer_id() != self.writer_id() {
            return;
        }
        self.state
            .lock()
            .mark_batch_uncertain(bucket, batch.batch_id());
    }

    pub fn record_uncertain_attempt(
        &self,
        bucket: &TableBucket,
        batch: &WriteBatch,
        request_may_still_arrive: bool,
        error: FlussError,
    ) {
        let newly_blocked = {
            let mut state = self.state.lock();
            let newly_blocked = request_may_still_arrive && !state.writer_id_recovery_blocked;
            if newly_blocked {
                state.writer_id_recovery_blocked = true;
            }
            if batch.writer_id() == self.writer_id() {
                state.mark_batch_uncertain(bucket, batch.batch_id());
            }
            newly_blocked
        };
        if newly_blocked {
            warn!(
                "Permanently blocking writer ID recovery (writer_id={}, bucket={}, batch_sequence={}) after uncertain attempt error {error:?}.",
                batch.writer_id(),
                bucket,
                batch.batch_sequence(),
            );
        }
    }

    pub fn mark_sequence_rejected_batch(&self, batch_id: i64) {
        self.state
            .lock()
            .sequence_rejected_batch_ids
            .insert(batch_id);
    }

    pub fn unmark_sequence_rejected_batch(&self, batch_id: i64) {
        self.state
            .lock()
            .sequence_rejected_batch_ids
            .remove(&batch_id);
    }

    pub fn take_sequence_rejected_batch_ids(&self) -> HashSet<i64> {
        std::mem::take(&mut self.state.lock().sequence_rejected_batch_ids)
    }

    pub fn prevent_writer_id_recovery_for_batch(&self, batch: &WriteBatch, reason: &str) {
        let newly_blocked = {
            let mut state = self.state.lock();
            if !state.writer_id_recovery_blocked {
                state.writer_id_recovery_blocked = true;
                true
            } else {
                false
            }
        };
        if newly_blocked {
            warn!(
                "Permanently blocking writer ID recovery (writer_id={}, bucket={:?}, batch_sequence={}): {reason}.",
                batch.writer_id(),
                batch.sequenced_bucket(),
                batch.batch_sequence(),
            );
        }
    }

    pub fn request_writer_id_recovery(
        &self,
        bucket: &TableBucket,
        batch: &WriteBatch,
        error: FlussError,
        message: String,
    ) -> bool {
        let mut state = self.state.lock();
        if !self.recovery_enabled()
            || state.writer_id_recovery_blocked
            || batch.writer_id() != self.writer_id()
            || batch.batch_sequence() <= 0
            || batch.is_done()
        {
            return false;
        }
        let eligible = state.bucket_entries.get(bucket).is_some_and(|entry| {
            entry.last_acked_sequence + 1 == batch.batch_sequence()
                && entry
                    .in_flight
                    .iter()
                    .find(|b| b.batch_id == batch.batch_id())
                    .is_some_and(|b| !b.delivery_uncertain)
        });
        if !eligible {
            return false;
        }
        if state.recovery_cause.is_none() {
            state.recovery_cause = Some(RecoveryCause { error, message });
        }
        state.sequence_rejected_batch_ids.insert(batch.batch_id());
        true
    }

    pub fn check_can_recover_writer_id(&self) -> std::result::Result<(), RecoveryCause> {
        self.state.lock().ensure_can_recover()
    }

    pub fn complete_writer_id_recovery(
        &self,
        new_writer_id: i64,
    ) -> std::result::Result<(), RecoveryCause> {
        let (old_writer_id, cause_error) = {
            let mut state = self.state.lock();
            state.ensure_can_recover()?;
            let cause_error = state
                .recovery_cause
                .as_ref()
                .expect("ensure_can_recover verified recovery_cause")
                .error;
            let old_writer_id = self.writer_id();
            for entry in state.bucket_entries.values_mut() {
                entry.restart_sequences(new_writer_id);
            }
            self.writer_id.store(new_writer_id, Ordering::Release);
            state.recovery_cause = None;
            state.sequence_rejected_batch_ids.clear();
            (old_writer_id, cause_error)
        };
        info!(
            "Recovering writer {old_writer_id} with new writer ID {new_writer_id} after {cause_error:?}."
        );
        Ok(())
    }

    pub fn try_assign_sequence(&self, batch: &mut WriteBatch, bucket: &TableBucket) -> bool {
        let mut state = self.state.lock();
        let writer_id = self.writer_id();
        if writer_id == NO_WRITER_ID || state.recovery_cause.is_some() {
            return false;
        }
        let entry = state
            .bucket_entries
            .entry(bucket.clone())
            .or_insert_with(BucketEntry::new);
        if entry.writer_id != writer_id && entry.in_flight.is_empty() {
            entry.writer_id = writer_id;
            entry.next_sequence = 0;
            entry.last_acked_sequence = -1;
            debug!(
                "Writer id of bucket {bucket} set to {writer_id}. Reinitialize batch sequence at beginning."
            );
        }
        let seq = entry.next_sequence;
        entry.next_sequence += 1;
        batch.set_writer_state(writer_id, seq);
        batch.set_sequenced_bucket(bucket.clone());
        let pos = entry
            .in_flight
            .binary_search_by_key(&seq, |b| b.batch_sequence)
            .unwrap_or_else(|e| e);
        entry.in_flight.insert(
            pos,
            InFlightBatch {
                batch_sequence: seq,
                batch_id: batch.batch_id(),
                delivery_uncertain: false,
            },
        );
        debug!(
            "Assigned writer ID {writer_id} and sequence {seq} to batch {} for {bucket}",
            batch.batch_id()
        );
        true
    }

    pub fn try_reclaim_rejected_sequence(&self, bucket: &TableBucket, batch: &WriteBatch) -> bool {
        let mut state = self.state.lock();
        if batch.writer_id() != self.writer_id() {
            return false;
        }
        let reclaimed = state.bucket_entries.get_mut(bucket).is_some_and(|entry| {
            entry.remove_rejected_tail(batch.batch_id(), batch.batch_sequence())
        });
        if reclaimed {
            state.sequence_rejected_batch_ids.remove(&batch.batch_id());
        }
        reclaimed
    }

    pub(super) fn prepare_batch_for_send(&self, bucket: &TableBucket, batch: &mut WriteBatch) {
        if !self.enabled || !batch.has_batch_sequence() {
            return;
        }
        let writer_id = self.writer_id();
        let (adjusted_state, last_acked) = {
            let state = self.state.lock();
            let Some(entry) = state.bucket_entries.get(bucket) else {
                return;
            };
            (
                entry.writer_state_for_batch(writer_id, batch.batch_id()),
                entry.last_acked_sequence,
            )
        };
        if let Some((expected_writer_id, adjusted_seq)) = adjusted_state {
            if expected_writer_id != batch.writer_id() || adjusted_seq != batch.batch_sequence() {
                debug!(
                    "Adjusting writer state for batch {} on {bucket} from ({}, {}) to ({expected_writer_id}, {adjusted_seq})",
                    batch.batch_id(),
                    batch.writer_id(),
                    batch.batch_sequence()
                );
                batch.set_writer_state(expected_writer_id, adjusted_seq);
            }
        }
        batch.set_last_acked_sequence_at_send(last_acked);
    }

    pub fn in_flight_count(&self, bucket: &TableBucket) -> usize {
        let state = self.state.lock();
        state
            .bucket_entries
            .get(bucket)
            .map_or(0, |e| e.in_flight.len())
    }

    pub fn can_send_more_requests(&self, bucket: &TableBucket) -> bool {
        self.in_flight_count(bucket) < self.max_in_flight_requests_per_bucket
    }

    pub fn set_writer_id(&self, id: i64) {
        self.writer_id.store(id, Ordering::Release);
    }

    pub fn reset_writer_id(&self) {
        let mut state = self.state.lock();
        self.writer_id.store(NO_WRITER_ID, Ordering::Release);
        state.bucket_entries.clear();
        state.sequence_rejected_batch_ids.clear();
    }

    #[cfg(test)]
    pub fn next_sequence_and_increment(&self, bucket: &TableBucket) -> i32 {
        let mut state = self.state.lock();
        let entry = state
            .bucket_entries
            .entry(bucket.clone())
            .or_insert_with(BucketEntry::new);
        let seq = entry.next_sequence;
        entry.next_sequence += 1;
        seq
    }

    #[cfg(test)]
    pub fn add_in_flight_batch(&self, bucket: &TableBucket, batch_sequence: i32, batch_id: i64) {
        debug_assert!(
            batch_sequence != NO_BATCH_SEQUENCE,
            "Can't track batch for bucket {bucket} when batch sequence is not set"
        );
        let current_writer_id = self.writer_id();
        let mut state = self.state.lock();
        let entry = state
            .bucket_entries
            .entry(bucket.clone())
            .or_insert_with(BucketEntry::new);
        if entry.writer_id == NO_WRITER_ID {
            entry.writer_id = current_writer_id;
        }
        // Insert sorted by batch_sequence
        let pos = entry
            .in_flight
            .binary_search_by_key(&batch_sequence, |b| b.batch_sequence)
            .unwrap_or_else(|e| e);
        entry.in_flight.insert(
            pos,
            InFlightBatch {
                batch_sequence,
                batch_id,
                delivery_uncertain: false,
            },
        );
    }

    pub fn handle_completed_batch(
        &self,
        bucket: &TableBucket,
        batch_id: i64,
        batch_writer_id: i64,
    ) {
        if batch_writer_id != self.writer_id() {
            debug!(
                "Ignoring completed batch for bucket {bucket} with stale writer_id {batch_writer_id} (current: {})",
                self.writer_id()
            );
            return;
        }
        let mut state = self.state.lock();
        state.sequence_rejected_batch_ids.remove(&batch_id);
        if let Some(entry) = state.bucket_entries.get_mut(bucket) {
            // Find by batch_id to handle the case where the in-flight entry's sequence
            // was adjusted by a prior handle_failed_batch call.
            if let Some(pos) = entry.in_flight.iter().position(|b| b.batch_id == batch_id) {
                let adjusted_seq = entry.in_flight.remove(pos).batch_sequence;
                if adjusted_seq > entry.last_acked_sequence {
                    entry.last_acked_sequence = adjusted_seq;
                }
            }
        }
    }

    /// Handle a failed batch. Matches Java's `IdempotenceManager.handleFailedBatch`.
    ///
    /// For `OutOfOrderSequenceException` or `UnknownWriterIdException`, resets ALL
    /// writer state (matching Java: "we cannot make any guarantees about the previously
    /// committed message"), unless writer ID recovery is already in progress, in which
    /// case recovery is blocked so waiting batches fail with the initial cause.
    ///
    /// For other errors, removes the specific in-flight entry by `batch_id` and
    /// optionally adjusts downstream sequences. Set `adjust_sequences` only when
    /// no attempt could have appended the batch.
    pub fn handle_failed_batch(
        &self,
        bucket: &TableBucket,
        batch_id: i64,
        batch_writer_id: i64,
        error: Option<FlussError>,
        adjust_sequences: bool,
    ) {
        if batch_writer_id != self.writer_id() {
            debug!(
                "Ignoring failed batch for bucket {bucket} with stale writer_id {batch_writer_id} (current: {})",
                self.writer_id()
            );
            return;
        }

        let mut state = self.state.lock();
        state.sequence_rejected_batch_ids.remove(&batch_id);

        if let Some(e) = error {
            if e == FlussError::OutOfOrderSequenceException
                || e == FlussError::UnknownWriterIdException
            {
                if state.recovery_cause.is_some() {
                    // Resetting here would discard the batches waiting for recovery.
                    let batch_sequence = state
                        .bucket_entries
                        .get(bucket)
                        .and_then(|entry| entry.in_flight.iter().find(|b| b.batch_id == batch_id))
                        .map_or(NO_BATCH_SEQUENCE, |b| b.batch_sequence);
                    let newly_blocked = !state.writer_id_recovery_blocked;
                    if newly_blocked {
                        state.writer_id_recovery_blocked = true;
                    }
                    if let Some(entry) = state.bucket_entries.get_mut(bucket) {
                        entry.in_flight.retain(|b| b.batch_id != batch_id);
                    }
                    drop(state);
                    if newly_blocked {
                        warn!(
                            "Permanently blocking writer ID recovery (writer_id={batch_writer_id}, bucket={bucket}, batch_sequence={batch_sequence}) after {e:?}."
                        );
                    }
                    return;
                }
                debug!(
                    "Resetting writer ID due to {e:?} for bucket {bucket} \
                     (writer_id={batch_writer_id}, batch_id={batch_id})"
                );
                self.writer_id.store(NO_WRITER_ID, Ordering::Release);
                state.bucket_entries.clear();
                state.sequence_rejected_batch_ids.clear();
                return;
            }
        }
        if let Some(entry) = state.bucket_entries.get_mut(bucket) {
            // Find and remove by batch_id, capturing the (possibly adjusted) sequence
            let failed_sequence = entry
                .in_flight
                .iter()
                .position(|b| b.batch_id == batch_id)
                .map(|pos| entry.in_flight.remove(pos).batch_sequence);
            if adjust_sequences {
                if let Some(failed_seq) = failed_sequence {
                    // Decrement sequences of in-flight batches that have higher sequences
                    for b in &mut entry.in_flight {
                        if b.batch_sequence > failed_seq {
                            b.batch_sequence -= 1;
                            debug_assert!(
                                b.batch_sequence >= 0,
                                "Batch sequence for batch_id={} went negative: {}",
                                b.batch_id,
                                b.batch_sequence
                            );
                        }
                    }
                    // Roll back next_sequence
                    if entry.next_sequence > failed_seq {
                        entry.next_sequence -= 1;
                        debug_assert!(
                            entry.next_sequence >= 0,
                            "Next sequence went negative: {}",
                            entry.next_sequence
                        );
                    }
                }
            }
        }
    }

    /// Drops a batch's in-flight entry by id, which is unique across buckets, so
    /// the caller needs no key. Leaves sequences and the writer id alone, for
    /// buckets with no ordering left to preserve such as a dropped table.
    pub fn remove_in_flight_batch_by_id(&self, batch_id: i64) {
        let mut state = self.state.lock();
        state.sequence_rejected_batch_ids.remove(&batch_id);
        for entry in state.bucket_entries.values_mut() {
            entry.in_flight.retain(|batch| batch.batch_id != batch_id);
        }
    }

    #[cfg(test)]
    pub fn remove_in_flight_batch(&self, bucket: &TableBucket, batch_id: i64) {
        let mut state = self.state.lock();
        if let Some(entry) = state.bucket_entries.get_mut(bucket) {
            entry.in_flight.retain(|b| b.batch_id != batch_id);
        }
    }

    /// If the bucket's stored writer_id doesn't match the current writer_id
    /// and there are no in-flight batches, reset the bucket entry to start
    /// sequences from 0. Matches Java's `IdempotenceManager.maybeUpdateWriterId`.
    #[cfg(test)]
    pub fn maybe_update_writer_id(&self, bucket: &TableBucket) {
        let current_writer_id = self.writer_id();
        let mut state = self.state.lock();
        let entry = state
            .bucket_entries
            .entry(bucket.clone())
            .or_insert_with(BucketEntry::new);
        if entry.writer_id != current_writer_id && entry.in_flight.is_empty() {
            entry.writer_id = current_writer_id;
            entry.next_sequence = 0;
            entry.last_acked_sequence = -1;
            debug!(
                "Writer id of bucket {bucket} set to {current_writer_id}. Reinitialize batch sequence at beginning."
            );
        }
    }

    /// Returns true if the given batch (identified by `batch_id`) is the first
    /// in-flight batch for its bucket. Uses batch_id rather than batch_sequence
    /// because sequence adjustment (`handle_failed_batch` with `adjust_sequences`)
    /// modifies InFlightBatch sequences without updating the actual WriteBatch,
    /// so batch_sequence on the WriteBatch may be stale.
    pub fn is_first_in_flight_batch(&self, bucket: &TableBucket, batch_id: i64) -> bool {
        let state = self.state.lock();
        state
            .bucket_entries
            .get(bucket)
            .and_then(|e| e.in_flight.first())
            .is_some_and(|b| b.batch_id == batch_id)
    }

    /// Finds the insertion index after the last queued predecessor in this bucket's in-flight order.
    /// Compares stable batch IDs under one lock so stale cached sequences or queued batches from
    /// an earlier table or partition instance cannot place a later retry ahead of its predecessor.
    pub(super) fn retry_position(
        &self,
        bucket: &TableBucket,
        batch_id: i64,
        queued_ids: impl Iterator<Item = i64>,
    ) -> usize {
        let state = self.state.lock();
        let Some(entry) = state.bucket_entries.get(bucket) else {
            return 0;
        };
        let Some(index) = entry.in_flight.iter().position(|b| b.batch_id == batch_id) else {
            return 0;
        };
        let predecessors = &entry.in_flight[..index];
        queued_ids.enumerate().fold(0, |pos, (i, id)| {
            if predecessors.iter().any(|b| b.batch_id == id) {
                i + 1
            } else {
                pos
            }
        })
    }

    /// Returns the current sequence, including any adjustments made while the retry was queued.
    pub(super) fn in_flight_sequence(&self, bucket: &TableBucket, batch_id: i64) -> Option<i32> {
        self.state
            .lock()
            .bucket_entries
            .get(bucket)?
            .sequence_for_batch(batch_id)
    }

    pub(super) fn in_flight_writer_state(
        &self,
        bucket: &TableBucket,
        batch_id: i64,
    ) -> Option<(i64, i32)> {
        let state = self.state.lock();
        state
            .bucket_entries
            .get(bucket)?
            .writer_state_for_batch(self.writer_id(), batch_id)
    }

    pub fn is_next_sequence(&self, bucket: &TableBucket, batch_sequence: i32) -> bool {
        let state = self.state.lock();
        if let Some(entry) = state.bucket_entries.get(bucket) {
            entry.last_acked_sequence + 1 == batch_sequence
        } else {
            // No entry means sequence 0 is expected (last_acked = -1, so -1 + 1 = 0)
            batch_sequence == 0
        }
    }

    /// A new writer restarts its sequences at zero. Its ACKs cannot cover a late
    /// response from the previous writer, even for the same bucket and sequence.
    pub fn has_covering_ack(
        &self,
        bucket: &TableBucket,
        batch_writer_id: i64,
        batch_sequence: i32,
    ) -> bool {
        let state = self.state.lock();
        batch_writer_id != NO_WRITER_ID
            && batch_writer_id == self.writer_id()
            && batch_sequence >= 0
            && state
                .bucket_entries
                .get(bucket)
                .is_some_and(|e| batch_sequence <= e.last_acked_sequence)
    }

    pub fn can_retry_for_error(
        &self,
        bucket: &TableBucket,
        sent_sequence: i32,
        batch_id: i64,
        last_acked_sequence_at_send: i32,
        error: FlussError,
    ) -> bool {
        if !self.has_writer_id() {
            return false;
        }
        let state = self.state.lock();
        let entry = state.bucket_entries.get(bucket);
        // An adjustment makes only the response to the old sequence stale.
        // The next drain copies the current sequence into the batch before resending it.
        let sequence_changed = entry
            .and_then(|entry| entry.sequence_for_batch(batch_id))
            .is_some_and(|sequence| sequence != sent_sequence);

        if error == FlussError::OutOfOrderSequenceException {
            let last_acked_sequence = entry.map_or(-1, |e| e.last_acked_sequence);
            // A failed batch can leave its sequence reserved without a pending write.
            // Retrying an unchanged successor cannot fill such a gap.
            let pending_predecessor = entry.is_some_and(|e| {
                e.in_flight.iter().any(|batch| {
                    batch.batch_sequence > last_acked_sequence
                        && batch.batch_sequence < sent_sequence
                })
            });
            return sequence_changed
                || pending_predecessor
                || last_acked_sequence > last_acked_sequence_at_send;
        }
        if error == FlussError::UnknownWriterIdException {
            return sequence_changed;
        }
        false
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn test_bucket(bucket_id: i32) -> TableBucket {
        TableBucket::new(1, bucket_id)
    }

    /// Setup: 3 in-flight batches (seq 0,1,2 / batch_id 100,101,102) for bucket 0.
    fn setup_three_in_flight() -> (IdempotenceManager, TableBucket) {
        let mgr = IdempotenceManager::new(true, 5, false);
        mgr.set_writer_id(42);
        let b0 = test_bucket(0);
        let _ = mgr.next_sequence_and_increment(&b0); // 0
        let _ = mgr.next_sequence_and_increment(&b0); // 1
        let _ = mgr.next_sequence_and_increment(&b0); // 2
        mgr.add_in_flight_batch(&b0, 0, 100);
        mgr.add_in_flight_batch(&b0, 1, 101);
        mgr.add_in_flight_batch(&b0, 2, 102);
        (mgr, b0)
    }

    #[test]
    fn test_handle_completed_batch() {
        let (mgr, b0) = setup_three_in_flight();

        // Basic: complete middle batch, verify removal and last_acked update
        mgr.handle_completed_batch(&b0, 101, 42);
        {
            let state = mgr.state.lock();
            let entry = state.bucket_entries.get(&b0).unwrap();
            assert_eq!(entry.last_acked_sequence, 1);
            assert_eq!(entry.in_flight.len(), 2);
            assert_eq!(entry.in_flight[0].batch_sequence, 0);
            assert_eq!(entry.in_flight[1].batch_sequence, 2);
        }

        // Adjusted: fail batch_id=100 (seq=0) with adjustment, then complete
        // batch_id=102 whose seq was adjusted from 2→1. last_acked should use
        // the adjusted sequence.
        let (mgr, b0) = setup_three_in_flight();
        mgr.handle_failed_batch(&b0, 101, 42, None, true);
        mgr.handle_completed_batch(&b0, 102, 42);
        {
            let state = mgr.state.lock();
            let entry = state.bucket_entries.get(&b0).unwrap();
            assert_eq!(entry.last_acked_sequence, 1); // adjusted, not original 2
            assert_eq!(entry.in_flight.len(), 1);
            assert_eq!(entry.in_flight[0].batch_id, 100);
        }
    }

    #[test]
    fn test_handle_failed_batch() {
        // With sequence adjustment
        let (mgr, b0) = setup_three_in_flight();
        mgr.handle_failed_batch(&b0, 101, 42, None, true);
        {
            let state = mgr.state.lock();
            let entry = state.bucket_entries.get(&b0).unwrap();
            assert_eq!(entry.in_flight.len(), 2);
            assert_eq!(entry.in_flight[0].batch_sequence, 0);
            assert_eq!(entry.in_flight[1].batch_sequence, 1); // was 2, decremented
            assert_eq!(entry.next_sequence, 2); // was 3, decremented
        }

        // Without sequence adjustment (retries exhausted)
        let (mgr, b0) = setup_three_in_flight();
        mgr.handle_failed_batch(&b0, 101, 42, None, false);
        {
            let state = mgr.state.lock();
            let entry = state.bucket_entries.get(&b0).unwrap();
            assert_eq!(entry.in_flight.len(), 2);
            assert_eq!(entry.in_flight[0].batch_sequence, 0);
            assert_eq!(entry.in_flight[1].batch_sequence, 2); // NOT decremented
            assert_eq!(entry.next_sequence, 3); // NOT decremented
        }

        // OOS / UnknownWriterId errors reset all writer state
        for error in [
            FlussError::OutOfOrderSequenceException,
            FlussError::UnknownWriterIdException,
        ] {
            let (mgr, b0) = setup_three_in_flight();
            mgr.handle_failed_batch(&b0, 100, 42, Some(error), true);
            assert!(!mgr.has_writer_id());
            assert!(mgr.state.lock().bucket_entries.is_empty());
        }
    }

    #[test]
    fn test_can_retry_out_of_order() {
        let error = FlussError::OutOfOrderSequenceException;
        let mgr = IdempotenceManager::new(true, 5, false);
        let b0 = test_bucket(0);

        // No writer_id → never retriable
        assert!(!mgr.can_retry_for_error(&b0, 0, 100, -1, error));

        mgr.set_writer_id(42);
        mgr.add_in_flight_batch(&b0, 0, 100);
        mgr.add_in_flight_batch(&b0, 1, 101);

        // seq=0 IS next expected (last_acked=-1+1=0) → genuine violation, NOT retriable
        assert!(!mgr.can_retry_for_error(&b0, 0, 100, -1, error));
        // Sequence 1 can still make progress while sequence 0 is pending.
        assert!(mgr.can_retry_for_error(&b0, 1, 101, -1, error));

        mgr.handle_failed_batch(&b0, 100, 42, None, false);
        assert!(!mgr.can_retry_for_error(&b0, 1, 101, -1, error));
    }

    #[test]
    fn sequence_adjustment_only_allows_retry_of_the_old_attempt() {
        let (mgr, bucket) = setup_three_in_flight();
        mgr.handle_completed_batch(&bucket, 100, 42);
        mgr.handle_failed_batch(&bucket, 101, 42, None, true);
        let retry_sequence = mgr.in_flight_sequence(&bucket, 102).unwrap();
        assert_eq!(retry_sequence, 1);

        for error in [
            FlussError::OutOfOrderSequenceException,
            FlussError::UnknownWriterIdException,
        ] {
            assert!(mgr.can_retry_for_error(&bucket, 2, 102, 0, error));
            assert!(
                !mgr.can_retry_for_error(&bucket, retry_sequence, 102, 0, error),
                "a repeated {error:?} with no new adjustment or ACK must reset the writer"
            );
        }
    }

    #[test]
    fn test_maybe_update_writer_id() {
        let mgr = IdempotenceManager::new(true, 5, false);
        mgr.set_writer_id(42);
        let b0 = test_bucket(0);

        mgr.maybe_update_writer_id(&b0);
        let seq = mgr.next_sequence_and_increment(&b0);
        mgr.add_in_flight_batch(&b0, seq, 100);

        // With in-flight batches: rotation is deferred
        mgr.set_writer_id(99);
        mgr.maybe_update_writer_id(&b0);
        {
            let state = mgr.state.lock();
            let entry = state.bucket_entries.get(&b0).unwrap();
            assert_eq!(entry.writer_id, 42); // unchanged
            assert_eq!(entry.next_sequence, 1);
        }

        // Complete must use the writer_id that was active when batch was sent
        mgr.handle_completed_batch(&b0, 100, 99);
        mgr.maybe_update_writer_id(&b0);
        {
            let state = mgr.state.lock();
            let entry = state.bucket_entries.get(&b0).unwrap();
            assert_eq!(entry.writer_id, 99);
            assert_eq!(entry.next_sequence, 0);
            assert_eq!(entry.last_acked_sequence, -1);
        }
    }

    #[test]
    fn test_is_first_in_flight_batch() {
        let (mgr, b0) = setup_three_in_flight();

        assert!(mgr.is_first_in_flight_batch(&b0, 100));
        assert!(!mgr.is_first_in_flight_batch(&b0, 101));

        // After adjustment + completion, batch_id still identifies first correctly
        mgr.handle_failed_batch(&b0, 101, 42, None, true);
        mgr.handle_completed_batch(&b0, 100, 42);
        assert!(mgr.is_first_in_flight_batch(&b0, 102));
        assert!(!mgr.is_first_in_flight_batch(&b0, 100));
    }

    #[test]
    fn test_can_send_more_requests() {
        let mgr = IdempotenceManager::new(true, 2, false);
        let b0 = test_bucket(0);

        assert!(mgr.can_send_more_requests(&b0));

        mgr.add_in_flight_batch(&b0, 0, 100);
        assert!(mgr.can_send_more_requests(&b0));

        mgr.add_in_flight_batch(&b0, 1, 101);
        assert!(!mgr.can_send_more_requests(&b0)); // at limit

        mgr.remove_in_flight_batch(&b0, 100);
        assert!(mgr.can_send_more_requests(&b0)); // under limit again
    }

    #[test]
    fn test_has_covering_ack() {
        let mgr = IdempotenceManager::new(true, 5, false);
        let b0 = test_bucket(0);
        mgr.set_writer_id(42);

        assert!(!mgr.has_covering_ack(&b0, 42, 0));

        // Initialize bucket and ack seq=0
        let _ = mgr.next_sequence_and_increment(&b0); // 0
        mgr.add_in_flight_batch(&b0, 0, 100);
        mgr.handle_completed_batch(&b0, 100, 42); // last_acked=0

        assert!(mgr.has_covering_ack(&b0, 42, 0));
        assert!(!mgr.has_covering_ack(&b0, 41, 0));
        assert!(!mgr.has_covering_ack(&b0, 42, 1));

        // A later ACK still covers an earlier sequence of the same writer.
        for seq in 1..=4 {
            let _ = mgr.next_sequence_and_increment(&b0);
            mgr.add_in_flight_batch(&b0, seq, 100 + seq as i64);
            mgr.handle_completed_batch(&b0, 100 + seq as i64, 42);
        }
        assert!(mgr.has_covering_ack(&b0, 42, 0));
        assert!(mgr.has_covering_ack(&b0, 42, 4));
        assert!(!mgr.has_covering_ack(&b0, 41, 1));
        assert!(!mgr.has_covering_ack(&b0, 42, 5));
    }

    #[test]
    fn completed_batch_has_no_pending_sequence_adjustment() {
        let (mgr, b0) = setup_three_in_flight();
        let error = FlussError::UnknownWriterIdException;
        mgr.handle_failed_batch(&b0, 100, 42, None, true);
        assert!(mgr.can_retry_for_error(&b0, 1, 101, -1, error));

        mgr.handle_completed_batch(&b0, 101, 42);
        assert!(!mgr.can_retry_for_error(&b0, 1, 101, -1, error));
        assert!(mgr.can_retry_for_error(&b0, 2, 102, -1, error));
    }

    #[test]
    fn test_in_flight_sequence() {
        let (mgr, b0) = setup_three_in_flight();

        assert_eq!(mgr.in_flight_sequence(&test_bucket(9), 100), None);
        assert_eq!(mgr.in_flight_sequence(&b0, 101), Some(1));
        assert_eq!(mgr.in_flight_sequence(&b0, 999), None);

        mgr.handle_failed_batch(&b0, 100, 42, None, true);
        assert_eq!(mgr.in_flight_sequence(&b0, 100), None);
        assert_eq!(mgr.in_flight_sequence(&b0, 101), Some(0));
        assert_eq!(mgr.in_flight_sequence(&b0, 102), Some(1));
    }

    #[test]
    fn retry_position_follows_in_flight_order_even_when_ids_are_out_of_order() {
        let mgr = IdempotenceManager::new(true, 5, false);
        mgr.set_writer_id(42);
        let bucket = test_bucket(0);
        let [first, second, third, fresh, dropped] = [30, 10, 20, 40, 50];
        let position = |id, queued: &[i64]| mgr.retry_position(&bucket, id, queued.iter().copied());
        assert_eq!(position(first, &[fresh]), 0);

        for id in [first, second, third] {
            let sequence = mgr.next_sequence_and_increment(&bucket);
            mgr.add_in_flight_batch(&bucket, sequence, id);
        }
        assert_eq!(position(999, &[first, second]), 0);
        assert_eq!(position(first, &[second, third, fresh]), 0);
        assert_eq!(position(second, &[first, third, fresh]), 1);
        assert_eq!(position(third, &[first, second, fresh]), 2);
        assert_eq!(position(second, &[dropped, first, fresh]), 2);
        assert_eq!(position(third, &[dropped, first, second, fresh]), 3);

        mgr.handle_failed_batch(&bucket, first, 42, None, true);
        assert_eq!(position(third, &[second, fresh]), 1);
        assert_eq!(position(third, &[dropped, second, fresh]), 2);
        assert_eq!(position(second, &[third, fresh]), 0);
    }

    // --- Scenario tests ---
    // Simulate Sender-level orchestration on IdempotenceManager.
    // Each test mirrors a Java SenderTest integration test, exercising the same
    // state transitions that Sender.handle_write_batch_error / complete_batch make.
    //
    // Convention: retriable failures make NO IdempotenceManager call (batch stays
    // in-flight, Sender re-enqueues via accumulator). Non-retriable failures call
    // handle_failed_batch. Successes call handle_completed_batch.

    #[test]
    fn scenario_multiple_inflight_retried_in_order() {
        let error = FlussError::OutOfOrderSequenceException;
        // Java: testIdempotenceWithMultipleInflightBatchesRetriedInOrder
        // 3 batches in-flight, batch 0 times out, batches 1+2 get OOS.
        // All are retriable and must be retried one-at-a-time in sequence order.
        let (mgr, b0) = setup_three_in_flight();

        // Batch 0 (seq=0) times out → retriable, stays in in-flight
        // Batch 1 (seq=1) OOS → retriable (not next expected seq)
        assert!(mgr.can_retry_for_error(&b0, 1, 101, -1, error));
        // Batch 2 (seq=2) OOS → retriable
        assert!(mgr.can_retry_for_error(&b0, 2, 102, -1, error));

        // Retry phase: only first-in-flight batch should be drained
        assert!(mgr.is_first_in_flight_batch(&b0, 100));
        assert!(!mgr.is_first_in_flight_batch(&b0, 101));

        // Retry batch 0 succeeds → last_acked=0
        mgr.handle_completed_batch(&b0, 100, 42);
        assert_eq!(last_acked(&mgr, &b0), 0);

        // Batch 1 is now first, retry succeeds → last_acked=1
        assert!(mgr.is_first_in_flight_batch(&b0, 101));
        mgr.handle_completed_batch(&b0, 101, 42);
        assert_eq!(last_acked(&mgr, &b0), 1);

        // Batch 2 is now first, retry succeeds → last_acked=2
        assert!(mgr.is_first_in_flight_batch(&b0, 102));
        mgr.handle_completed_batch(&b0, 102, 42);
        assert_eq!(last_acked(&mgr, &b0), 2);
    }

    #[test]
    fn scenario_out_of_order_responses() {
        let error = FlussError::OutOfOrderSequenceException;
        // Java: testCorrectHandlingOfOutOfOrderResponses
        // Server responds to batch 1 (OOS) before batch 0 (timeout).
        // Both re-enqueued, retried in order.
        let mgr = IdempotenceManager::new(true, 5, false);
        mgr.set_writer_id(42);
        let b0 = test_bucket(0);
        let _ = mgr.next_sequence_and_increment(&b0);
        let _ = mgr.next_sequence_and_increment(&b0);
        mgr.add_in_flight_batch(&b0, 0, 100);
        mgr.add_in_flight_batch(&b0, 1, 101);

        // Batch 1 response arrives first: OOS → retriable (seq 1 ≠ next expected 0)
        assert!(mgr.can_retry_for_error(&b0, 1, 101, -1, error));
        // Batch 0 response: timeout → retriable (no IdempotenceManager call)

        // Retry: batch 0 must go first
        assert!(mgr.is_first_in_flight_batch(&b0, 100));
        mgr.handle_completed_batch(&b0, 100, 42);
        assert_eq!(last_acked(&mgr, &b0), 0);

        // Then batch 1
        assert!(mgr.is_first_in_flight_batch(&b0, 101));
        mgr.handle_completed_batch(&b0, 101, 42);
        assert_eq!(last_acked(&mgr, &b0), 1);
    }

    #[test]
    fn scenario_second_batch_succeeds_first() {
        // Java: testCorrectHandlingOfOutOfOrderResponsesWhenSecondSucceeds
        //       + testCorrectHandlingOfDuplicateSequenceError (same at this level)
        // Batch 1 succeeds before batch 0. last_acked jumps ahead, then batch 0
        // completes without regressing last_acked.
        let mgr = IdempotenceManager::new(true, 5, false);
        mgr.set_writer_id(42);
        let b0 = test_bucket(0);
        let _ = mgr.next_sequence_and_increment(&b0);
        let _ = mgr.next_sequence_and_increment(&b0);
        mgr.add_in_flight_batch(&b0, 0, 100);
        mgr.add_in_flight_batch(&b0, 1, 101);

        // Batch 1 succeeds first → last_acked jumps to 1
        mgr.handle_completed_batch(&b0, 101, 42);
        assert_eq!(last_acked(&mgr, &b0), 1);

        // Batch 0 timeout → retriable → re-enqueued → retry succeeds
        mgr.handle_completed_batch(&b0, 100, 42);
        // last_acked stays 1 (0 < 1, higher wins)
        assert_eq!(last_acked(&mgr, &b0), 1);
        assert!(
            mgr.state
                .lock()
                .bucket_entries
                .get(&b0)
                .unwrap()
                .in_flight
                .is_empty()
        );
    }

    #[test]
    fn scenario_unknown_writer_id_resets_and_restarts() {
        let error = FlussError::UnknownWriterIdException;
        // Java: testRetryAfterResettingInFlightBatchSequence
        // Batch 0 times out (retriable), batch 1 gets UnknownWriterId (non-retriable).
        // UnknownWriterId resets all state. After new writer ID, sequences restart at 0.
        let mgr = IdempotenceManager::new(true, 5, false);
        mgr.set_writer_id(42);
        let b0 = test_bucket(0);
        let _ = mgr.next_sequence_and_increment(&b0);
        let _ = mgr.next_sequence_and_increment(&b0);
        mgr.add_in_flight_batch(&b0, 0, 100);
        mgr.add_in_flight_batch(&b0, 1, 101);

        // Batch 0 times out → retriable (stays in in-flight)
        // Batch 1 UnknownWriterId → NOT retriable (non-reset batch)
        assert!(!mgr.can_retry_for_error(&b0, 1, 101, -1, error));

        // Sender calls fail_batch → handle_failed_batch with error → full reset
        mgr.handle_failed_batch(
            &b0,
            101,
            42,
            Some(FlussError::UnknownWriterIdException),
            true,
        );
        assert!(!mgr.has_writer_id());
        assert!(mgr.state.lock().bucket_entries.is_empty());

        // New writer ID allocated, sequences restart at 0
        mgr.set_writer_id(99);
        assert_eq!(mgr.next_sequence_and_increment(&b0), 0);
    }

    fn last_acked(mgr: &IdempotenceManager, bucket: &TableBucket) -> i32 {
        mgr.state
            .lock()
            .bucket_entries
            .get(bucket)
            .unwrap()
            .last_acked_sequence
    }

    fn test_kv_batch(batch_id: i64) -> WriteBatch {
        use crate::client::write::batch::KvWriteBatch;
        use crate::metadata::{KvFormat, PhysicalTablePath, TablePath};
        use std::sync::Arc;

        let physical_path = Arc::new(PhysicalTablePath::of(Arc::new(TablePath::new(
            "db".to_string(),
            "tbl".to_string(),
        ))));
        WriteBatch::Kv(KvWriteBatch::new(
            batch_id,
            physical_path,
            1,
            1,
            1024,
            KvFormat::COMPACTED,
            None,
            0,
        ))
    }

    #[test]
    fn test_writer_id_recovery_state_machine() {
        let mgr = IdempotenceManager::new(true, 5, true);
        mgr.set_writer_id(42);
        let b0 = test_bucket(0);
        let b1 = test_bucket(1);

        let mut b0_0 = test_kv_batch(100);
        let mut b0_1 = test_kv_batch(101);
        let mut b1_0 = test_kv_batch(200);
        assert!(mgr.try_assign_sequence(&mut b0_0, &b0));
        mgr.handle_completed_batch(&b0, 100, 42);
        assert!(mgr.try_assign_sequence(&mut b0_1, &b0));
        assert!(mgr.try_assign_sequence(&mut b1_0, &b1));
        assert_eq!((b0_1.batch_sequence(), b1_0.batch_sequence()), (1, 0));

        assert!(!mgr.request_writer_id_recovery(
            &b1,
            &b1_0,
            FlussError::OutOfOrderSequenceException,
            "seq 0 rejected".into(),
        ));
        mgr.record_uncertain_attempt(&b1, &b1_0, false, FlussError::NotLeaderOrFollower);
        assert!(mgr.request_writer_id_recovery(
            &b0,
            &b0_1,
            FlussError::OutOfOrderSequenceException,
            "expired".into(),
        ));
        assert!(mgr.is_recovering_writer_id());
        let mut fresh = test_kv_batch(300);
        assert!(!mgr.try_assign_sequence(&mut fresh, &b0));
        assert!(mgr.check_can_recover_writer_id().is_err());

        mgr.handle_completed_batch(&b1, 200, 42);
        assert!(mgr.check_can_recover_writer_id().is_ok());
        assert!(mgr.complete_writer_id_recovery(99).is_ok());
        assert!(!mgr.is_recovering_writer_id());
        assert_eq!(mgr.writer_id(), 99);
        assert_eq!(mgr.in_flight_writer_state(&b0, 101), Some((99, 0)));
        assert_eq!(last_acked(&mgr, &b0), -1);
        assert!(!mgr.can_retry_for_error(&b0, 0, 101, -1, FlussError::OutOfOrderSequenceException));

        let mut b1_tail = test_kv_batch(201);
        assert!(mgr.try_assign_sequence(&mut b1_tail, &b1));
        assert!(mgr.try_reclaim_rejected_sequence(&b1, &b1_tail));
        assert_eq!(mgr.in_flight_count(&b1), 0);

        let mut b1_a = test_kv_batch(202);
        let mut b1_b = test_kv_batch(203);
        assert!(mgr.try_assign_sequence(&mut b1_a, &b1));
        assert!(mgr.try_assign_sequence(&mut b1_b, &b1));
        assert!(!mgr.try_reclaim_rejected_sequence(&b1, &b1_a));
        mgr.record_uncertain_attempt(&b1, &b1_b, true, FlussError::RequestTimeOut);
        assert!(!mgr.try_reclaim_rejected_sequence(&b1, &b1_b));
        mgr.handle_completed_batch(&b1, 203, 99);

        mgr.handle_completed_batch(&b0, 101, 99);
        let mut b0_2 = test_kv_batch(102);
        assert!(mgr.try_assign_sequence(&mut b0_2, &b0));
        assert_eq!((b0_2.writer_id(), b0_2.batch_sequence()), (99, 1));
        assert!(!mgr.request_writer_id_recovery(
            &b0,
            &b0_2,
            FlussError::OutOfOrderSequenceException,
            "expired again".into(),
        ));
    }
}
