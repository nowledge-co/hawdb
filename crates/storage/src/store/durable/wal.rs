// Copyright 2026 Nowledge
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! WAL admission, append rollback, group durability and generation preparation.

use super::{DurableStore, WalFreeSpaceProbeState, WAL_FREE_SPACE_PROBE_INTERVAL_BYTES};
use crate::error::{HawDBError, Result};
use crate::file_io::{self as fs, File, OpenOptions};
use crate::store::{
    elapsed_micros, encode_binary_wal_header, frame_binary_wal_record, process_crash_failpoint,
    sync_parent_dir, wal_generation_file, wal_group_sync_failpoint, WalOp,
    CHECKPOINT_TEMPORARY_SPACE_MULTIPLIER, MIN_CHECKPOINT_TEMPORARY_SPACE_BYTES,
    WAL_BINARY_FILE_HEADER_BYTES,
};
use crate::wal::binary::{
    encode_binary_wal_batch_into, encode_binary_wal_single_into, split_encoded_batch_into_chunks,
    EncodedWalCommit,
};
use crate::wal::frame::frame_binary_wal_record_into;

/// Upper bound on each reusable WAL encoding/framing scratch buffer retained
/// on [`DurableStore`] (#2161). Oversized operations are dropped immediately
/// on return so they never pin resident memory.
const MAX_RETAINED_WAL_SCRATCH_BYTES: usize = 2 * 1024 * 1024;

fn restore_wal_scratch(slot: &mut Vec<u8>, mut buffer: Vec<u8>) {
    if buffer.capacity() <= MAX_RETAINED_WAL_SCRATCH_BYTES {
        buffer.clear();
        *slot = buffer;
    }
}
use hawdb_core::{WalLimitCause, WalLimitError, WalRecordLimit, WalRecordLimitError};
use hawdb_storage::{
    config::DurabilityPolicy,
    durability::{
        durable_replace_file, WalSyncGroupFlush, WalSyncGroupProgress, WalSyncGroupState,
    },
    pressure::{
        available_storage_space, StorageDebtController, StoragePressureSignals,
        StoragePressureSnapshot,
    },
    telemetry::{WalAppendTelemetry, WalSyncKind, WalSyncTelemetry},
};
use std::io::Write;
use std::sync::Arc;

/// Keep the identity cache with the exact WAL descriptor it describes. Rotation
/// replaces both together, and cloned checkpoint sources retain the same pair.
/// Ordinary files and WAL read cursors do not pay for an append-only cache.
#[derive(Debug)]
pub(in crate::store) struct WalAppendFile {
    file: File,
    #[cfg(any(unix, windows))]
    identity: std::sync::OnceLock<crate::native_file_identity::NativeIdentity>,
}

impl WalAppendFile {
    pub(in crate::store) fn new(file: File) -> Self {
        Self {
            file,
            #[cfg(any(unix, windows))]
            identity: std::sync::OnceLock::new(),
        }
    }

    pub(in crate::store) fn file(&self) -> &File {
        &self.file
    }

    /// Follow symlinks to compare the target object's identity with the held file.
    #[cfg(any(unix, windows))]
    fn matches_native_path_in(
        &self,
        path: &std::path::Path,
        context: &crate::file_descriptors::FileOpenContext,
    ) -> std::io::Result<bool> {
        let identity = self.file.with_native(|native| {
            if let Some(identity) = self.identity.get() {
                return Ok(*identity);
            }
            let identity = crate::native_file_identity::of_file(native)?;
            // Concurrent first checks see the same pinned descriptor. Failed
            // observations are never cached; recorder I/O guards still run.
            let _ = self.identity.set(identity);
            Ok(identity)
        })?;
        // Only the held identity is stable. Always admit and observe the named
        // file again through the original operation's descriptor domain.
        #[cfg(unix)]
        {
            Ok(identity == crate::native_file_identity::of_metadata(&context.metadata(path)?))
        }
        #[cfg(windows)]
        {
            let (named, _permit) = crate::file_io::open_windows_attributes_only(path, context)?;
            Ok(identity == crate::native_file_identity::of_file(&named)?)
        }
    }
}

fn wal_admission_refusal(
    mut signals: StoragePressureSignals,
    generation_bytes: impl FnOnce() -> u64,
) -> Option<StoragePressureSnapshot> {
    // More retained debt cannot make admission less restrictive. If even its
    // upper bound permits a write, inventory I/O cannot change that decision.
    // Refusals and public pressure reports retain the actual measured debt.
    signals.obsolete_generation_bytes = u64::MAX;
    if StorageDebtController
        .evaluate(signals)
        .state
        .admits_mutation()
    {
        return None;
    }
    signals.obsolete_generation_bytes = generation_bytes();
    let pressure = StorageDebtController.evaluate(signals);
    (!pressure.state.admits_mutation()).then_some(pressure)
}

impl DurableStore {
    /// The cache is scoped to the exact generation path, including rotations
    /// and replay of another branch's private WAL.
    fn load_wal_recovery_fence(
        &mut self,
    ) -> Result<Option<super::super::wal_fence::WalRecoveryFence>> {
        if let Some((path, fence)) = &self.wal_recovery_fence
            && path == &self.wal_path
        {
            return Ok(*fence);
        }
        // Fence discovery belongs to the same internal WAL admission scope.
        // A cold lookup must not borrow an exhausted foreground FD budget.
        let _operation = self.file_descriptor_context().internal_operation()?;
        let fence = super::super::wal_fence::WalRecoveryFence::load(
            &self.wal_path,
            self.wal_generation,
            self.wal_replay_start_lsn,
        )?;
        self.wal_recovery_fence = Some((self.wal_path.clone(), fence));
        Ok(fence)
    }

    fn publish_wal_recovery_fence(&mut self, bytes: u64, next_lsn: u64) -> Result<()> {
        let fence = super::super::wal_fence::WalRecoveryFence {
            generation: self.wal_generation,
            start_lsn: self.wal_replay_start_lsn,
            protected_bytes: bytes.max(WAL_BINARY_FILE_HEADER_BYTES as u64),
            next_lsn,
        };
        if let Some(previous) = super::super::wal_fence::WalRecoveryFence::load(
            &self.wal_path,
            self.wal_generation,
            self.wal_replay_start_lsn,
        )? {
            previous.validate_retained(fence.protected_bytes, fence.next_lsn)?;
        }
        let captured;
        let directory = match &self.wal_append_owner {
            Some(owner) => owner.captured_directory(),
            None => {
                captured = crate::file_io::SourceDirectory::capture_for_path(
                    self.wal_path
                        .parent()
                        .ok_or_else(|| HawDBError::StorageIntegrity("WAL has no parent".into()))?,
                )?;
                &captured
            }
        };
        fence.publish(&self.wal_path, directory)?;
        self.wal_recovery_fence = Some((self.wal_path.clone(), Some(fence)));
        Ok(())
    }

    fn begin_relaxed_wal_interval(&mut self) -> Result<()> {
        if self.durability == DurabilityPolicy::SyncOnCheckpoint
            && self.load_wal_recovery_fence()?.is_none()
        {
            // Never retroactively classify an existing prefix as disposable.
            self.publish_wal_recovery_fence(self.wal_bytes, self.next_lsn)?;
        }
        Ok(())
    }

    fn protect_wal_sync(&mut self, bytes: u64, next_lsn: u64) -> Result<()> {
        if let Some(fence) = self.load_wal_recovery_fence()? {
            if bytes < fence.protected_bytes || next_lsn < fence.next_lsn {
                return Err(HawDBError::StorageIntegrity(
                    "WAL synchronization fence moved backwards".into(),
                ));
            }
            // A visible fence can be an interrupted rename whose directory
            // barrier was never acknowledged. Re-publish even equal bounds.
            self.publish_wal_recovery_fence(bytes, next_lsn)?;
        }
        Ok(())
    }

    pub(in crate::store) fn begin_wal_sync_group(&mut self) -> Result<bool> {
        if self.durability != DurabilityPolicy::SyncOnEveryWrite {
            return Ok(false);
        }
        if self.wal_sync_group.is_some() {
            return Err(HawDBError::Storage(
                "nested WAL sync groups are not allowed".to_string(),
            ));
        }
        self.wal_sync_group = Some(WalSyncGroupState::default());
        Ok(true)
    }

    pub(in crate::store) fn wal_sync_group_progress(&self) -> WalSyncGroupProgress {
        self.wal_sync_group
            .map_or_else(WalSyncGroupProgress::default, WalSyncGroupState::progress)
    }

    pub(in crate::store) const fn wal_sync_group_active(&self) -> bool {
        self.wal_sync_group.is_some()
    }

    pub(in crate::store) fn set_synced_wal_bytes(&mut self, bytes: u64) {
        self.wal_bytes = bytes;
        self.synced_wal_bytes = bytes;
    }

    pub(in crate::store) fn has_wal_sync_telemetry(&self) -> bool {
        self.telemetry.is_some() || self.wal_sync_metrics.is_some()
    }

    fn record_wal_sync_telemetry(
        &self,
        kind: WalSyncKind,
        success: bool,
        sync_data_micros: u64,
        namespace_sync_micros: u64,
        total_micros: u64,
        wal_bytes: u64,
    ) {
        let event = WalSyncTelemetry {
            kind,
            success,
            sync_data_micros,
            namespace_sync_micros,
            total_micros,
            wal_bytes,
            generation: self.wal_generation,
        };
        if let Some(telemetry) = &self.telemetry {
            telemetry.record_wal_sync(event);
        } else if let Some(metrics) = &self.wal_sync_metrics {
            metrics.record(event);
        }
    }

    pub(in crate::store) fn finish_wal_sync_group(&mut self) -> Result<WalSyncGroupFlush> {
        let Some(group) = self.wal_sync_group.take() else {
            return Ok(WalSyncGroupFlush::default());
        };
        if group.is_empty() {
            return Ok(WalSyncGroupFlush::default());
        }
        wal_group_sync_failpoint()?;
        let started = std::time::Instant::now();
        let has_telemetry = self.has_wal_sync_telemetry();
        let mut sync_data_micros = 0u64;
        let mut namespace_sync_micros = 0u64;
        let wal_bytes = self.wal_bytes;
        let synced_delta_bytes = wal_bytes.saturating_sub(self.synced_wal_bytes);
        let sync_result: Result<()> = (|| {
            self.protect_wal_sync(self.wal_bytes, self.next_lsn)?;
            let file = self.wal_append_file.as_ref().ok_or_else(|| {
                HawDBError::Storage(
                    "WAL sync group has entries without an open append handle".to_string(),
                )
            })?;
            self.require_captured_wal_append(file)?;
            let data_started = has_telemetry.then(std::time::Instant::now);
            let data_result = file.file().sync_data();
            if let Some(t) = data_started {
                sync_data_micros = elapsed_micros(t);
            }
            data_result?;
            if group.requires_parent_sync() || !self.wal_namespace_known_durable {
                #[cfg(test)]
                crate::store::read_dependencies::source_sync_failpoint(
                    crate::store::read_dependencies::SourceSyncFailure::Directory,
                )?;
                let ns_started = has_telemetry.then(std::time::Instant::now);
                let ns_result = self.sync_wal_namespace();
                if let Some(t) = ns_started {
                    namespace_sync_micros = elapsed_micros(t);
                }
                ns_result?;
                self.wal_namespace_known_durable = true;
            }
            self.require_captured_wal_append(file)?;
            Ok(())
        })();
        let total_micros = elapsed_micros(started);
        if sync_result.is_ok() {
            self.synced_wal_bytes = wal_bytes;
        }
        self.record_wal_sync_telemetry(
            WalSyncKind::SyncGroup,
            sync_result.is_ok(),
            sync_data_micros,
            namespace_sync_micros,
            total_micros,
            synced_delta_bytes,
        );
        sync_result?;
        self.advance_known_durable_commit_epoch(self.wal_commit_epoch);
        process_crash_failpoint("after_wal_sync");
        Ok(group.into_flush(total_micros))
    }

    pub(in crate::store) fn wal_age_millis(&self) -> Option<u64> {
        let elapsed = self.wal_uncheckpointed_since?.elapsed();
        Some(u64::try_from(elapsed.as_millis()).unwrap_or(u64::MAX))
    }

    pub(in crate::store) fn append_single(
        &mut self,
        op: &WalOp,
        pressure_signals: StoragePressureSignals,
    ) -> Result<()> {
        let mut payload = std::mem::take(&mut self.wal_payload_scratch);
        let encode_result = encode_binary_wal_single_into(
            self.next_lsn,
            op,
            self.wal_commit_epoch.saturating_add(1),
            &mut payload,
        );
        let result = match encode_result {
            Err(error) => Err(error),
            Ok(()) => {
                if self
                    .max_record_bytes
                    .is_some_and(|limit| payload.len() > limit)
                {
                    Err(wal_record_limit(
                        WalRecordLimit::RecordBytes,
                        payload.len(),
                        self.max_record_bytes.unwrap_or_default(),
                    ))
                } else {
                    self.append_single_encoded_record(&payload, 1, pressure_signals)
                }
            }
        };
        restore_wal_scratch(&mut self.wal_payload_scratch, payload);
        result
    }

    pub(in crate::store) fn append_batch(
        &mut self,
        ops: &[WalOp],
        pressure_signals: StoragePressureSignals,
    ) -> Result<()> {
        let operation_count = ops.len();
        if self
            .max_batch_operations
            .is_some_and(|limit| operation_count > limit)
        {
            return Err(wal_record_limit(
                WalRecordLimit::BatchOperations,
                operation_count,
                self.max_batch_operations.unwrap_or_default(),
            ));
        }
        let mut payload = std::mem::take(&mut self.wal_payload_scratch);
        if let Err(error) = encode_binary_wal_batch_into(
            self.next_lsn,
            ops,
            self.wal_commit_epoch.saturating_add(1),
            &mut payload,
        ) {
            restore_wal_scratch(&mut self.wal_payload_scratch, payload);
            return Err(error);
        }
        if self
            .max_record_bytes
            .is_none_or(|limit| payload.len() <= limit)
        {
            let result =
                self.append_single_encoded_record(&payload, operation_count, pressure_signals);
            restore_wal_scratch(&mut self.wal_payload_scratch, payload);
            return result;
        }
        // Oversized payloads take the chunking path, which consumes and drops
        // `payload` without pinning its capacity in `wal_payload_scratch`.
        self.append_encoded_batch(payload, operation_count, pressure_signals)
    }

    pub(in crate::store) fn append_prepared_batch(
        &mut self,
        prepared: crate::wal::binary::PreparedWalBatch,
        pressure_signals: StoragePressureSignals,
    ) -> Result<()> {
        let operation_count = prepared.operation_count();
        if self
            .max_batch_operations
            .is_some_and(|limit| operation_count > limit)
        {
            return Err(wal_record_limit(
                WalRecordLimit::BatchOperations,
                operation_count,
                self.max_batch_operations.unwrap_or_default(),
            ));
        }
        let payload = prepared.bind(self.next_lsn, self.wal_commit_epoch.saturating_add(1));
        self.append_encoded_batch(payload, operation_count, pressure_signals)
    }

    fn append_encoded_batch(
        &mut self,
        payload: Vec<u8>,
        operation_count: usize,
        pressure_signals: StoragePressureSignals,
    ) -> Result<()> {
        match split_encoded_batch_into_chunks(payload, self.max_record_bytes) {
            Ok(EncodedWalCommit::SingleRecord(payload)) => {
                self.append_encoded_records(&[payload], operation_count, pressure_signals)
            }
            Ok(EncodedWalCommit::ChunkedRecords(payloads)) => {
                self.append_encoded_records(&payloads, operation_count, pressure_signals)
            }
            Err((requested, maximum)) => Err(wal_record_limit(
                WalRecordLimit::RecordBytes,
                requested,
                maximum,
            )),
        }
    }

    fn append_single_encoded_record(
        &mut self,
        payload: &[u8],
        operation_count: usize,
        pressure_signals: StoragePressureSignals,
    ) -> Result<()> {
        let position = self
            .wal_bytes
            .saturating_sub(WAL_BINARY_FILE_HEADER_BYTES as u64);
        let mut framed = std::mem::take(&mut self.wal_frame_scratch);
        frame_binary_wal_record_into(self.wal_generation, payload, position, &mut framed);
        let total_record_bytes = framed.len();
        let result = self.write_framed_records(
            &[framed.as_slice()],
            total_record_bytes,
            operation_count,
            pressure_signals,
        );
        restore_wal_scratch(&mut self.wal_frame_scratch, framed);
        result
    }

    fn append_encoded_records(
        &mut self,
        payloads: &[Vec<u8>],
        operation_count: usize,
        pressure_signals: StoragePressureSignals,
    ) -> Result<()> {
        debug_assert!(!payloads.is_empty());
        if payloads.len() == 1 {
            return self.append_single_encoded_record(
                &payloads[0],
                operation_count,
                pressure_signals,
            );
        }
        let mut position = self
            .wal_bytes
            .saturating_sub(WAL_BINARY_FILE_HEADER_BYTES as u64);
        let mut framed_records = Vec::with_capacity(payloads.len());
        let mut total_record_bytes = 0usize;
        for payload in payloads {
            let framed = frame_binary_wal_record(self.wal_generation, payload, position);
            position = position.saturating_add(framed.len() as u64);
            total_record_bytes = total_record_bytes.saturating_add(framed.len());
            framed_records.push(framed);
        }
        let slices: Vec<&[u8]> = framed_records.iter().map(Vec::as_slice).collect();
        self.write_framed_records(
            &slices,
            total_record_bytes,
            operation_count,
            pressure_signals,
        )
    }

    fn write_framed_records(
        &mut self,
        framed_records: &[&[u8]],
        total_record_bytes: usize,
        operation_count: usize,
        pressure_signals: StoragePressureSignals,
    ) -> Result<()> {
        let initial_header_bytes = if self.wal_bytes == 0 {
            WAL_BINARY_FILE_HEADER_BYTES as u64
        } else {
            0
        };
        let started = std::time::Instant::now();
        let record_bytes = total_record_bytes as u64;
        let byte_count = record_bytes.saturating_add(initial_header_bytes);
        self.ensure_wal_admission(
            self.wal_bytes.saturating_add(byte_count),
            byte_count,
            pressure_signals,
        )?;
        // Native ownership checks and namespace barriers may open temporary
        // handles. Fund those before any record bytes can reach the WAL.
        let _descriptors = self.reserve_wal_operation_resources()?;
        if self.wal_bytes == 0 {
            // Atomically publish a synced 28-byte WAL header before creating
            // any `.sync` fence or appending the first record. Otherwise power
            // loss or ENOSPC mid-header can leave a 0..27 byte or zero-filled
            // `wal.0.hawdb` that fails closed on reopen with `MissingHeader`/
            // `HeaderTorn`.
            self.prepare_wal_generation_with_start_lsn(
                self.wal_generation,
                self.wal_replay_start_lsn,
            )
            .map_err(|error| {
                if matches!(error, HawDBError::DiskCapacity(_)) {
                    let message = format!("WAL header initialization failed: {error}");
                    error.with_storage_outcome(
                        "wal_header_prepare",
                        hawdb_core::error::DiskCapacityRecovery::RetryAfterSpaceAvailable,
                        message,
                    )
                } else {
                    error
                }
            })?;
            self.set_synced_wal_bytes(WAL_BINARY_FILE_HEADER_BYTES as u64);
            self.wal_free_space_probe.wal_bytes_since_probe = self
                .wal_free_space_probe
                .wal_bytes_since_probe
                .saturating_add(WAL_BINARY_FILE_HEADER_BYTES as u64);
        }
        self.begin_relaxed_wal_interval()?;
        process_crash_failpoint("before_wal_append");
        let sync_deferred = self.wal_sync_group.is_some();
        let result = match self.take_wal_append() {
            Err(error) => Err(error),
            Ok((file, created)) => {
                #[cfg(test)]
                if self.wal_append_owner.is_some() {
                    super::AFTER_CAPTURED_WAL_APPEND_OPEN.with(|hook| {
                        if let Some(hook) = hook.borrow_mut().take() {
                            hook();
                        }
                    });
                }
                let write_result: Result<()> = (|| {
                    let mut writer = file.file();
                    #[cfg(any(test, feature = "test-support", debug_assertions))]
                    {
                        if std::env::var(crate::store::PROCESS_CRASH_POINT_ENV).as_deref()
                            == Ok("during_wal_append")
                        {
                            let cut = std::env::var("HAWDB_TEST_WAL_APPEND_CUT")
                                .ok()
                                .and_then(|value| value.parse::<usize>().ok())
                                .unwrap_or(total_record_bytes / 2)
                                .min(total_record_bytes);
                            let mut remaining = cut;
                            for framed in framed_records {
                                if remaining == 0 {
                                    break;
                                }
                                let take = remaining.min(framed.len());
                                writer.write_all(&framed[..take])?;
                                remaining -= take;
                            }
                            process_crash_failpoint("during_wal_append");
                        }
                    }
                    #[cfg(any(test, feature = "test-support"))]
                    {
                        if matches!(
                            crate::store::WAL_APPEND_FAILURE.get(),
                            Some(
                                crate::store::WalAppendFailure::PartialWrite
                                    | crate::store::WalAppendFailure::Rollback
                            )
                        ) {
                            let mut remaining = total_record_bytes / 2;
                            for framed in framed_records {
                                if remaining == 0 {
                                    break;
                                }
                                let take = remaining.min(framed.len());
                                writer.write_all(&framed[..take])?;
                                remaining -= take;
                            }
                            if crate::store::WAL_APPEND_FAILURE.get()
                                == Some(crate::store::WalAppendFailure::PartialWrite)
                            {
                                crate::store::WAL_APPEND_FAILURE.take();
                            }
                            return Err(
                                std::io::Error::from(std::io::ErrorKind::StorageFull).into()
                            );
                        }
                    }
                    for framed in framed_records {
                        writer.write_all(framed)?;
                    }
                    Ok(())
                })();
                let append_result = match write_result {
                    Err(error) => {
                        match self.rollback_failed_wal_write(file.file()) {
                            Ok(()) => {
                                // A group may still need this handle to acknowledge
                                // earlier entries even when no later write retries.
                                self.wal_append_file = Some(Arc::clone(&file));
                                let message = format!(
                                    "WAL write failed and was rolled back to byte {}: {error}",
                                    self.wal_bytes
                                );
                                Err(error.with_storage_outcome("wal_append_rolled_back", hawdb_core::error::DiskCapacityRecovery::RetryAfterSpaceAvailable, message))
                            }
                            Err(rollback_error) => {
                                let message = format!("WAL write failed: {error}; rollback to byte {} failed: {rollback_error}; close and recover the database", self.wal_bytes);
                                let cause = if matches!(error, HawDBError::DiskCapacity(_)) {
                                    error
                                } else {
                                    rollback_error
                                };
                                Err(cause.with_storage_outcome(
                                    "wal_rollback_failed",
                                    hawdb_core::error::DiskCapacityRecovery::ReopenRequired,
                                    message,
                                ))
                            }
                        }
                    }
                    Ok(()) => {
                        process_crash_failpoint("after_wal_append");
                        let sync_result =
                            self.finish_wal_append(file.as_ref(), created, record_bytes);
                        if sync_result.is_ok() && !sync_deferred {
                            process_crash_failpoint("after_wal_sync");
                        }
                        sync_result.map_err(|error| {
                            let message = format!("WAL append outcome is uncertain after writing the complete record: {error}");
                            error.with_storage_outcome("wal_sync", hawdb_core::error::DiskCapacityRecovery::ReopenRequired, message)
                        })
                    }
                };
                match append_result {
                    Ok(fsync_micros) => {
                        self.wal_append_file = Some(file);
                        Ok(fsync_micros)
                    }
                    Err(error) => {
                        // A poisoned store still owns the actual uncertain file.
                        // Keep its native evidence until the store closes; a
                        // directory lease cannot substitute for this object.
                        if self.wal_append_owner.is_some() {
                            self.wal_append_file = Some(file);
                        }
                        Err(error)
                    }
                }
            }
        };
        if let Some(telemetry) = &self.telemetry {
            telemetry.record_wal_append(WalAppendTelemetry {
                success: result.is_ok(),
                elapsed_micros: elapsed_micros(started),
                operation_count,
                byte_count,
                fsync_micros: result.as_ref().copied().unwrap_or_default(),
                generation: self.wal_generation,
            });
        }
        if result.is_ok() {
            self.wal_uncheckpointed_since
                .get_or_insert_with(std::time::Instant::now);
            self.next_lsn += 1;
            self.wal_commit_epoch = self.wal_commit_epoch.saturating_add(1);
            if self.durability == DurabilityPolicy::SyncOnEveryWrite && !sync_deferred {
                self.advance_known_durable_commit_epoch(self.wal_commit_epoch);
            }
            self.wal_bytes = self.wal_bytes.saturating_add(record_bytes);
            self.wal_free_space_probe.wal_bytes_since_probe = self
                .wal_free_space_probe
                .wal_bytes_since_probe
                .saturating_add(record_bytes);
            if let Some(group) = &mut self.wal_sync_group {
                group.record_entry(byte_count);
            }
        }
        result.map(|_| ())
    }

    /// Synchronizes the complete currently applied WAL prefix without changing
    /// the policy for subsequent commits. The checkpoint closure is already
    /// durable; canonical WAL records contain the complete transaction payload.
    pub(in crate::store) fn synchronize_source_prefix(&mut self) -> Result<u64> {
        if self.wal_sync_group.is_some() {
            return Err(HawDBError::Execution(
                "cannot synchronize a projection source inside a WAL sync group".into(),
            ));
        }
        if self.known_durable_commit_epoch >= self.wal_commit_epoch {
            return Ok(self.known_durable_commit_epoch);
        }
        if self.read_only {
            return Err(HawDBError::ReadOnly {
                operation: "synchronize_source_prefix",
            });
        }
        let _descriptors = self.reserve_wal_operation_resources()?;
        // Recovered databases need not have an append handle yet. Never create
        // an empty WAL to replace missing recovery evidence.
        let file = if let Some(file) = &self.wal_append_file {
            Arc::clone(file)
        } else {
            if self.wal_append_owner.is_some() {
                return Err(HawDBError::StorageIntegrity(
                    "captured WAL append handle was lost".into(),
                ));
            }
            Arc::new(WalAppendFile::new(
                OpenOptions::new()
                    .descriptor_kind(crate::file_descriptors::DescriptorKind::MutableWal)
                    .append(true)
                    .open(&self.wal_path)?,
            ))
        };
        self.require_captured_wal_append(&file)?;
        if file.file().metadata()?.len() != self.wal_bytes
            || (self.wal_append_owner.is_none()
                && fs::metadata(&self.wal_path)?.len() != self.wal_bytes)
        {
            return Err(HawDBError::StorageIntegrity(
                "projection source WAL length changed outside the committed boundary".into(),
            ));
        }
        self.protect_wal_sync(self.wal_bytes, self.next_lsn)?;
        let has_telemetry = self.has_wal_sync_telemetry();
        let started = has_telemetry.then(std::time::Instant::now);
        let mut sync_data_micros = 0u64;
        let mut namespace_sync_micros = 0u64;
        let wal_bytes = self.wal_bytes;
        let synced_delta_bytes = wal_bytes.saturating_sub(self.synced_wal_bytes);
        let synchronization: Result<()> = (|| {
            #[cfg(test)]
            crate::store::read_dependencies::source_sync_failpoint(
                crate::store::read_dependencies::SourceSyncFailure::Wal,
            )?;
            let data_started = has_telemetry.then(std::time::Instant::now);
            let data_result = file.file().sync_data();
            if let Some(t) = data_started {
                sync_data_micros = elapsed_micros(t);
            }
            data_result?;
            // Relaxed creation can leave the WAL name unsynchronized even
            // though the complete transaction was flushed to the OS.
            if !self.wal_namespace_known_durable {
                #[cfg(test)]
                crate::store::read_dependencies::source_sync_failpoint(
                    crate::store::read_dependencies::SourceSyncFailure::Directory,
                )?;
                let ns_started = has_telemetry.then(std::time::Instant::now);
                let ns_result = self.sync_wal_namespace();
                if let Some(t) = ns_started {
                    namespace_sync_micros = elapsed_micros(t);
                }
                ns_result?;
                self.wal_namespace_known_durable = true;
            }
            self.require_captured_wal_append(&file)
        })();
        if synchronization.is_ok() {
            self.synced_wal_bytes = wal_bytes;
        }
        if let Some(t) = started {
            self.record_wal_sync_telemetry(
                WalSyncKind::SourcePrefix,
                synchronization.is_ok(),
                sync_data_micros,
                namespace_sync_micros,
                elapsed_micros(t),
                synced_delta_bytes,
            );
        }
        synchronization.map_err(|error| {
            let message =
                format!("projection source synchronization outcome is uncertain: {error}");
            error.with_storage_outcome(
                "source_prefix_sync",
                hawdb_core::error::DiskCapacityRecovery::ReopenRequired,
                message,
            )
        })?;
        self.advance_known_durable_commit_epoch(self.wal_commit_epoch);
        Ok(self.known_durable_commit_epoch)
    }

    pub(in crate::store) const fn known_durable_commit_epoch(&self) -> u64 {
        self.known_durable_commit_epoch
    }

    /// Records that every commit through `epoch` is on stable storage. The
    /// known-durable epoch never decreases (#2066).
    pub(in crate::store) fn advance_known_durable_commit_epoch(&mut self, epoch: u64) {
        self.known_durable_commit_epoch = self.known_durable_commit_epoch.max(epoch);
    }

    fn rollback_failed_wal_write(&mut self, file: &File) -> Result<()> {
        #[cfg(test)]
        BEFORE_WAL_ROLLBACK.with(|hook| {
            if let Some(hook) = hook.borrow_mut().take() {
                hook();
            }
        });
        #[cfg(any(test, feature = "test-support"))]
        if crate::store::WAL_APPEND_FAILURE.take() == Some(crate::store::WalAppendFailure::Rollback)
        {
            return Err(std::io::Error::from(std::io::ErrorKind::PermissionDenied).into());
        }
        self.protect_wal_sync(
            self.wal_bytes.max(WAL_BINARY_FILE_HEADER_BYTES as u64),
            self.next_lsn,
        )?;
        let empty_header = encode_binary_wal_header(self.wal_generation, self.wal_replay_start_lsn);
        self.wal_bytes = file.rollback_wal_append(self.wal_bytes, &empty_header)?;
        self.synced_wal_bytes = self.synced_wal_bytes.min(self.wal_bytes);
        // Keep even a newly created WAL's valid empty header. Removing its saved pathname
        // could unlink a replacement. A retry reuses this same append handle;
        // its eventual commit still synchronizes the unsynchronized namespace.
        // This observation refuses reuse after replacement; it does not grant
        // authority for any later pathname mutation.
        if !file.matches_native_path(&self.wal_path)? {
            return Err(HawDBError::StorageIntegrity(
                "WAL name changed during append rollback".into(),
            ));
        }
        self.wal_free_space_probe = WalFreeSpaceProbeState::default();
        Ok(())
    }

    fn ensure_wal_admission(
        &mut self,
        projected_wal_bytes: u64,
        pending_wal_bytes: u64,
        mut signals: StoragePressureSignals,
    ) -> Result<()> {
        if let Some(capacity) =
            self.ensure_disk_capacity_admits_write("wal_admission", pending_wal_bytes)?
        {
            signals.disk_capacity = Some(capacity);
        }
        let available_free_space_bytes = self
            .available_space_for_wal_admission()?
            .saturating_sub(pending_wal_bytes);
        let reclamation = self.generation_reclamation_debt();
        signals.wal_bytes = projected_wal_bytes;
        signals.max_wal_bytes = self.max_wal_bytes;
        signals.generation_reclamation_retry_required = reclamation.retry_required;
        signals.generation_reclamation_pending_files = reclamation.pending_file_count;
        signals.generation_reclamation_pending_bytes = reclamation.pending_bytes;
        signals.oldest_reader_commit_epoch = self.oldest_reader_commit_epoch;
        signals.estimated_checkpoint_temporary_bytes = signals
            .estimated_checkpoint_temporary_bytes
            .saturating_add(pending_wal_bytes.saturating_mul(CHECKPOINT_TEMPORARY_SPACE_MULTIPLIER))
            .max(MIN_CHECKPOINT_TEMPORARY_SPACE_BYTES);
        signals.available_free_space_bytes = Some(available_free_space_bytes);
        let Some(pressure) = wal_admission_refusal(signals, || {
            self.obsolete_generation_bytes(self.oldest_reader_commit_epoch)
        }) else {
            return Ok(());
        };
        // A refused writer cannot advance the byte watermark. Retry must
        // measure space again instead of retaining a full-disk observation.
        self.wal_free_space_probe.last_available_bytes = None;
        let reasons = pressure
            .reason_codes
            .iter()
            .map(|reason| reason.as_str())
            .collect::<Vec<_>>()
            .join(",");
        use hawdb_storage::pressure::StoragePressureReasonCode as Reason;
        let has = |reason| pressure.reason_codes.contains(&reason);
        let checkpoint_recovers = !has(Reason::IntegrityPoisoned) && !has(Reason::FreeSpaceReserve);
        let recovery = if has(Reason::IntegrityPoisoned) {
            "close and reopen the database before retrying"
        } else if has(Reason::FreeSpaceReserve) {
            "free storage space before retrying"
        } else {
            "checkpoint the database before retrying"
        };
        let message = format!(
            "WAL append rejected by storage pressure: state={}, projected_wal_bytes={projected_wal_bytes}, max_wal_bytes={}, available_free_space_bytes={}, estimated_checkpoint_temporary_bytes={}, reasons={reasons}; {recovery}",
            pressure.state.as_str(),
            self.max_wal_bytes.unwrap_or_default(),
            pressure.available_free_space_bytes.unwrap_or_default(),
            pressure.estimated_checkpoint_temporary_bytes,
        );
        if pressure
            .reason_codes
            .contains(&hawdb_storage::pressure::StoragePressureReasonCode::FreeSpaceReserve)
        {
            Err(HawDBError::DiskCapacity(
                hawdb_core::error::DiskCapacityError {
                    kind: hawdb_core::error::DiskCapacityErrorKind::Admission,
                    recovery: hawdb_core::error::DiskCapacityRecovery::RetryAfterSpaceAvailable,
                    operation: "wal_temporary_space_admission".into(),
                    os_code: None,
                    message,
                },
            ))
        } else {
            // The WAL reaching `max_wal_bytes` is typed and retryable after a
            // checkpoint when the append alone fits (#2093); other refusals stay
            // untyped. Both display the same text.
            let wal_cause = if has(Reason::WalHardLimit) {
                Some(WalLimitCause::OverLimit)
            } else if has(Reason::WalDeferThreshold) {
                Some(WalLimitCause::StoragePressure)
            } else {
                None
            };
            match (wal_cause, self.max_wal_bytes) {
                (Some(cause), Some(limit)) if checkpoint_recovers => {
                    // A checkpoint starts a fresh WAL, so the same record is
                    // appended with the file header; it is admitted only below
                    // the deferral threshold.
                    let header = WAL_BINARY_FILE_HEADER_BYTES as u64;
                    let current = projected_wal_bytes.saturating_sub(pending_wal_bytes);
                    let record = if current == 0 {
                        pending_wal_bytes.saturating_sub(header)
                    } else {
                        pending_wal_bytes
                    };
                    let fits_after_checkpoint = record.saturating_add(header)
                        < hawdb_storage::pressure::storage_pressure_defer_bytes(limit);
                    Err(HawDBError::WalLimitExceeded {
                        limit: Box::new(WalLimitError::new(
                            cause,
                            current,
                            pending_wal_bytes,
                            limit,
                            fits_after_checkpoint,
                        )),
                        message,
                    })
                }
                _ => Err(HawDBError::Storage(message)),
            }
        }
    }

    pub(in crate::store) fn ensure_disk_capacity_admits_write(
        &self,
        operation: &str,
        estimated_bytes: u64,
    ) -> Result<Option<hawdb_storage::pressure::DiskCapacitySnapshot>> {
        let Some(capacity) = self.disk_capacity_snapshot(estimated_bytes) else {
            return Ok(None);
        };
        Self::check_disk_capacity(operation, capacity)?;
        Ok(Some(capacity))
    }

    /// Probes the destination volume's nearest existing ancestor using an
    /// independent one-shot monitor so writes targeting external volumes do
    /// not share the source WAL monitor's hysteresis or fire source observers.
    pub(in crate::store) fn ensure_disk_capacity_admits_destination(
        &self,
        operation: &str,
        destination: &std::path::Path,
    ) -> Result<Option<hawdb_storage::pressure::DiskCapacitySnapshot>> {
        self.ensure_disk_capacity_admits_destination_write(operation, destination, 0)
    }

    /// Like [`Self::ensure_disk_capacity_admits_destination`], projecting
    /// `estimated_bytes` locally on the destination snapshot.
    pub(in crate::store) fn ensure_disk_capacity_admits_destination_write(
        &self,
        operation: &str,
        destination: &std::path::Path,
        estimated_bytes: u64,
    ) -> Result<Option<hawdb_storage::pressure::DiskCapacitySnapshot>> {
        let Some(capacity) =
            self.disk_capacity_snapshot_for_destination(destination, estimated_bytes)
        else {
            return Ok(None);
        };
        Self::check_disk_capacity(operation, capacity)?;
        Ok(Some(capacity))
    }

    /// Probes the volume of a captured [`crate::file_io::SourceDirectory`]
    /// directly without consulting a replaceable pathname, using an independent
    /// one-shot monitor.
    pub(in crate::store) fn ensure_disk_capacity_admits_directory(
        &self,
        operation: &str,
        directory: &crate::file_io::SourceDirectory,
        estimated_bytes: u64,
    ) -> Result<Option<hawdb_storage::pressure::DiskCapacitySnapshot>> {
        let Some(capacity) =
            self.evaluate_destination_capacity(|| directory.volume_space().ok(), estimated_bytes)
        else {
            return Ok(None);
        };
        Self::check_disk_capacity(operation, capacity)?;
        Ok(Some(capacity))
    }

    pub(in crate::store) fn disk_capacity_snapshot_for_destination(
        &self,
        destination: &std::path::Path,
        pending_bytes: u64,
    ) -> Option<hawdb_storage::pressure::DiskCapacitySnapshot> {
        self.evaluate_destination_capacity(
            || {
                let mut probe_dir = destination;
                while !probe_dir.exists() {
                    let Some(parent) = probe_dir.parent() else {
                        break;
                    };
                    if parent.as_os_str().is_empty() {
                        probe_dir = std::path::Path::new(".");
                        break;
                    }
                    probe_dir = parent;
                }
                hawdb_storage::pressure::disk_capacity::probe(probe_dir)
            },
            pending_bytes,
        )
    }

    fn evaluate_destination_capacity(
        &self,
        probe: impl FnOnce() -> Option<(u64, u64)>,
        pending_bytes: u64,
    ) -> Option<hawdb_storage::pressure::DiskCapacitySnapshot> {
        let policy = self.disk_capacity_policy()?;
        #[cfg(any(test, feature = "test-support"))]
        let sample = self
            .destination_capacity_sample_override
            .or(self.disk_capacity_sample_override)
            .unwrap_or_else(probe);
        #[cfg(not(any(test, feature = "test-support")))]
        let sample = probe();
        let capacity = hawdb_storage::pressure::disk_capacity::DiskCapacityMonitor::default()
            .observe(policy, sample);
        Some(Self::project_pending_bytes(capacity, pending_bytes))
    }

    fn project_pending_bytes(
        mut snapshot: hawdb_storage::pressure::DiskCapacitySnapshot,
        pending_bytes: u64,
    ) -> hawdb_storage::pressure::DiskCapacitySnapshot {
        if pending_bytes > 0
            && let Some(available) = snapshot.available_bytes
        {
            let projected = available.saturating_sub(pending_bytes);
            snapshot.available_bytes = Some(projected);
            if projected == 0 || projected < snapshot.thresholds.stop_bytes {
                snapshot.state = hawdb_storage::pressure::DiskCapacityState::Stopped;
            } else if snapshot.state == hawdb_storage::pressure::DiskCapacityState::Healthy
                && projected < snapshot.thresholds.warning_bytes
            {
                snapshot.state = hawdb_storage::pressure::DiskCapacityState::Low;
            }
        }
        snapshot
    }

    pub(super) fn check_disk_capacity(
        operation: &str,
        capacity: hawdb_storage::pressure::DiskCapacitySnapshot,
    ) -> Result<()> {
        if !capacity.admits_mutation() {
            return Err(HawDBError::DiskCapacity(
                hawdb_core::error::DiskCapacityError {
                    kind: if capacity.observation_known {
                        hawdb_core::error::DiskCapacityErrorKind::Admission
                    } else {
                        hawdb_core::error::DiskCapacityErrorKind::ProbeUnavailable
                    },
                    recovery: hawdb_core::error::DiskCapacityRecovery::RetryAfterSpaceAvailable,
                    operation: operation.into(),
                    os_code: None,
                    message: format!("disk capacity admission refused: {capacity:?}"),
                },
            ));
        }
        Ok(())
    }

    pub(in crate::store) fn disk_capacity_snapshot(
        &self,
        pending_bytes: u64,
    ) -> Option<hawdb_storage::pressure::DiskCapacitySnapshot> {
        let snapshot = loop {
            let (policy, generation) = self.disk_capacity_policy_with_generation()?;
            #[cfg(any(test, feature = "test-support"))]
            let sample = self
                .disk_capacity_sample_override
                .unwrap_or_else(|| hawdb_storage::pressure::disk_capacity::probe(&self.root_path));
            #[cfg(not(any(test, feature = "test-support")))]
            let sample = hawdb_storage::pressure::disk_capacity::probe(&self.root_path);
            // Observe the actual volume sample on the shared monitor so a single
            // oversized request never latches global hysteresis into `Stopped`.
            // Retry if a concurrent policy update bumped the generation so
            // replacing one policy with another never silently bypasses admission.
            if let Some(snapshot) = self
                .disk_capacity_monitor
                .observe_if_generation(policy, generation, sample)
            {
                break snapshot;
            }
        };
        Some(Self::project_pending_bytes(snapshot, pending_bytes))
    }

    pub(in crate::store) fn available_storage_space_for_checkpoint(&self) -> Option<u64> {
        #[cfg(any(test, feature = "test-support"))]
        if let Some(bytes) = self.wal_free_space_probe.available_bytes_override {
            return Some(bytes);
        }
        available_storage_space(&self.root_path)
    }

    fn available_space_for_wal_admission(&mut self) -> Result<u64> {
        let probe_required = self.wal_free_space_probe.last_available_bytes.is_none()
            || self.wal_free_space_probe.wal_bytes_since_probe
                >= WAL_FREE_SPACE_PROBE_INTERVAL_BYTES;
        if probe_required {
            #[cfg(test)]
            let available = self
                .wal_free_space_probe
                .available_bytes_override
                .or_else(|| available_storage_space(&self.root_path));
            #[cfg(not(test))]
            let available = available_storage_space(&self.root_path);
            let available = available.ok_or_else(|| {
                HawDBError::DiskCapacity(hawdb_core::error::DiskCapacityError {
                    kind: hawdb_core::error::DiskCapacityErrorKind::ProbeUnavailable,
                    recovery: hawdb_core::error::DiskCapacityRecovery::RetryAfterSpaceAvailable,
                    operation: "wal_space_probe".into(),
                    os_code: None,
                    message:
                        "WAL append rejected because filesystem free space could not be inspected"
                            .into(),
                })
            })?;
            self.wal_free_space_probe.last_available_bytes = Some(available);
            self.wal_free_space_probe.wal_bytes_since_probe = 0;
            #[cfg(test)]
            {
                self.wal_free_space_probe.probe_count =
                    self.wal_free_space_probe.probe_count.saturating_add(1);
            }
        }
        Ok(self
            .wal_free_space_probe
            .last_available_bytes
            .unwrap_or_default()
            .saturating_sub(self.wal_free_space_probe.wal_bytes_since_probe))
    }

    #[cfg(any(test, feature = "test-support"))]
    pub(in crate::store) fn set_wal_available_space_override(&mut self, available_bytes: u64) {
        self.wal_free_space_probe.available_bytes_override = Some(available_bytes);
        self.wal_free_space_probe.last_available_bytes = None;
        self.wal_free_space_probe.wal_bytes_since_probe = 0;
    }

    #[cfg(test)]
    pub(in crate::store) fn wal_free_space_probe_count(&self) -> u64 {
        self.wal_free_space_probe.probe_count
    }

    fn reserve_wal_operation_resources(
        &mut self,
    ) -> Result<Option<crate::file_descriptors::DescriptorReservation>> {
        let has_fence = self.load_wal_recovery_fence()?.is_some();
        let needed = if self.wal_append_owner.is_some() {
            // Includes Windows directory/identity reopen and rollback checks.
            4
        } else {
            let base = usize::from(self.wal_append_file.is_none())
                + usize::from(!self.wal_namespace_known_durable)
                + if self.durability == DurabilityPolicy::SyncOnCheckpoint || has_fence {
                    3
                } else {
                    0
                };
            if self.wal_bytes == 0 {
                base.max(2)
            } else {
                base
            }
        };
        (needed != 0)
            .then(|| self.project_files.reserve_admission(needed))
            .transpose()
            .map_err(Into::into)
    }

    fn require_captured_wal_append(&self, file: &WalAppendFile) -> Result<()> {
        if let Some(owner) = &self.wal_append_owner {
            let parent = self.wal_path.parent().ok_or_else(|| {
                HawDBError::StorageIntegrity("captured WAL has no directory".into())
            })?;
            let matches = owner.owns_directory(parent)? && {
                #[cfg(any(unix, windows))]
                {
                    file.matches_native_path_in(
                        &self.wal_path,
                        &owner.captured_directory().operation_context(),
                    )?
                }
                #[cfg(not(any(unix, windows)))]
                file.file().matches_native_path(&self.wal_path)?
            };
            if !matches {
                return Err(HawDBError::StorageIntegrity(
                    "captured active WAL writer was replaced".into(),
                ));
            }
        }
        Ok(())
    }

    fn sync_wal_namespace(&self) -> Result<()> {
        if let Some(owner) = &self.wal_append_owner {
            let directory = owner.captured_directory();
            directory
                .sync(&directory.operation_context())
                .map_err(Into::into)
        } else {
            sync_parent_dir(&self.wal_path)
        }
    }

    fn take_wal_append(&mut self) -> Result<(Arc<WalAppendFile>, bool)> {
        if let Some(file) = &self.wal_append_file {
            self.require_captured_wal_append(file)?;
        } else if self.wal_append_owner.is_some() {
            return Err(HawDBError::StorageIntegrity(
                "captured WAL append handle was lost".into(),
            ));
        }
        if let Some(file) = self.wal_append_file.take() {
            return Ok((file, false));
        }
        let open_existing = || {
            OpenOptions::new()
                .descriptor_kind(crate::file_descriptors::DescriptorKind::MutableWal)
                .append(true)
                .open(&self.wal_path)
        };
        let (file, created) = if self.wal_bytes == 0 {
            match OpenOptions::new()
                .descriptor_kind(crate::file_descriptors::DescriptorKind::MutableWal)
                .append(true)
                .create_new(true)
                .open(&self.wal_path)
            {
                Ok(file) => (file, true),
                Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => {
                    (open_existing()?, false)
                }
                Err(error) => return Err(error.into()),
            }
        } else {
            (open_existing()?, false)
        };
        #[cfg(test)]
        {
            self.wal_append_open_count = self.wal_append_open_count.saturating_add(1);
        }
        Ok((Arc::new(WalAppendFile::new(file)), created))
    }

    fn finish_wal_append(
        &mut self,
        file: &WalAppendFile,
        created: bool,
        record_bytes: u64,
    ) -> Result<u64> {
        #[cfg(any(test, feature = "test-support"))]
        if crate::store::WAL_APPEND_FAILURE.take() == Some(crate::store::WalAppendFailure::Sync) {
            return Err(std::io::Error::other("injected WAL sync failure").into());
        }
        let mut writer = file.file();
        writer.flush()?;
        if self.wal_sync_group.is_some() {
            // Returning early skips the trailing check below, so validate the
            // captured WAL binding before deferring synchronization to the group.
            self.require_captured_wal_append(file)?;
            if created && let Some(group) = &mut self.wal_sync_group {
                group.record_wal_created();
            }
            return Ok(0);
        }
        let mut fsync_micros = 0;
        if self.durability == DurabilityPolicy::SyncOnEveryWrite {
            let has_telemetry = self.has_wal_sync_telemetry();
            let started = has_telemetry.then(std::time::Instant::now);
            let mut sync_data_micros = 0u64;
            let mut namespace_sync_micros = 0u64;
            let wal_bytes = self.wal_bytes.saturating_add(record_bytes);
            let synced_delta_bytes = wal_bytes.saturating_sub(self.synced_wal_bytes);
            let sync_result: Result<()> = (|| {
                // A relaxed interval publishes a fence; synchronous-only stores
                // normally have none. Avoid an fstat per commit when there is no
                // fence to validate against.
                if self.load_wal_recovery_fence()?.is_some() {
                    self.protect_wal_sync(file.file().metadata()?.len(), self.next_lsn + 1)?;
                }
                let data_started = has_telemetry.then(std::time::Instant::now);
                let data_result = file.file().sync_data();
                if let Some(t) = data_started {
                    sync_data_micros = elapsed_micros(t);
                }
                data_result?;
                if created || !self.wal_namespace_known_durable {
                    #[cfg(test)]
                    crate::store::read_dependencies::source_sync_failpoint(
                        crate::store::read_dependencies::SourceSyncFailure::Directory,
                    )?;
                    let ns_started = has_telemetry.then(std::time::Instant::now);
                    let ns_result = self.sync_wal_namespace();
                    if let Some(t) = ns_started {
                        namespace_sync_micros = elapsed_micros(t);
                    }
                    ns_result?;
                    self.wal_namespace_known_durable = true;
                }
                Ok(())
            })();
            if sync_result.is_ok() {
                self.synced_wal_bytes = wal_bytes;
            }
            if let Some(t) = started {
                fsync_micros = elapsed_micros(t);
                self.record_wal_sync_telemetry(
                    WalSyncKind::Append,
                    sync_result.is_ok(),
                    sync_data_micros,
                    namespace_sync_micros,
                    fsync_micros,
                    synced_delta_bytes,
                );
            }
            sync_result?;
        }
        self.require_captured_wal_append(file)?;
        Ok(fsync_micros)
    }

    pub(in crate::store) fn prepare_wal_generation(&self, generation: u64) -> Result<()> {
        self.prepare_wal_generation_with_start_lsn(generation, self.next_lsn)
    }

    fn prepare_wal_generation_with_start_lsn(&self, generation: u64, start_lsn: u64) -> Result<()> {
        struct TemporaryFileGuard<'a> {
            path: &'a std::path::Path,
            armed: bool,
        }
        impl Drop for TemporaryFileGuard<'_> {
            fn drop(&mut self) {
                if self.armed {
                    let _ = fs::remove_file(self.path);
                }
            }
        }

        // New WAL generations always use the binary format; an existing
        // text database therefore upgrades at its next checkpoint.
        let wal_path = self.root_path.join(wal_generation_file(generation));
        let tmp_path = wal_path.with_extension("hawdb.tmp");
        let header = encode_binary_wal_header(generation, start_lsn);
        let mut cleanup = TemporaryFileGuard {
            path: &tmp_path,
            armed: false,
        };
        {
            let mut file = File::create(&tmp_path)?;
            cleanup.armed = true;
            file.write_all(&header)?;
            file.sync_all()?;
        }
        durable_replace_file(&tmp_path, &wal_path)?;
        cleanup.armed = false;
        Ok(())
    }
}

#[cfg(test)]
thread_local! {
    static BEFORE_WAL_ROLLBACK: std::cell::RefCell<Option<Box<dyn FnOnce()>>> = const {
        std::cell::RefCell::new(None)
    };
}

/// A typed, non-poisoning refusal of a WAL record over a per-record limit.
/// Callers check it before any byte is appended or the commit is applied.
fn wal_record_limit(limit: WalRecordLimit, requested: usize, maximum: usize) -> HawDBError {
    HawDBError::WalRecordLimitExceeded(Box::new(WalRecordLimitError {
        limit,
        requested: u64::try_from(requested).unwrap_or(u64::MAX),
        maximum: u64::try_from(maximum).unwrap_or(u64::MAX),
    }))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::store::{set_wal_append_failpoint, GraphStore, WalAppendFailure};
    use hawdb_core::{schema::Catalog, Value};
    use std::collections::BTreeMap;

    #[test]
    fn disk_capacity_refusal_refreshes_cached_probe_before_retry() {
        let root = path();
        let mut catalog = Catalog::default();
        let mut store = GraphStore::open(&root, &mut catalog).unwrap();
        store
            .durable
            .as_mut()
            .unwrap()
            .set_wal_available_space_override(0);
        assert!(store
            .create_node(&mut catalog, "Record", BTreeMap::new())
            .is_err());
        let durable = store.durable.as_mut().unwrap();
        assert_eq!(durable.wal_free_space_probe_count(), 1);
        // Change only the observed environment, not the cached watermark.
        durable.wal_free_space_probe.available_bytes_override = Some(u64::MAX);
        store
            .create_node(&mut catalog, "Record", BTreeMap::new())
            .unwrap();
        assert_eq!(
            store.durable.as_ref().unwrap().wal_free_space_probe_count(),
            2
        );
        assert_eq!(store.scan_nodes(None).count(), 1);
        drop(store);
        std::fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn admitted_wal_pressure_does_not_observe_generation_inventory() {
        let signals = StoragePressureSignals {
            current_commit_epoch: 10,
            checkpoint_commit_epoch: 2,
            oldest_reader_commit_epoch: Some(1),
            ..Default::default()
        };
        assert!(wal_admission_refusal(signals, || {
            panic!("admitted WAL must not enumerate generation files")
        })
        .is_none());
    }

    #[test]
    fn lazy_wal_pressure_matches_complete_refusals_and_diagnostics() {
        for mask in 0..128 {
            for oldest in [None, Some(0), Some(10)] {
                for obsolete in [0, 1, 1 << 40, u64::MAX] {
                    let signals = StoragePressureSignals {
                        current_commit_epoch: 10,
                        checkpoint_commit_epoch: 2,
                        oldest_reader_commit_epoch: oldest,
                        obsolete_generation_bytes: obsolete,
                        wal_bytes: if mask & 1 != 0 {
                            100
                        } else if mask & 2 != 0 {
                            95
                        } else {
                            10
                        },
                        max_wal_bytes: Some(100),
                        delta_bytes: if mask & 4 != 0 { 95 } else { 10 },
                        max_delta_bytes: Some(100),
                        integrity_poisoned: mask & 8 != 0,
                        estimated_checkpoint_temporary_bytes: 128,
                        available_free_space_bytes: Some(if mask & 16 != 0 { 64 } else { 256 }),
                        generation_reclamation_retry_required: mask & 32 != 0,
                        cache_capacity_bytes: 100,
                        cache_resident_bytes: 100,
                        cache_pinned_bytes: if mask & 64 != 0 { 95 } else { 0 },
                        ..Default::default()
                    };
                    let expected = StorageDebtController.evaluate(signals);
                    let expected = (!expected.state.admits_mutation()).then_some(expected);
                    let observed = std::cell::Cell::new(false);
                    let actual = wal_admission_refusal(signals, || {
                        observed.set(true);
                        obsolete
                    });
                    assert_eq!(
                        actual, expected,
                        "mask={mask}, oldest={oldest:?}, obsolete={obsolete}"
                    );
                    if let Some(refusal) = actual {
                        assert!(observed.get());
                        assert_eq!(refusal.obsolete_generation_bytes, obsolete);
                    }
                }
            }
        }
    }

    fn path() -> std::path::PathBuf {
        std::env::temp_dir().join(format!(
            "hawdb-held-wal-rollback-{}",
            hawdb_core::generate_uuidv7().unwrap()
        ))
    }

    #[cfg(unix)]
    #[test]
    fn captured_wal_identity_cache_observes_namespace_replacement_and_rotation() {
        let root = path();
        let files = crate::file_descriptors::ProjectFileDescriptors::acquire(&root, 16).unwrap();
        let context = files.io_context();
        let wal = root.join("active.wal");
        let moved = root.join("old.wal");
        let alias = root.join("alias.wal");
        std::fs::write(&wal, b"original").unwrap();
        std::os::unix::fs::symlink(&wal, &alias).unwrap();
        let original = Arc::new(WalAppendFile::new(File::open(&wal).unwrap()));
        let pinned = Arc::clone(&original);
        assert!(original.matches_native_path_in(&alias, &context).unwrap());
        std::fs::rename(&wal, &moved).unwrap();
        std::fs::write(&wal, b"original").unwrap();
        assert!(!pinned.matches_native_path_in(&alias, &context).unwrap());
        assert!(pinned.matches_native_path_in(&moved, &context).unwrap());
        let rotated = WalAppendFile::new(File::open(&wal).unwrap());
        assert!(rotated.matches_native_path_in(&wal, &context).unwrap());
        assert!(!rotated.matches_native_path_in(&moved, &context).unwrap());
        std::fs::remove_file(&alias).unwrap();
        std::os::unix::fs::symlink(&moved, &alias).unwrap();
        assert!(pinned.matches_native_path_in(&alias, &context).unwrap());
        std::fs::remove_file(&moved).unwrap();
        assert_eq!(
            pinned
                .matches_native_path_in(&alias, &context)
                .unwrap_err()
                .kind(),
            std::io::ErrorKind::NotFound
        );
        std::fs::write(&moved, b"original").unwrap();
        assert!(!pinned.matches_native_path_in(&alias, &context).unwrap());
        drop((original, pinned, rotated));
        assert_eq!(files.metrics().open, 0);
        assert_eq!(files.metrics().reserved, 0);
        std::fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn captured_wal_append_prepays_post_write_descriptor_checks() {
        // Full-project reservations also consume the shared process allowance.
        #[cfg(any(unix, windows))]
        if crate::file_descriptors::run_descriptor_child(
            "store::durable::wal::tests::captured_wal_append_prepays_post_write_descriptor_checks",
        ) {
            return;
        }
        let root = path();
        let mut catalog = Catalog::default();
        let mut store = GraphStore::open(&root, &mut catalog).unwrap();
        store
            .create_node(&mut catalog, "Record", BTreeMap::new())
            .unwrap();
        let durable = store.durable.as_mut().unwrap();
        durable.wal_append_owner = Some(Arc::clone(&durable._directory_lease));
        let files = durable.project_file_descriptors().clone();
        let baseline = files.metrics();
        let competitor = files.clone();
        let (release_tx, release_rx) = std::sync::mpsc::channel();
        let worker = Arc::new(std::sync::Mutex::new(None));
        let captured_worker = Arc::clone(&worker);
        super::super::AFTER_CAPTURED_WAL_APPEND_OPEN.with(|hook| {
            *hook.borrow_mut() = Some(Box::new(move || {
                let metrics = competitor.metrics();
                let available =
                    metrics.limit - metrics.open - metrics.reserved + metrics.cached_handles;
                let (ready_tx, ready_rx) = std::sync::mpsc::channel();
                let held = std::thread::spawn(move || {
                    let _reservation = competitor.reserve(available).unwrap();
                    ready_tx.send(()).unwrap();
                    release_rx.recv().unwrap();
                });
                ready_rx.recv().unwrap();
                *captured_worker.lock().unwrap() = Some(held);
            }));
        });
        // A competing owner takes every unreserved descriptor after the append
        // handle has been acquired. Post-write checks must use prepaid capacity.
        let result = store.create_node(&mut catalog, "Record", BTreeMap::new());
        release_tx.send(()).unwrap();
        worker.lock().unwrap().take().unwrap().join().unwrap();
        result.unwrap();
        store.ensure_usable().unwrap();
        assert_eq!(files.metrics().reserved, baseline.reserved);
        assert_eq!(files.metrics().open, baseline.open);
        store
            .create_node(&mut catalog, "Record", BTreeMap::new())
            .unwrap();
        drop(store);
        let mut catalog = Catalog::default();
        let reopened = GraphStore::open(&root, &mut catalog).unwrap();
        assert_eq!(reopened.scan_nodes(None).count(), 3);
        drop(reopened);
        drop(files);
        std::fs::remove_dir_all(root).unwrap();
    }

    #[cfg(unix)]
    #[test]
    fn captured_wal_namespace_barrier_persists_the_original_directory_after_replacement() {
        use crate::power_loss::{
            image::{CrashPlan, ImageLimits},
            PowerLossModel,
        };
        let root = path();
        let files = crate::file_descriptors::ProjectFileDescriptors::acquire(
            &root,
            crate::config::WalReplayConfig::default().max_open_files,
        )
        .unwrap();
        let model = PowerLossModel::attach(&files, ImageLimits::default()).unwrap();
        let mut catalog = Catalog::default();
        let mut store = GraphStore::open(&root, &mut catalog).unwrap();
        store
            .create_node(&mut catalog, "Seed", BTreeMap::new())
            .unwrap();
        let durable = store.durable.as_mut().unwrap();
        durable.wal_append_owner = Some(Arc::clone(&durable._directory_lease));
        let owner = durable.wal_append_owner.as_ref().unwrap();
        let directory = owner.captured_directory();
        let mut pending = directory
            .create_child_new(&directory.operation_context(), "pending.1.hawdb")
            .unwrap();
        pending.write_all(b"original namespace barrier").unwrap();
        pending.sync_all().unwrap();
        drop(pending);
        let before = model.capture().unwrap();
        assert!(before
            .crash(&CrashPlan::default())
            .unwrap()
            .bytes(std::path::Path::new("pending.1.hawdb"))
            .is_none());
        let moved = root.with_extension("original");
        std::fs::rename(&root, &moved).unwrap();
        std::fs::create_dir(&root).unwrap();
        durable.sync_wal_namespace().unwrap();
        std::fs::remove_dir(&root).unwrap();
        std::fs::rename(moved, &root).unwrap();
        let after = model.capture().unwrap();
        assert_eq!(
            after
                .crash(&CrashPlan::default())
                .unwrap()
                .bytes(std::path::Path::new("pending.1.hawdb"))
                .unwrap(),
            b"original namespace barrier"
        );
        drop(store);
        drop(model);
        drop(files);
        std::fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn held_wal_rollback_repairs_original_and_preserves_replacement() {
        for seeded in [false, true] {
            let root = path();
            let mut catalog = Catalog::default();
            let mut store = GraphStore::open(&root, &mut catalog).unwrap();
            if seeded {
                store
                    .create_node(&mut catalog, "Record", BTreeMap::new())
                    .unwrap();
            }
            let durable = store.durable.as_ref().unwrap();
            let wal_path = durable.wal_path.clone();
            let original = wal_path.with_extension("original");
            let before = if seeded {
                std::fs::read(&wal_path).unwrap()
            } else {
                encode_binary_wal_header(durable.wal_generation, durable.wal_replay_start_lsn)
            };
            let foreign = b"foreign WAL evidence must never be truncated or unlinked";
            let replace_path = wal_path.clone();
            let saved = original.clone();
            BEFORE_WAL_ROLLBACK.with(|hook| {
                *hook.borrow_mut() = Some(Box::new(move || {
                    std::fs::rename(&replace_path, saved).unwrap();
                    std::fs::write(replace_path, foreign).unwrap();
                }))
            });
            set_wal_append_failpoint(WalAppendFailure::PartialWrite);
            let result = store.create_node(&mut catalog, "Record", BTreeMap::new());
            assert!(matches!(result, Err(HawDBError::DiskCapacity(error))
                if error.kind == hawdb_core::error::DiskCapacityErrorKind::StorageFull
                    && error.recovery == hawdb_core::error::DiskCapacityRecovery::ReopenRequired
                    && error.message.contains("WAL name changed during append rollback")));
            assert!(store.ensure_usable().is_err());
            assert_eq!(std::fs::read(&original).unwrap(), before);
            assert_eq!(std::fs::read(&wal_path).unwrap(), foreign);
            drop(store);
            std::fs::remove_file(&wal_path).unwrap();
            std::fs::rename(original, &wal_path).unwrap();
            let mut catalog = Catalog::default();
            let recovered = GraphStore::open(&root, &mut catalog).unwrap();
            assert_eq!(recovered.scan_nodes(None).count(), usize::from(seeded));
            drop(recovered);
            std::fs::remove_dir_all(root).unwrap();
        }
    }

    #[test]
    fn held_wal_rollback_keeps_empty_header_for_reopen_and_same_handle_retry() {
        for reopen in [false, true] {
            let root = path();
            let mut catalog = Catalog::default();
            let mut store = GraphStore::open(&root, &mut catalog).unwrap();
            set_wal_append_failpoint(WalAppendFailure::PartialWrite);
            assert!(matches!(
                store.create_node(&mut catalog, "Record", BTreeMap::new()),
                Err(HawDBError::DiskCapacity(error))
                    if error.kind == hawdb_core::error::DiskCapacityErrorKind::StorageFull
                    && error.recovery == hawdb_core::error::DiskCapacityRecovery::RetryAfterSpaceAvailable
            ));
            store.ensure_usable().unwrap();
            let durable = store.durable.as_ref().unwrap();
            assert_eq!(
                std::fs::read(&durable.wal_path).unwrap(),
                encode_binary_wal_header(durable.wal_generation, durable.wal_replay_start_lsn)
            );
            assert!(durable.wal_append_file.is_some());
            assert!(!durable.wal_namespace_known_durable);
            assert_eq!(durable.wal_append_open_count, 1);
            if reopen {
                drop(store);
                catalog = Catalog::default();
                store = GraphStore::open(&root, &mut catalog).unwrap();
                assert_eq!(store.scan_nodes(None).count(), 0);
            }
            store
                .create_node(
                    &mut catalog,
                    "Record",
                    BTreeMap::from([("id".into(), Value::Int(1))]),
                )
                .unwrap();
            assert_eq!(store.durable.as_ref().unwrap().wal_append_open_count, 1);
            assert!(store.durable.as_ref().unwrap().wal_namespace_known_durable);
            drop(store);
            let mut catalog = Catalog::default();
            let recovered = GraphStore::open(&root, &mut catalog).unwrap();
            assert_eq!(recovered.scan_nodes(None).count(), 1);
            drop(recovered);
            std::fs::remove_dir_all(root).unwrap();
        }
    }

    #[test]
    fn initial_manifest_enospc_cleans_temporary_and_allows_retry() {
        use crate::artifact_files::has_storage_artifacts;
        use crate::file_io::write_probe::NativeWriteProbe;
        use hawdb_core::error::DiskCapacityErrorKind;

        let root = path();
        std::fs::create_dir_all(&root).unwrap();
        let error = {
            let _probe = NativeWriteProbe::arm("manifest.hawdb.tmp", Some(1));
            let mut catalog = Catalog::default();
            GraphStore::open(&root, &mut catalog).unwrap_err()
        };
        assert!(
            matches!(error, HawDBError::DiskCapacity(ref error) if error.kind == DiskCapacityErrorKind::StorageFull),
            "expected StorageFull DiskCapacity error, got {error:?}"
        );
        assert!(
            !root.join("manifest.hawdb.tmp").exists(),
            "failed initial manifest write must not leak manifest.hawdb.tmp"
        );
        assert!(
            !has_storage_artifacts(&root).unwrap(),
            "failed initial open must leave directory clean for retry"
        );

        let mut catalog = Catalog::default();
        let mut store = GraphStore::open(&root, &mut catalog).unwrap();
        store
            .create_node(
                &mut catalog,
                "Record",
                BTreeMap::from([("id".into(), Value::Int(1))]),
            )
            .unwrap();
        store.checkpoint(&catalog).unwrap();
        drop(store);

        let mut catalog = Catalog::default();
        let reopened = GraphStore::open(&root, &mut catalog).unwrap();
        assert_eq!(reopened.scan_nodes(None).count(), 1);
        drop(reopened);
        std::fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn initial_wal_header_enospc_cleans_temporary_and_keeps_handle_writable() {
        use crate::file_io::write_probe::NativeWriteProbe;
        use hawdb_core::error::{DiskCapacityErrorKind, DiskCapacityRecovery};

        let root = path();
        let mut catalog = Catalog::default();
        let mut store = GraphStore::open(&root, &mut catalog).unwrap();
        let wal_path = store.durable.as_ref().unwrap().wal_path.clone();
        let tmp_path = wal_path.with_extension("hawdb.tmp");

        let error = {
            let _probe = NativeWriteProbe::arm("wal.0.hawdb.tmp", Some(1));
            store
                .create_node(
                    &mut catalog,
                    "Record",
                    BTreeMap::from([("id".into(), Value::Int(1))]),
                )
                .unwrap_err()
        };
        assert!(
            matches!(
                error,
                HawDBError::DiskCapacity(ref error)
                    if error.kind == DiskCapacityErrorKind::StorageFull
                        && error.recovery == DiskCapacityRecovery::RetryAfterSpaceAvailable
            ),
            "expected retryable StorageFull during WAL header prepare, got {error:?}"
        );
        assert!(!store.storage_handle_poisoned());
        store.ensure_usable().unwrap();
        assert!(!wal_path.exists());
        assert!(!tmp_path.exists());
        assert_eq!(store.durable.as_ref().unwrap().wal_bytes, 0);

        store
            .create_node(
                &mut catalog,
                "Record",
                BTreeMap::from([("id".into(), Value::Int(1))]),
            )
            .unwrap();
        drop(store);

        let mut catalog = Catalog::default();
        let reopened = GraphStore::open(&root, &mut catalog).unwrap();
        assert_eq!(reopened.scan_nodes(None).count(), 1);
        drop(reopened);
        std::fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn initial_wal_power_loss_never_leaves_missing_or_torn_header() {
        use crate::file_descriptors::ProjectFileDescriptors;
        use crate::power_loss::image::{CrashPlan, ImageLimits, PersistOperation};
        use crate::power_loss::{IoEvent, ObservationBoundary, ObservationPoint, PowerLossModel};

        for durability in [
            DurabilityPolicy::SyncOnEveryWrite,
            DurabilityPolicy::SyncOnCheckpoint,
        ] {
            for boundary in [ObservationBoundary::Before, ObservationBoundary::After] {
                let anchor = path();
                let root = anchor.join("db");
                let files =
                    ProjectFileDescriptors::acquire_with_capacity_limit(&anchor, 64, true).unwrap();
                let model = PowerLossModel::attach(&files, ImageLimits::default()).unwrap();
                model
                    .observe(ObservationPoint {
                        event: IoEvent::Rename,
                        relative_path: std::path::PathBuf::from("db/wal.0.hawdb"),
                        boundary,
                        skip_matches: 0,
                        include_descendants: false,
                        keep_last: false,
                    })
                    .unwrap();

                let mut catalog = Catalog::default();
                let mut store =
                    GraphStore::open_with_durability(&root, &mut catalog, durability).unwrap();
                store
                    .create_node(
                        &mut catalog,
                        "Record",
                        BTreeMap::from([("id".into(), Value::Int(1))]),
                    )
                    .unwrap();
                let observed = model.take_observation().unwrap().expect("wal rename cut");
                let final_capture = model.capture().unwrap();
                drop(store);
                drop(model);
                drop(files);

                let cuts = [
                    (format!("wal_rename_{boundary:?}"), observed),
                    ("after_first_write".to_string(), final_capture),
                ];
                for (label, snapshot) in cuts {
                    let persist_all = snapshot.persist_all_plan();
                    let mut plans = vec![CrashPlan::default(), persist_all.clone()];
                    if persist_all.persistence.len() > 1 {
                        plans.push(CrashPlan {
                            persistence: persist_all.persistence.iter().rev().cloned().collect(),
                        });
                    }
                    for op in &persist_all.persistence {
                        plans.push(CrashPlan {
                            persistence: vec![op.clone()],
                        });
                    }
                    if let Ok(writes) =
                        snapshot.uncovered_writes(std::path::Path::new("db/wal.0.hawdb"))
                    {
                        for write in writes {
                            if write.length > 1 {
                                plans.push(CrashPlan {
                                    persistence: vec![PersistOperation::TornWrite {
                                        operation: write.operation,
                                        bytes: 0..(write.length / 2),
                                    }],
                                });
                            }
                        }
                    }
                    for (index, plan) in plans.into_iter().enumerate() {
                        let image = snapshot.crash(&plan).unwrap();
                        let dir = path();
                        image.materialize(&dir).unwrap();
                        let recovered_root = dir.join("db");
                        if !recovered_root.exists() {
                            std::fs::remove_dir_all(&dir).unwrap();
                            continue;
                        }
                        let mut catalog = Catalog::default();
                        let reopened = GraphStore::open_with_durability(
                            &recovered_root,
                            &mut catalog,
                            durability,
                        )
                        .unwrap_or_else(|error| {
                            panic!(
                                "initial WAL recovery failed for durability={durability:?}, cut={label}, plan={index}: {error}"
                            )
                        });
                        let count = reopened.scan_nodes(None).count();
                        assert!(
                            count <= 1,
                            "unexpected node count {count} for durability={durability:?}, cut={label}"
                        );
                        if durability == DurabilityPolicy::SyncOnEveryWrite
                            && label == "after_first_write"
                            && index == 0
                        {
                            assert_eq!(
                                count, 1,
                                "acknowledged sync commit must survive power loss"
                            );
                        }
                        drop(reopened);
                        std::fs::remove_dir_all(&dir).unwrap();
                    }
                }
                std::fs::remove_dir_all(&anchor).unwrap();
            }
        }
    }

    #[test]
    fn disabled_destination_capacity_check_skips_probe_and_ancestor_lookup() {
        let dir = std::env::temp_dir().join(format!(
            "hawdb-wal-disabled-dest-probe-{}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        let mut catalog = Catalog::default();
        let mut store = GraphStore::open_with_durability(
            &dir,
            &mut catalog,
            DurabilityPolicy::SyncOnCheckpoint,
        )
        .unwrap();
        assert_eq!(store.disk_capacity_policy(), None);

        let probed = std::cell::Cell::new(0usize);
        let missing = dir.join("does").join("not").join("exist");
        let durable = store.durable.as_ref().unwrap();
        assert_eq!(
            durable.evaluate_destination_capacity(
                || {
                    probed.set(probed.get() + 1);
                    Some((5_000, 10_000))
                },
                128,
            ),
            None
        );
        assert_eq!(
            probed.get(),
            0,
            "disabled capacity policy must skip destination probe closure"
        );
        assert_eq!(
            durable.disk_capacity_snapshot_for_destination(&missing, 128),
            None
        );

        let policy = hawdb_storage::pressure::DiskCapacityPolicy::new(1, 2, 3, None).unwrap();
        store.set_disk_capacity_policy(Some(policy));
        let snapshot = store
            .durable
            .as_ref()
            .unwrap()
            .evaluate_destination_capacity(
                || {
                    probed.set(probed.get() + 1);
                    Some((5_000, 10_000))
                },
                0,
            )
            .unwrap();
        assert_eq!(probed.get(), 1);
        assert_eq!(
            snapshot.state,
            hawdb_storage::pressure::DiskCapacityState::Healthy
        );

        drop(store);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn wal_sync_telemetry_records_append_sync_group_and_source_prefix() {
        use hawdb_storage::telemetry::{
            StorageTelemetrySink, WalAppendTelemetry, WalSyncTelemetry,
        };
        use std::sync::{Arc, Mutex};

        #[derive(Debug, Default)]
        struct RecordingSink {
            appends: Mutex<Vec<WalAppendTelemetry>>,
            syncs: Mutex<Vec<WalSyncTelemetry>>,
        }

        impl StorageTelemetrySink for RecordingSink {
            fn record_wal_append(&self, event: WalAppendTelemetry) {
                self.appends.lock().unwrap().push(event);
            }

            fn record_wal_sync(&self, event: WalSyncTelemetry) {
                self.syncs.lock().unwrap().push(event);
            }
        }

        let dir =
            std::env::temp_dir().join(format!("hawdb-wal-sync-telemetry-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let sink = Arc::new(RecordingSink::default());
        let mut catalog = crate::schema::Catalog::default();
        let mut store = crate::store::GraphStore::open_with_durability(
            &dir,
            &mut catalog,
            DurabilityPolicy::SyncOnEveryWrite,
        )
        .unwrap();
        store.durable.as_mut().unwrap().telemetry = Some(sink.clone());

        // 1. Direct synchronous WAL append emits WalSyncKind::Append.
        store
            .durable
            .as_mut()
            .unwrap()
            .append_single(
                &WalOp::CreateNode {
                    id: crate::ids::NodeId(1),
                    label: "Item".into(),
                    properties: Default::default(),
                },
                StoragePressureSignals::default(),
            )
            .unwrap();
        {
            let syncs = sink.syncs.lock().unwrap();
            assert_eq!(syncs.len(), 1);
            assert_eq!(syncs[0].kind, WalSyncKind::Append);
            assert!(syncs[0].success);
            assert_eq!(
                syncs[0].wal_bytes,
                store.durable.as_ref().unwrap().wal_bytes - WAL_BINARY_FILE_HEADER_BYTES as u64
            );
            assert!(syncs[0].wal_bytes > 0);
            assert!(
                syncs[0].total_micros
                    >= syncs[0]
                        .sync_data_micros
                        .saturating_add(syncs[0].namespace_sync_micros)
            );
        }

        // 2. Sync group flush emits WalSyncKind::SyncGroup.
        {
            let durable = store.durable.as_mut().unwrap();
            assert!(durable.begin_wal_sync_group().unwrap());
            durable
                .append_single(
                    &WalOp::CreateNode {
                        id: crate::ids::NodeId(2),
                        label: "Item".into(),
                        properties: Default::default(),
                    },
                    StoragePressureSignals::default(),
                )
                .unwrap();
            let flush = durable.finish_wal_sync_group().unwrap();
            assert_eq!(flush.entry_count, 1);
        }
        {
            let syncs = sink.syncs.lock().unwrap();
            assert_eq!(syncs.len(), 2);
            assert_eq!(syncs[1].kind, WalSyncKind::SyncGroup);
            assert!(syncs[1].success);
            assert!(
                syncs[1].total_micros
                    >= syncs[1]
                        .sync_data_micros
                        .saturating_add(syncs[1].namespace_sync_micros)
            );
        }

        // 3. Relaxed source prefix sync emits WalSyncKind::SourcePrefix.
        drop(store);
        let mut store = crate::store::GraphStore::open_with_durability(
            &dir,
            &mut catalog,
            DurabilityPolicy::SyncOnCheckpoint,
        )
        .unwrap();
        store.durable.as_mut().unwrap().telemetry = Some(sink.clone());
        store
            .durable
            .as_mut()
            .unwrap()
            .append_single(
                &WalOp::CreateNode {
                    id: crate::ids::NodeId(3),
                    label: "Item".into(),
                    properties: Default::default(),
                },
                StoragePressureSignals::default(),
            )
            .unwrap();
        store
            .durable
            .as_mut()
            .unwrap()
            .synchronize_source_prefix()
            .unwrap();
        {
            let syncs = sink.syncs.lock().unwrap();
            assert_eq!(syncs.len(), 3);
            assert_eq!(syncs[2].kind, WalSyncKind::SourcePrefix);
            assert!(syncs[2].success);
            assert!(
                syncs[2].total_micros
                    >= syncs[2]
                        .sync_data_micros
                        .saturating_add(syncs[2].namespace_sync_micros)
            );
        }

        drop(store);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn wal_sync_metrics_toggle_and_root_sink_avoid_double_counting() {
        use hawdb_telemetry::{QueryTelemetry, TelemetrySink};
        use std::sync::Arc;

        #[derive(Debug, Default)]
        struct NoopRootSink;

        impl TelemetrySink for NoopRootSink {
            fn record_query(&self, _event: QueryTelemetry<'_>) {}
        }

        let dir = std::env::temp_dir().join(format!(
            "hawdb-wal-sync-metrics-toggle-{}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        let mut catalog = crate::schema::Catalog::default();
        let mut store = crate::store::GraphStore::open_with_durability(
            &dir,
            &mut catalog,
            DurabilityPolicy::SyncOnEveryWrite,
        )
        .unwrap();

        // 1. Default disabled state records nothing.
        assert!(!store.wal_sync_metrics().enabled);
        assert_eq!(store.wal_sync_metrics().total_count(), 0);
        store
            .durable
            .as_mut()
            .unwrap()
            .append_single(
                &WalOp::CreateNode {
                    id: crate::ids::NodeId(1),
                    label: "Item".into(),
                    properties: Default::default(),
                },
                StoragePressureSignals::default(),
            )
            .unwrap();
        assert_eq!(store.wal_sync_metrics().total_count(), 0);
        assert!(!store.storage_residency_report().wal_sync.enabled);

        // 2. Enabling without any custom sink records Append + SyncGroup directly.
        store.set_wal_sync_telemetry_enabled(true);
        assert!(store.wal_sync_metrics().enabled);
        store
            .durable
            .as_mut()
            .unwrap()
            .append_single(
                &WalOp::CreateNode {
                    id: crate::ids::NodeId(2),
                    label: "Item".into(),
                    properties: Default::default(),
                },
                StoragePressureSignals::default(),
            )
            .unwrap();
        assert_eq!(store.wal_sync_metrics().phase(WalSyncKind::Append).count, 1);
        {
            let durable = store.durable.as_mut().unwrap();
            assert!(durable.begin_wal_sync_group().unwrap());
            durable
                .append_single(
                    &WalOp::CreateNode {
                        id: crate::ids::NodeId(3),
                        label: "Item".into(),
                        properties: Default::default(),
                    },
                    StoragePressureSignals::default(),
                )
                .unwrap();
            durable.finish_wal_sync_group().unwrap();
        }
        let report_snap = store.storage_residency_report().wal_sync;
        assert!(report_snap.enabled);
        assert_eq!(report_snap.phase(WalSyncKind::Append).count, 1);
        assert_eq!(report_snap.phase(WalSyncKind::SyncGroup).count, 1);
        assert!(report_snap.phase(WalSyncKind::Append).wal_bytes_total > 0);
        assert!(report_snap.phase(WalSyncKind::SyncGroup).wal_bytes_total > 0);
        // Delta bytes synced across Append + SyncGroup must not grow quadratically
        // beyond the actual WAL file size.
        let total_synced = report_snap.phase(WalSyncKind::Append).wal_bytes_total
            + report_snap.phase(WalSyncKind::SyncGroup).wal_bytes_total;
        assert!(total_synced <= store.durable.as_ref().unwrap().wal_bytes);
        // Detached read snapshots share the live enabled state with the primary store.
        let read_snap = store.snapshot_for_read();
        assert!(read_snap.wal_sync_metrics().enabled);
        assert_eq!(
            read_snap
                .wal_sync_metrics()
                .phase(WalSyncKind::Append)
                .count,
            1
        );

        // 3. Disabling stops recording while retaining captured totals.
        store.set_wal_sync_telemetry_enabled(false);
        assert!(!store.wal_sync_metrics().enabled);
        store
            .durable
            .as_mut()
            .unwrap()
            .append_single(
                &WalOp::CreateNode {
                    id: crate::ids::NodeId(4),
                    label: "Item".into(),
                    properties: Default::default(),
                },
                StoragePressureSignals::default(),
            )
            .unwrap();
        assert_eq!(store.wal_sync_metrics().phase(WalSyncKind::Append).count, 1);

        // 4. Attaching a root TelemetrySink routes events via RootStorageTelemetry
        // exactly once (even when set_wal_sync_telemetry_enabled(true) is also set).
        store.set_wal_sync_telemetry_enabled(true);
        store.set_telemetry_sink(Some(Arc::new(NoopRootSink)));
        assert!(store.wal_sync_metrics().enabled);
        store
            .durable
            .as_mut()
            .unwrap()
            .append_single(
                &WalOp::CreateNode {
                    id: crate::ids::NodeId(5),
                    label: "Item".into(),
                    properties: Default::default(),
                },
                StoragePressureSignals::default(),
            )
            .unwrap();
        assert_eq!(store.wal_sync_metrics().phase(WalSyncKind::Append).count, 2);

        // 5. SourcePrefix is bucketed separately under SyncOnCheckpoint.
        drop(store);
        let mut store = crate::store::GraphStore::open_with_durability(
            &dir,
            &mut catalog,
            DurabilityPolicy::SyncOnCheckpoint,
        )
        .unwrap();
        store.set_wal_sync_telemetry_enabled(true);
        store
            .durable
            .as_mut()
            .unwrap()
            .append_single(
                &WalOp::CreateNode {
                    id: crate::ids::NodeId(6),
                    label: "Item".into(),
                    properties: Default::default(),
                },
                StoragePressureSignals::default(),
            )
            .unwrap();
        store
            .durable
            .as_mut()
            .unwrap()
            .synchronize_source_prefix()
            .unwrap();
        assert_eq!(
            store
                .wal_sync_metrics()
                .phase(WalSyncKind::SourcePrefix)
                .count,
            1
        );

        drop(store);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn wal_sync_metrics_survive_checkpoint_candidate_handoff() {
        use hawdb_telemetry::{QueryTelemetry, TelemetrySink};
        use std::sync::Arc;

        #[derive(Debug, Default)]
        struct NoopRootSink;

        impl TelemetrySink for NoopRootSink {
            fn record_query(&self, _event: QueryTelemetry<'_>) {}
        }

        let dir = std::env::temp_dir().join(format!(
            "hawdb-wal-sync-metrics-handoff-{}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        let mut catalog = crate::schema::Catalog::default();
        let mut store = crate::store::GraphStore::open_with_durability(
            &dir,
            &mut catalog,
            DurabilityPolicy::SyncOnEveryWrite,
        )
        .unwrap();

        // 1. Toggle-only mode: first write on a fresh WAL excludes the already-synced
        // 28-byte WAL header from synced_delta_bytes and survives candidate handoff.
        store.set_wal_sync_telemetry_enabled(true);
        store
            .create_node(&mut catalog, "Item", Default::default())
            .unwrap();
        let first_snap = store.wal_sync_metrics();
        assert!(first_snap.enabled);
        assert_eq!(first_snap.phase(WalSyncKind::Append).count, 1);
        assert_eq!(
            first_snap.phase(WalSyncKind::Append).wal_bytes_total,
            store.durable.as_ref().unwrap().wal_bytes - WAL_BINARY_FILE_HEADER_BYTES as u64
        );

        let mut candidate = store
            .prepare_checkpoint_candidate(&catalog)
            .unwrap()
            .expect("checkpoint candidate after first write");
        catalog = store
            .publish_checkpoint_candidate(&mut candidate, None, &Default::default())
            .unwrap();

        assert!(store.wal_sync_metrics().enabled);
        assert_eq!(store.wal_sync_metrics().phase(WalSyncKind::Append).count, 1);
        store
            .create_node(&mut catalog, "Item", Default::default())
            .unwrap();
        let after_toggle_handoff = store.wal_sync_metrics();
        assert!(after_toggle_handoff.enabled);
        assert_eq!(after_toggle_handoff.phase(WalSyncKind::Append).count, 2);
        assert!(
            after_toggle_handoff
                .phase(WalSyncKind::Append)
                .wal_bytes_total
                > first_snap.phase(WalSyncKind::Append).wal_bytes_total
        );

        // 2. Root TelemetrySink mode (toggle disabled): candidate handoff must keep
        // `store.wal_sync_metrics` bound to the same Arc as `durable.telemetry`.
        store.set_wal_sync_telemetry_enabled(false);
        store.set_telemetry_sink(Some(Arc::new(NoopRootSink)));
        assert!(store.wal_sync_metrics().enabled);

        let mut candidate2 = store
            .prepare_checkpoint_candidate(&catalog)
            .unwrap()
            .expect("checkpoint candidate after second write");
        catalog = store
            .publish_checkpoint_candidate(&mut candidate2, None, &Default::default())
            .unwrap();

        assert!(store.wal_sync_metrics().enabled);
        assert_eq!(store.wal_sync_metrics().phase(WalSyncKind::Append).count, 2);
        store
            .create_node(&mut catalog, "Item", Default::default())
            .unwrap();
        let after_sink_handoff = store.wal_sync_metrics();
        assert!(after_sink_handoff.enabled);
        assert_eq!(after_sink_handoff.phase(WalSyncKind::Append).count, 3);

        drop(store);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn wal_scratch_retains_within_cap_and_drops_oversized_buffers() {
        let mut slot = Vec::new();
        let mut normal = Vec::with_capacity(1024);
        normal.extend_from_slice(&[1, 2, 3, 4]);
        let normal_ptr = normal.as_ptr();
        restore_wal_scratch(&mut slot, normal);
        assert!(slot.is_empty());
        assert_eq!(slot.capacity(), 1024);
        assert_eq!(slot.as_ptr(), normal_ptr);

        let mut oversized = Vec::with_capacity(MAX_RETAINED_WAL_SCRATCH_BYTES + 1024);
        oversized.push(7);
        restore_wal_scratch(&mut slot, oversized);
        assert!(slot.is_empty());
        assert_eq!(slot.capacity(), 1024);
        assert_eq!(slot.as_ptr(), normal_ptr);

        let mut empty_slot = Vec::new();
        let mut oversized2 = Vec::with_capacity(MAX_RETAINED_WAL_SCRATCH_BYTES + 1024);
        oversized2.push(9);
        restore_wal_scratch(&mut empty_slot, oversized2);
        assert!(empty_slot.is_empty());
        assert_eq!(empty_slot.capacity(), 0);
    }
}
