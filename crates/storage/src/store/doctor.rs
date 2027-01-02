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

use super::format_admission::{validate_checkpoint_formats, validate_sealed_formats};

use super::{
    file_checksum, DurableManifest, WalCursorEvent, WalOpenOutcome, WalRecordCursor, MANIFEST_FILE,
};
use crate::error::{HawDBError, Result};
use crate::file_io::{self as fs, File, OpenOptions};
use hawdb_integrity::IntegrityHasher;
pub use hawdb_storage::{
    doctor::{
        WalDoctorOptions, WalRepairAcknowledgement, WalTailRepairPlan, WalTailRepairReason,
        WalTailRepairReport, WAL_DOCTOR_REPAIR_PROTOCOL,
    },
    ownership::DatabaseDirectoryLease,
};
use serde::{Deserialize, Serialize};
use std::io::{self, Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};

const DOCTOR_DIRECTORY: &str = "doctor";
const DOCTOR_QUARANTINE_DIRECTORY: &str = "quarantine";
const MAX_DOCTOR_AUDIT_BYTES: u64 = 1024 * 1024;

/// A repair is bound to the authoritative selector, rather than the disposable
/// branch runtime manifest. The existing plan's manifest identity fields bind
/// the legacy manifest or, for a branch, the exact branch head bytes.
struct WalRepairBoundary {
    selector_path: PathBuf,
    wal_generation: u64,
    wal_replay_start_lsn: u64,
    published_prefix_len: u64,
    commit_epoch: u64,
}

/// Missing selectors still belong to their project's branch namespace. Never
/// classify them as legacy stores or give them an independent FD domain.
fn is_branch_directory(path: &Path) -> Result<bool> {
    if fs::try_exists(path.join("branch.head"))? {
        return Ok(true);
    }
    let Some(parent) = path
        .parent()
        .filter(|parent| parent.file_name().is_some_and(|name| name == "branches"))
    else {
        return Ok(false);
    };
    Ok(fs::try_exists(parent.join("catalog.hawdb"))?)
}

impl WalRepairBoundary {
    fn load(path: &Path, options: WalDoctorOptions) -> Result<Self> {
        let mut format_limits = crate::config::WalReplayConfig {
            max_bytes: options.max_wal_bytes,
            max_record_bytes: options.max_record_bytes,
            max_batch_operations: options.max_batch_operations,
            max_entries: None,
            ..Default::default()
        };
        let head_path = path.join("branch.head");
        if !is_branch_directory(path)? {
            let manifest_path = path.join(MANIFEST_FILE);
            let manifest = DurableManifest::load(&manifest_path)?;
            manifest.validate()?;
            validate_checkpoint_boundary(path, manifest)?;
            validate_checkpoint_formats(manifest, format_limits, |name| Ok(path.join(name)))?;
            return Ok(Self {
                selector_path: manifest_path,
                wal_generation: manifest.wal_generation,
                wal_replay_start_lsn: manifest.wal_replay_start_lsn,
                published_prefix_len: 0,
                commit_epoch: manifest.checkpoint_commit_epoch,
            });
        }
        let head =
            crate::branch_head::read_branch_head(&head_path).map_err(|error| match error {
                crate::branch_head::BranchHeadError::Io { source, .. }
                    if source.kind() == io::ErrorKind::NotFound =>
                {
                    HawDBError::StorageIntegrity(
                        "WAL repair branch head is missing; retain its recovery evidence".into(),
                    )
                }
                error => HawDBError::from_storage_error(error),
            })?;
        let branch_id =
            crate::branch_catalog::BranchId::new(hawdb_core::Uuid::from_bytes(head.branch_id))
                .map_err(HawDBError::from_storage_error)?;
        if path.file_name().and_then(|name| name.to_str())
            != Some(branch_id.as_uuid().to_string().as_str())
        {
            return Err(HawDBError::StorageIntegrity(
                "WAL repair branch directory differs from its UUID".into(),
            ));
        }
        let metadata_directory = path.parent().ok_or_else(|| {
            HawDBError::StorageIntegrity("WAL repair branch has no project directory".into())
        })?;
        let catalog_path = metadata_directory.join("catalog.hawdb");
        let catalog = crate::branch_catalog::read_catalog(&catalog_path)
            .map_err(HawDBError::from_storage_error)?;
        let revision = catalog
            .branches
            .iter()
            .find(|record| record.id == branch_id)
            .ok_or_else(|| {
                HawDBError::StorageIntegrity("WAL repair branch is absent from its catalog".into())
            })?
            .metadata_revision;
        let record = super::immutable_root::ready_branch_record(&catalog_path, branch_id, revision)
            .map_err(HawDBError::from_storage_error)?;
        let objects =
            crate::immutable_object::ImmutableObjectStore::open(metadata_directory.join("objects"))
                .map_err(HawDBError::from_storage_error)?;
        let root = crate::sealed_root::SealedRoot::decode(
            &objects
                .read(head.sealed_root)
                .map_err(HawDBError::from_storage_error)?,
        )
        .map_err(HawDBError::from_storage_error)?;
        super::immutable_root::validate_admission_binding(
            &record,
            &head,
            &root,
            root.object_reference()
                .map_err(HawDBError::from_storage_error)?,
        )
        .map_err(HawDBError::from_storage_error)?;
        let manifest_bytes = objects
            .read(root.durable_manifest)
            .map_err(HawDBError::from_storage_error)?;
        let manifest_text = std::str::from_utf8(&manifest_bytes).map_err(|_| {
            HawDBError::StorageIntegrity("WAL repair sealed manifest is not UTF-8".into())
        })?;
        let manifest = DurableManifest::decode(manifest_text)?;
        manifest.validate()?;
        if manifest.checkpoint_commit_epoch != root.checkpoint_epoch
            || manifest.wal_replay_start_lsn != root.wal_replay_start_lsn
        {
            return Err(HawDBError::StorageIntegrity(
                "WAL repair root differs from its checkpoint boundary".into(),
            ));
        }
        // Retain the entire immutable recovery closure. No repair may discard
        // or substitute a sealed generation or proceed from damaged evidence.
        for reference in root
            .checkpoint_references
            .iter()
            .copied()
            .chain(root.sealed_wals.iter().map(|interval| interval.object))
        {
            objects
                .verify_stored(reference)
                .map_err(HawDBError::from_storage_error)?;
        }
        validate_sealed_formats(&objects, &root, manifest, &mut format_limits)?;
        let wal_path = path.join(crate::artifact_files::wal_generation_file(
            head.active_wal.generation,
        ));
        crate::branch_head::validate_active_wal_prefix_from_file(
            &wal_path,
            head.active_wal,
            options.max_wal_bytes.unwrap_or(u64::MAX),
        )
        .map_err(HawDBError::from_storage_error)?;
        Ok(Self {
            selector_path: head_path,
            wal_generation: head.active_wal.generation,
            wal_replay_start_lsn: head.active_wal.replay_start_lsn,
            published_prefix_len: head.active_wal.byte_length,
            commit_epoch: root.commit_epoch,
        })
    }

    fn wal_path(&self, directory: &Path) -> PathBuf {
        directory.join(crate::artifact_files::wal_generation_file(
            self.wal_generation,
        ))
    }
}

pub(super) fn repair_directory(path: &Path) -> Result<PathBuf> {
    // A project-level doctor operation repairs its default main. A caller may
    // also provide an exact UUID directory; both paths acquire the UUID lease.
    if is_branch_directory(path)? {
        return Ok(path.to_path_buf());
    }
    match crate::branch_project::inspect_project_manifest(path)? {
        crate::branch_project::ProjectManifest::Branch(selector) => Ok(path
            .join("branches")
            .join(selector.main_branch_id().as_uuid().to_string())),
        _ => Ok(path.to_path_buf()),
    }
}

pub(super) fn repair_file_descriptors(
    path: &Path,
) -> Result<crate::file_descriptors::ProjectFileDescriptors> {
    // A missing head is corrupt publication evidence, not a reason to create
    // an independent descriptor domain below the containing project's limit.
    let project = if is_branch_directory(path)? {
        path.parent().and_then(Path::parent).ok_or_else(|| {
            HawDBError::StorageIntegrity("WAL repair branch has no project root".into())
        })?
    } else {
        path
    };
    let project = fs::canonicalize(project)?;
    match crate::file_descriptors::ProjectFileDescriptors::containing(&project)? {
        Some(files) => Ok(files),
        None => crate::file_descriptors::ProjectFileDescriptors::acquire_existing(
            &project,
            crate::file_descriptors::DEFAULT_MAX_OPEN_FILES,
        ),
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[doc(hidden)]
pub struct WalRepairAuditRecord {
    protocol: String,
    state: WalRepairAuditState,
    plan: WalTailRepairPlan,
    quarantine_file: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
enum WalRepairAuditState {
    Prepared,
    Applied,
}

pub struct DatabaseDoctor;

impl DatabaseDoctor {
    pub fn plan_wal_tail_repair(
        path: impl AsRef<Path>,
        options: WalDoctorOptions,
    ) -> Result<WalTailRepairPlan> {
        let path = path.as_ref();
        validate_existing_database_directory(path)?;
        let _files = repair_file_descriptors(path)?;
        let directory = repair_directory(path)?;
        let _lease =
            DatabaseDirectoryLease::acquire(&directory).map_err(HawDBError::from_storage_error)?;
        inspect_wal_tail_locked(&directory, options)
    }

    pub fn apply_wal_tail_repair(
        path: impl AsRef<Path>,
        plan: &WalTailRepairPlan,
        acknowledgement: WalRepairAcknowledgement,
        options: WalDoctorOptions,
    ) -> Result<WalTailRepairReport> {
        validate_acknowledgement(plan, &acknowledgement)?;
        let path = path.as_ref();
        validate_existing_database_directory(path)?;
        let _files = repair_file_descriptors(path)?;
        let directory = repair_directory(path)?;
        let _lease =
            DatabaseDirectoryLease::acquire(&directory).map_err(HawDBError::from_storage_error)?;
        apply_wal_tail_repair_locked(&directory, plan, options)
    }
}

pub(super) fn reject_pending_wal_doctor_repair(path: &Path) -> Result<()> {
    let pending = pending_repair_records(path)?;
    if pending.is_empty() {
        return Ok(());
    }
    Err(HawDBError::Storage(format!(
        "database has {} interrupted WAL doctor repair record(s); finish the repair with DatabaseDoctor before opening the database",
        pending.len()
    )))
}

// Callers hold the same directory lease used by explicit doctor operations.
pub(super) fn resume_automatic_wal_tail_repair_locked(
    path: &Path,
    config: hawdb_storage::config::WalReplayConfig,
) -> Result<Option<WalTailRepairReport>> {
    if pending_repair_records(path)?.is_empty() {
        return Ok(None);
    }
    automatic_wal_tail_repair_locked(path, config).map(Some)
}

pub(super) fn automatic_wal_tail_repair_locked(
    path: &Path,
    config: hawdb_storage::config::WalReplayConfig,
) -> Result<WalTailRepairReport> {
    let options = WalDoctorOptions {
        max_wal_bytes: config.max_bytes,
        max_record_bytes: config.max_record_bytes,
        max_batch_operations: config.max_batch_operations,
    };
    let plan = inspect_wal_tail_locked(path, options)?;
    if config
        .max_bytes
        .is_some_and(|limit| plan.original_wal_len > limit)
    {
        return Err(HawDBError::Storage(
            "automatic WAL repair exceeds the configured replay byte limit".to_string(),
        ));
    }
    let directory = doctor_directory(path).join(DOCTOR_QUARANTINE_DIRECTORY);
    let mut retained_bytes = 0u64;
    if directory.exists() {
        for entry in fs::read_dir(&directory)? {
            let entry = entry?;
            if entry.path()
                == directory
                    .join(quarantine_file_name(&plan))
                    .with_extension("tail.tmp")
            {
                continue;
            }
            retained_bytes = retained_bytes
                .checked_add(entry.metadata()?.len())
                .ok_or_else(|| {
                    HawDBError::Storage("doctor quarantine size overflow".to_string())
                })?;
        }
    }
    if !directory.join(quarantine_file_name(&plan)).exists() {
        retained_bytes = retained_bytes
            .checked_add(plan.discarded_wal_tail_bytes)
            .ok_or_else(|| HawDBError::Storage("doctor quarantine size overflow".to_string()))?;
    }
    // Automatic recovery must preserve prior audit evidence, even when the
    // quarantine budget is exhausted. Explicit doctor repair remains available.
    if retained_bytes > config.max_quarantine_bytes {
        return Err(HawDBError::Storage(format!(
            "automatic WAL repair quarantine byte limit exceeded: required={retained_bytes}, max_wal_quarantine_bytes={}",
            config.max_quarantine_bytes
        )));
    }
    apply_wal_tail_repair_locked(path, &plan, options)
}

fn validate_existing_database_directory(path: &Path) -> Result<()> {
    if !path.exists() {
        return Err(HawDBError::Storage(format!(
            "database doctor path does not exist: {}",
            path.display()
        )));
    }
    if !path.is_dir() {
        return Err(HawDBError::Storage(format!(
            "database doctor path is not a directory: {}",
            path.display()
        )));
    }
    Ok(())
}

fn validate_acknowledgement(
    plan: &WalTailRepairPlan,
    acknowledgement: &WalRepairAcknowledgement,
) -> Result<()> {
    if !acknowledgement.accepts(plan) {
        return Err(HawDBError::Storage(
            "WAL doctor repair requires explicit acknowledgement of the exact plan and potential data loss"
                .to_string(),
        ));
    }
    Ok(())
}

fn inspect_wal_tail_locked(path: &Path, options: WalDoctorOptions) -> Result<WalTailRepairPlan> {
    let boundary = WalRepairBoundary::load(path, options)?;
    let wal_path = boundary.wal_path(path);
    let wal_len = fs::metadata(&wal_path)
        .map_err(|error| {
            HawDBError::or_stop(&error, || {
                HawDBError::Storage(format!(
                    "failed to inspect WAL generation {}: {error}",
                    boundary.wal_generation
                ))
            })
        })?
        .len();
    if options.max_wal_bytes.is_some_and(|limit| wal_len > limit) {
        return Err(HawDBError::Storage(format!(
            "WAL doctor byte limit exceeded: max_wal_bytes={}",
            options.max_wal_bytes.unwrap_or_default()
        )));
    }

    let mut cursor = match WalRecordCursor::open(&wal_path, options.max_record_bytes)? {
        WalOpenOutcome::Cursor(cursor) => *cursor,
        WalOpenOutcome::MissingHeader => {
            return Err(HawDBError::Storage(format!(
                "WAL generation {} is missing its header",
                boundary.wal_generation
            )));
        }
        WalOpenOutcome::HeaderTorn { .. } => {
            return Err(HawDBError::Storage(
                "WAL doctor rejected an incomplete WAL header".to_string(),
            ));
        }
        WalOpenOutcome::HeaderCorrupt { reason } => {
            return Err(HawDBError::Storage(format!(
                "WAL doctor rejected corruption at byte offset 0: {reason}"
            )));
        }
    };
    if cursor.generation() != boundary.wal_generation
        || cursor.start_lsn() != boundary.wal_replay_start_lsn
    {
        return Err(HawDBError::Storage(format!(
            "WAL header generation/start ({}, {}) does not match manifest ({}, {})",
            cursor.generation(),
            cursor.start_lsn(),
            boundary.wal_generation,
            boundary.wal_replay_start_lsn
        )));
    }
    let fence = super::wal_fence::WalRecoveryFence::load(
        &wal_path,
        boundary.wal_generation,
        boundary.wal_replay_start_lsn,
    )?;
    let mut valid_end = super::WAL_BINARY_FILE_HEADER_BYTES as u64;
    let mut expected_lsn = boundary.wal_replay_start_lsn;
    let mut epoch = boundary.commit_epoch;
    loop {
        let event = cursor.next()?;
        let event = match event {
            WalCursorEvent::Entry {
                ref entry,
                start_offset,
                ..
            } if entry.lsn != expected_lsn => WalCursorEvent::Corrupt {
                offset: start_offset,
                reason: format!(
                    "WAL LSN sequence mismatch: expected {expected_lsn}, got {}",
                    entry.lsn
                ),
            },
            event => event,
        };
        let damage = match &event {
            WalCursorEvent::TornTail {
                valid_prefix_len, ..
            } => Some((
                *valid_prefix_len,
                WalTailRepairReason::IncompleteFinalRecord,
            )),
            WalCursorEvent::Corrupt { .. }
                if fence.is_some_and(|fence| {
                    fence.validate_retained(valid_end, expected_lsn).is_ok()
                }) =>
            {
                Some((valid_end, WalTailRepairReason::UnsynchronizedSuffix))
            }
            _ => None,
        };
        if let Some((retained, reason)) = damage {
            if retained < boundary.published_prefix_len {
                return Err(HawDBError::StorageIntegrity(
                    "WAL repair would discard a published branch prefix".into(),
                ));
            }
            if let Some(fence) = fence {
                fence.validate_retained(retained, expected_lsn)?;
            }
            let mut plan = build_plan(
                &boundary.selector_path,
                &wal_path,
                &boundary,
                expected_lsn,
                retained,
                wal_len,
            )?;
            plan.reason = reason;
            plan.plan_id = plan_identity(&plan);
            if let Some(pending) = load_matching_pending_record(path, &plan.plan_id)?
                && pending.plan != plan
            {
                return Err(HawDBError::StorageIntegrity(
                    "pending WAL repair differs from current plan".into(),
                ));
            }
            return Ok(plan);
        }
        let (entry, record_end) = match event {
            WalCursorEvent::Eof => break,
            WalCursorEvent::TornTail { .. } => unreachable!("torn tail handled above"),
            WalCursorEvent::Corrupt { offset, reason } => {
                return Err(HawDBError::Storage(format!(
                    "WAL doctor rejected corruption at byte offset {offset}: {reason}"
                )));
            }
            WalCursorEvent::Entry {
                entry,
                start_offset,
                encoded_len,
                ..
            } => (entry, start_offset + encoded_len),
        };
        epoch = epoch.checked_add(1).ok_or_else(|| {
            HawDBError::StorageIntegrity("WAL transaction epoch overflow during doctor scan".into())
        })?;
        super::immutable_root::validate_source_wal_op(
            &entry.op,
            epoch,
            options.max_batch_operations,
        )?;
        valid_end = record_end;
        expected_lsn = expected_lsn.checked_add(1).ok_or_else(|| {
            HawDBError::Storage("WAL LSN overflow during doctor scan".to_string())
        })?;
    }

    if let Some(fence) = fence {
        fence.validate_retained(wal_len, expected_lsn)?;
    }
    if let Some(record) = load_single_pending_record(path)? {
        validate_pending_truncated_wal(path, &record, options)?;
        return Ok(record.plan);
    }
    Err(HawDBError::Storage(
        "WAL doctor found no repairable incomplete final record".to_string(),
    ))
}

fn build_plan(
    manifest_path: &Path,
    wal_path: &Path,
    boundary: &WalRepairBoundary,
    next_lsn_after_repair: u64,
    retained_wal_len: u64,
    original_wal_len: u64,
) -> Result<WalTailRepairPlan> {
    let (manifest_len, manifest_crc32c, manifest_sha256) = file_checksum(manifest_path)?;
    let (actual_wal_len, original_wal_crc32c, original_wal_sha256) = file_checksum(wal_path)?;
    if actual_wal_len != original_wal_len {
        return Err(HawDBError::Storage(
            "WAL changed while the doctor repair plan was being generated".to_string(),
        ));
    }
    let (retained_len, retained_wal_crc32c, retained_wal_sha256) =
        file_prefix_checksum(wal_path, retained_wal_len)?;
    let mut plan = WalTailRepairPlan {
        protocol: WAL_DOCTOR_REPAIR_PROTOCOL.to_string(),
        plan_id: String::new(),
        wal_generation: boundary.wal_generation,
        wal_replay_start_lsn: boundary.wal_replay_start_lsn,
        next_lsn_after_repair,
        manifest_len,
        manifest_crc32c,
        manifest_sha256: manifest_sha256.to_string(),
        original_wal_len,
        original_wal_crc32c,
        original_wal_sha256: original_wal_sha256.to_string(),
        retained_wal_len: retained_len,
        retained_wal_crc32c,
        retained_wal_sha256: retained_wal_sha256.to_string(),
        discarded_wal_tail_bytes: original_wal_len.saturating_sub(retained_len),
        reason: WalTailRepairReason::IncompleteFinalRecord,
        data_loss_possible: true,
    };
    plan.plan_id = plan_identity(&plan);
    Ok(plan)
}

fn plan_identity(plan: &WalTailRepairPlan) -> String {
    let identity = format!(
        "{}\n{}\n{}\n{}\n{}\n{}\n{}\n{}\n{}\n{}\n{}\n{}\n{}\n{}\n{:?}\n{}",
        plan.protocol,
        plan.wal_generation,
        plan.wal_replay_start_lsn,
        plan.next_lsn_after_repair,
        plan.manifest_len,
        plan.manifest_crc32c,
        plan.manifest_sha256,
        plan.original_wal_len,
        plan.original_wal_crc32c,
        plan.original_wal_sha256,
        plan.retained_wal_len,
        plan.retained_wal_crc32c,
        plan.retained_wal_sha256,
        plan.discarded_wal_tail_bytes,
        plan.reason,
        plan.data_loss_possible
    );
    hawdb_integrity::integrity_digest(identity.as_bytes())
        .sha256
        .to_string()
}

fn apply_wal_tail_repair_locked(
    path: &Path,
    requested_plan: &WalTailRepairPlan,
    options: WalDoctorOptions,
) -> Result<WalTailRepairReport> {
    if requested_plan.protocol != WAL_DOCTOR_REPAIR_PROTOCOL
        || requested_plan.plan_id != plan_identity(requested_plan)
        || !requested_plan.data_loss_possible
        || requested_plan.discarded_wal_tail_bytes == 0
    {
        return Err(HawDBError::Storage(
            "WAL doctor repair plan identity is invalid".to_string(),
        ));
    }

    let boundary = WalRepairBoundary::load(path, options)?;
    if boundary.wal_generation != requested_plan.wal_generation
        || boundary.wal_replay_start_lsn != requested_plan.wal_replay_start_lsn
    {
        return Err(HawDBError::Storage(
            "WAL generation changed after the doctor repair plan was created".to_string(),
        ));
    }
    let wal_path = boundary.wal_path(path);
    validate_manifest_identity(path, requested_plan, options)?;
    let pending = load_matching_pending_record(path, &requested_plan.plan_id)?;
    let current = file_checksum(&wal_path)?;
    let original_matches = file_identity_matches(
        current,
        requested_plan.original_wal_len,
        requested_plan.original_wal_crc32c,
        &requested_plan.original_wal_sha256,
    );
    let retained_matches = file_identity_matches(
        current,
        requested_plan.retained_wal_len,
        requested_plan.retained_wal_crc32c,
        &requested_plan.retained_wal_sha256,
    );
    if retained_matches {
        let pending = pending.ok_or_else(|| {
            HawDBError::Storage(
                "WAL already matches the retained prefix without a pending doctor audit record"
                    .to_string(),
            )
        })?;
        if pending.plan != *requested_plan {
            return Err(HawDBError::Storage(
                "pending WAL doctor repair record does not match the requested plan".to_string(),
            ));
        }
        // The retained prefix may have been prepared by a different reader.
        // Revalidate its capabilities before publishing a resumed repair.
        inspect_wal_tail_locked(path, options)?;
        return finalize_repair(path, pending, true);
    }
    if !original_matches {
        return Err(HawDBError::Storage(
            "WAL changed after the doctor repair plan was created; no files were modified"
                .to_string(),
        ));
    }

    let current_plan = inspect_wal_tail_locked(path, options)?;
    if current_plan != *requested_plan {
        return Err(HawDBError::Storage(
            "WAL doctor repair plan no longer matches the current database state".to_string(),
        ));
    }
    validate_manifest_identity(path, requested_plan, options)?;

    let prepared = match pending {
        Some(record) => {
            if record.plan != *requested_plan {
                return Err(HawDBError::Storage(
                    "pending WAL doctor repair record does not match the requested plan"
                        .to_string(),
                ));
            }
            validate_quarantine(path, &record)?;
            // A previous audit rename can be visible even if its directory
            // barrier failed. Re-establish evidence and audit durability.
            prepare_repair(path, &wal_path, requested_plan)?
        }
        None => prepare_repair(path, &wal_path, requested_plan)?,
    };
    validate_quarantine(path, &prepared)?;
    super::process_crash_failpoint("after_wal_repair_prepare");

    protect_repaired_prefix(path, requested_plan)?;
    validate_manifest_identity(path, requested_plan, options)?;
    let before_truncate = file_checksum(&wal_path)?;
    if !file_identity_matches(
        before_truncate,
        requested_plan.original_wal_len,
        requested_plan.original_wal_crc32c,
        &requested_plan.original_wal_sha256,
    ) {
        return Err(HawDBError::Storage(
            "WAL changed after the doctor repair was prepared; pending audit was retained"
                .to_string(),
        ));
    }
    let wal = repair_io(
        hawdb_core::WalRecoveryOperation::OpenWalForRepair,
        OpenOptions::new().read(true).write(true).open(&wal_path),
    )?;
    repair_io(
        hawdb_core::WalRecoveryOperation::TruncateWal,
        wal.set_len(requested_plan.retained_wal_len),
    )?;
    super::process_crash_failpoint("after_wal_repair_set_len");
    repair_io(
        hawdb_core::WalRecoveryOperation::SynchronizeRepairedWal,
        wal.sync_all(),
    )?;
    repair_io(
        hawdb_core::WalRecoveryOperation::SynchronizeWalDirectory,
        crate::durability::sync_parent_directory(&wal_path),
    )?;
    super::process_crash_failpoint("after_wal_repair_truncate");
    let after_truncate = file_checksum(&wal_path)?;
    if !file_identity_matches(
        after_truncate,
        requested_plan.retained_wal_len,
        requested_plan.retained_wal_crc32c,
        &requested_plan.retained_wal_sha256,
    ) {
        return Err(HawDBError::Storage(
            "WAL doctor repair produced an unexpected retained WAL identity; pending audit was retained"
                .to_string(),
        ));
    }
    finalize_repair(path, prepared, false)
}

#[doc(hidden)]
pub fn prepare_repair(
    path: &Path,
    wal_path: &Path,
    plan: &WalTailRepairPlan,
) -> Result<WalRepairAuditRecord> {
    let doctor_dir = doctor_directory(path);
    let quarantine_dir = doctor_dir.join(DOCTOR_QUARANTINE_DIRECTORY);
    repair_io(
        hawdb_core::WalRecoveryOperation::CreateEvidenceDirectory,
        fs::create_dir_all(&quarantine_dir),
    )?;
    repair_io(
        hawdb_core::WalRecoveryOperation::SynchronizeDoctorDirectory,
        crate::durability::sync_parent_directory(&doctor_dir),
    )?;
    repair_io(
        hawdb_core::WalRecoveryOperation::SynchronizeQuarantineDirectory,
        crate::durability::sync_parent_directory(&quarantine_dir),
    )?;
    let quarantine_file = quarantine_file_name(plan);
    let quarantine_path = quarantine_dir.join(&quarantine_file);
    if !quarantine_path.exists() {
        let temporary = quarantine_path.with_extension("tail.tmp");
        let mut source = repair_io(
            hawdb_core::WalRecoveryOperation::OpenWalSuffix,
            File::open(wal_path),
        )?;
        repair_io(
            hawdb_core::WalRecoveryOperation::SeekWalSuffix,
            source.seek(SeekFrom::Start(plan.retained_wal_len)),
        )?;
        {
            let mut output = repair_io(
                hawdb_core::WalRecoveryOperation::CreateSuffixEvidence,
                File::create(&temporary),
            )?;
            let copied = repair_io(
                hawdb_core::WalRecoveryOperation::WriteSuffixEvidence,
                io::copy(&mut source, &mut output),
            )?;
            if copied != plan.discarded_wal_tail_bytes {
                return Err(HawDBError::StorageIntegrity(
                    "WAL changed while preserving the discarded suffix".into(),
                ));
            }
            repair_io(
                hawdb_core::WalRecoveryOperation::FlushSuffixEvidence,
                output.flush(),
            )?;
            repair_io(
                hawdb_core::WalRecoveryOperation::SynchronizeSuffixEvidence,
                output.sync_all(),
            )?;
        }
        super::process_crash_failpoint("after_wal_repair_evidence_sync");
        repair_io(
            hawdb_core::WalRecoveryOperation::PublishSuffixEvidence,
            hawdb_storage::durability::durable_replace_file(&temporary, &quarantine_path),
        )?;
        super::process_crash_failpoint("after_wal_repair_evidence_publish");
    }
    // A visible suffix may come from an interrupted rename. Its data and
    // namespace must be durable even when this retry did not create it.
    let evidence = repair_io(
        hawdb_core::WalRecoveryOperation::ReopenSuffixEvidence,
        OpenOptions::new()
            .read(true)
            .write(true)
            .open(&quarantine_path),
    )?;
    repair_io(
        hawdb_core::WalRecoveryOperation::FinishSuffixEvidenceBarrier,
        evidence.sync_all(),
    )?;
    repair_io(
        hawdb_core::WalRecoveryOperation::SynchronizeSuffixDirectory,
        crate::durability::sync_parent_directory(&quarantine_path),
    )?;
    drop(evidence);
    let record = WalRepairAuditRecord {
        protocol: WAL_DOCTOR_REPAIR_PROTOCOL.to_string(),
        state: WalRepairAuditState::Prepared,
        plan: plan.clone(),
        quarantine_file,
    };
    validate_quarantine(path, &record)?;
    write_audit_record(&pending_record_path(path, plan), &record)?;
    Ok(record)
}

fn finalize_repair(
    path: &Path,
    mut record: WalRepairAuditRecord,
    resumed_interrupted_repair: bool,
) -> Result<WalTailRepairReport> {
    validate_quarantine(path, &record)?;
    protect_repaired_prefix(path, &record.plan)?;
    let wal_path = path.join(crate::artifact_files::wal_generation_file(
        record.plan.wal_generation,
    ));
    let wal = repair_io(
        hawdb_core::WalRecoveryOperation::ReopenRepairedWal,
        OpenOptions::new().read(true).write(true).open(&wal_path),
    )?;
    repair_io(
        hawdb_core::WalRecoveryOperation::FinishRepairedWalBarrier,
        wal.sync_all(),
    )?;
    repair_io(
        hawdb_core::WalRecoveryOperation::SynchronizeWalDirectory,
        crate::durability::sync_parent_directory(&wal_path),
    )?;
    record.state = WalRepairAuditState::Applied;
    let applied_path = applied_record_path(path, &record.plan);
    write_audit_record(&applied_path, &record)?;
    super::process_crash_failpoint("after_wal_repair_applied");
    let pending_path = pending_record_path(path, &record.plan);
    if pending_path.exists() {
        repair_io(
            hawdb_core::WalRecoveryOperation::RetirePendingAudit,
            fs::remove_file(&pending_path),
        )?;
        repair_io(
            hawdb_core::WalRecoveryOperation::SynchronizeRetiredAudit,
            crate::durability::sync_parent_directory(&pending_path),
        )?;
    }
    Ok(WalTailRepairReport {
        protocol: WAL_DOCTOR_REPAIR_PROTOCOL.to_string(),
        plan_id: record.plan.plan_id.clone(),
        wal_generation: record.plan.wal_generation,
        retained_wal_len: record.plan.retained_wal_len,
        discarded_wal_tail_bytes: record.plan.discarded_wal_tail_bytes,
        next_lsn_after_repair: record.plan.next_lsn_after_repair,
        quarantine_file: record.quarantine_file,
        repair_record_file: file_name(&applied_path)?,
        resumed_interrupted_repair,
        reason: record.plan.reason,
        evidence_directory: doctor_directory(path),
    })
}

fn validate_manifest_identity(
    path: &Path,
    plan: &WalTailRepairPlan,
    options: WalDoctorOptions,
) -> Result<()> {
    let boundary = WalRepairBoundary::load(path, options)?;
    let identity = file_checksum(&boundary.selector_path)?;
    if file_identity_matches(
        identity,
        plan.manifest_len,
        plan.manifest_crc32c,
        &plan.manifest_sha256,
    ) {
        Ok(())
    } else {
        Err(HawDBError::Storage(
            "durable manifest changed after the WAL doctor repair plan was created".to_string(),
        ))
    }
}

fn validate_checkpoint_boundary(path: &Path, manifest: DurableManifest) -> Result<()> {
    let Some(generation) = manifest.checkpoint_generation else {
        return Ok(());
    };
    let expected_len = manifest
        .checkpoint_encoded_len
        .ok_or_else(|| HawDBError::Storage("manifest checkpoint length is missing".to_string()))?;
    let expected_crc32c = manifest
        .checkpoint_encoded_checksum
        .ok_or_else(|| HawDBError::Storage("manifest checkpoint CRC32C is missing".to_string()))?;
    let expected_sha256 = manifest
        .checkpoint_encoded_sha256
        .ok_or_else(|| HawDBError::Storage("manifest checkpoint SHA-256 is missing".to_string()))?;
    let identity = file_checksum(&manifest.checkpoint_path(path))?;
    if identity.0 != expected_len || identity.1 != expected_crc32c || identity.2 != expected_sha256
    {
        return Err(HawDBError::Storage(format!(
            "WAL doctor rejected checkpoint generation {generation} because its published identity does not match the manifest"
        )));
    }
    Ok(())
}

fn validate_pending_truncated_wal(
    path: &Path,
    record: &WalRepairAuditRecord,
    options: WalDoctorOptions,
) -> Result<()> {
    if record.state != WalRepairAuditState::Prepared {
        return Err(HawDBError::Storage(
            "pending WAL doctor record has an invalid state".to_string(),
        ));
    }
    validate_manifest_identity(path, &record.plan, options)?;
    let boundary = WalRepairBoundary::load(path, options)?;
    let identity = file_checksum(&boundary.wal_path(path))?;
    if !file_identity_matches(
        identity,
        record.plan.retained_wal_len,
        record.plan.retained_wal_crc32c,
        &record.plan.retained_wal_sha256,
    ) {
        return Err(HawDBError::Storage(
            "pending WAL doctor repair does not match the current WAL identity".to_string(),
        ));
    }
    validate_quarantine(path, record)
}

fn validate_quarantine(path: &Path, record: &WalRepairAuditRecord) -> Result<()> {
    let wal_path = path.join(crate::artifact_files::wal_generation_file(
        record.plan.wal_generation,
    ));
    let mut prefix = repair_io(
        hawdb_core::WalRecoveryOperation::OpenRetainedPrefix,
        File::open(&wal_path),
    )?
    .take(record.plan.retained_wal_len);
    let evidence = doctor_directory(path)
        .join(DOCTOR_QUARANTINE_DIRECTORY)
        .join(&record.quarantine_file);
    let tail = repair_io(
        hawdb_core::WalRecoveryOperation::OpenSuffixForValidation,
        File::open(evidence),
    )?;
    if repair_io(
        hawdb_core::WalRecoveryOperation::InspectSuffixEvidence,
        tail.metadata(),
    )?
    .len()
        != record.plan.discarded_wal_tail_bytes
    {
        return Err(HawDBError::StorageIntegrity(
            "WAL repair suffix has the wrong length".into(),
        ));
    }
    // Reconstruct the original identity without retaining a second copy of
    // the valid prefix. This works before and after the WAL truncation.
    let mut hasher = IntegrityHasher::new();
    let mut buffer = [0u8; 64 * 1024];
    let mut total = 0;
    loop {
        let read = repair_io(
            hawdb_core::WalRecoveryOperation::ReadRetainedPrefix,
            prefix.read(&mut buffer),
        )?;
        if read == 0 {
            break;
        }
        hasher.update(&buffer[..read]);
        total += read as u64;
    }
    if total != record.plan.retained_wal_len {
        return Err(HawDBError::StorageIntegrity(
            "WAL repair lost its retained prefix".into(),
        ));
    }
    let mut tail = tail;
    loop {
        let read = repair_io(
            hawdb_core::WalRecoveryOperation::ReadSuffixEvidence,
            tail.read(&mut buffer),
        )?;
        if read == 0 {
            break;
        }
        hasher.update(&buffer[..read]);
        total += read as u64;
    }
    let digest = hasher.finish();
    let identity = (total, digest.crc32c.as_u64(), digest.sha256);
    if file_identity_matches(
        identity,
        record.plan.original_wal_len,
        record.plan.original_wal_crc32c,
        &record.plan.original_wal_sha256,
    ) {
        Ok(())
    } else {
        Err(HawDBError::Storage(
            "WAL doctor quarantine file does not match the original WAL identity".to_string(),
        ))
    }
}

fn file_prefix_checksum(
    path: &Path,
    limit: u64,
) -> Result<(u64, u64, hawdb_integrity::Sha256Digest)> {
    let mut file = File::open(path)?;
    file.seek(SeekFrom::Start(0))?;
    let mut integrity = IntegrityHasher::new();
    let mut total = 0u64;
    let mut buffer = vec![0u8; 1024 * 1024];
    while total < limit {
        let remaining = limit.saturating_sub(total).min(buffer.len() as u64) as usize;
        let read = file.read(&mut buffer[..remaining])?;
        if read == 0 {
            break;
        }
        integrity.update(&buffer[..read]);
        total = total.saturating_add(read as u64);
    }
    if total != limit {
        return Err(HawDBError::Storage(
            "WAL ended before the planned retained prefix".to_string(),
        ));
    }
    let digest = integrity.finish();
    Ok((total, digest.crc32c.as_u64(), digest.sha256))
}

fn file_identity_matches(
    identity: (u64, u64, hawdb_integrity::Sha256Digest),
    expected_len: u64,
    expected_crc32c: u64,
    expected_sha256: &str,
) -> bool {
    identity.0 == expected_len
        && identity.1 == expected_crc32c
        && identity.2.to_string() == expected_sha256
}

fn write_audit_record(path: &Path, record: &WalRepairAuditRecord) -> Result<()> {
    let parent = path.parent().ok_or_else(|| {
        HawDBError::Storage("WAL doctor audit path has no parent directory".to_string())
    })?;
    repair_io(
        hawdb_core::WalRecoveryOperation::CreateAuditDirectory,
        fs::create_dir_all(parent),
    )?;
    let encoded = serde_json::to_vec_pretty(record).map_err(|error| {
        HawDBError::or_stop(&error, || {
            HawDBError::Storage(format!("failed to encode WAL doctor audit record: {error}"))
        })
    })?;
    let temp_path = path.with_extension("json.tmp");
    {
        let mut file = repair_io(
            hawdb_core::WalRecoveryOperation::CreateAudit,
            OpenOptions::new()
                .write(true)
                .create(true)
                .truncate(true)
                .open(&temp_path),
        )?;
        repair_io(
            hawdb_core::WalRecoveryOperation::WriteAudit,
            file.write_all(&encoded),
        )?;
        repair_io(
            hawdb_core::WalRecoveryOperation::SynchronizeAudit,
            file.sync_all(),
        )?;
    }
    repair_io(
        hawdb_core::WalRecoveryOperation::PublishAudit,
        hawdb_storage::durability::durable_replace_file(&temp_path, path),
    )
}

#[doc(hidden)]
pub fn pending_repair_records(path: &Path) -> Result<Vec<PathBuf>> {
    let doctor_dir = doctor_directory(path);
    if !doctor_dir.exists() {
        return Ok(Vec::new());
    }
    let mut pending = Vec::new();
    for entry in fs::read_dir(&doctor_dir)? {
        let path = entry?.path();
        if path
            .file_name()
            .and_then(|name| name.to_str())
            .is_some_and(|name| name.ends_with(".repair.pending.json"))
        {
            pending.push(path);
        }
    }
    pending.sort();
    Ok(pending)
}

fn load_single_pending_record(path: &Path) -> Result<Option<WalRepairAuditRecord>> {
    let records = pending_repair_records(path)?;
    match records.as_slice() {
        [] => Ok(None),
        [record] => load_audit_record(record).map(Some),
        _ => Err(HawDBError::Storage(
            "database has multiple pending WAL doctor repair records".to_string(),
        )),
    }
}

fn load_matching_pending_record(
    path: &Path,
    plan_id: &str,
) -> Result<Option<WalRepairAuditRecord>> {
    let Some(record) = load_single_pending_record(path)? else {
        return Ok(None);
    };
    if record.plan.plan_id == plan_id {
        Ok(Some(record))
    } else {
        Err(HawDBError::Storage(
            "database has a pending WAL doctor repair for a different plan".to_string(),
        ))
    }
}

fn load_audit_record(path: &Path) -> Result<WalRepairAuditRecord> {
    let encoded_len = fs::metadata(path)?.len();
    if encoded_len > MAX_DOCTOR_AUDIT_BYTES {
        return Err(HawDBError::Storage(format!(
            "WAL doctor audit record exceeds the {MAX_DOCTOR_AUDIT_BYTES} byte limit"
        )));
    }
    let encoded = fs::read(path)?;
    let record = serde_json::from_slice::<WalRepairAuditRecord>(&encoded).map_err(|error| {
        HawDBError::or_stop(&error, || {
            HawDBError::Storage(format!("invalid WAL doctor audit record: {error}"))
        })
    })?;
    if record.protocol != WAL_DOCTOR_REPAIR_PROTOCOL
        || record.plan.protocol != WAL_DOCTOR_REPAIR_PROTOCOL
        || record.plan.plan_id != plan_identity(&record.plan)
        || record.quarantine_file != quarantine_file_name(&record.plan)
    {
        return Err(HawDBError::Storage(
            "WAL doctor audit record identity is invalid".to_string(),
        ));
    }
    Ok(record)
}

#[doc(hidden)]
pub fn doctor_directory(path: &Path) -> PathBuf {
    path.join(DOCTOR_DIRECTORY)
}

#[doc(hidden)]
pub fn pending_record_path(path: &Path, plan: &WalTailRepairPlan) -> PathBuf {
    doctor_directory(path).join(format!(
        "wal.{}.{}.repair.pending.json",
        plan.wal_generation, plan.plan_id
    ))
}

#[doc(hidden)]
pub fn applied_record_path(path: &Path, plan: &WalTailRepairPlan) -> PathBuf {
    doctor_directory(path).join(format!(
        "wal.{}.{}.repair.applied.json",
        plan.wal_generation, plan.plan_id
    ))
}

fn quarantine_file_name(plan: &WalTailRepairPlan) -> String {
    format!(
        "wal.{}.{}.discarded-tail.hawdb",
        plan.wal_generation, plan.plan_id
    )
}

fn file_name(path: &Path) -> Result<String> {
    path.file_name()
        .and_then(|name| name.to_str())
        .map(str::to_string)
        .ok_or_else(|| HawDBError::Storage("WAL doctor path has no valid file name".to_string()))
}

#[cfg(test)]
#[path = "doctor/format_tests.rs"]
mod format_tests;

fn repair_io<T>(operation: hawdb_core::WalRecoveryOperation, result: io::Result<T>) -> Result<T> {
    #[cfg(test)]
    let result = result.and_then(|value| {
        REPAIR_FAILURE.with(|failure| {
            if failure
                .borrow()
                .as_ref()
                .is_some_and(|(stage, _)| *stage == operation)
            {
                return Err(io::Error::from(
                    failure.borrow_mut().take().expect("matching failure").1,
                ));
            }
            Ok(())
        })?;
        Ok(value)
    });
    result.map_err(|error| {
        if let Some(resource) = hawdb_core::error::file_descriptor_error(&error) {
            HawDBError::FileDescriptors(resource)
        } else {
            HawDBError::WalRecoveryIo {
                operation,
                kind: error.kind(),
                os_code: hawdb_core::error::native_os_error(&error),
                message: error.to_string(),
            }
        }
    })
}

fn protect_repaired_prefix(path: &Path, plan: &WalTailRepairPlan) -> Result<()> {
    let wal = path.join(crate::artifact_files::wal_generation_file(
        plan.wal_generation,
    ));
    if let Some(mut fence) = super::wal_fence::WalRecoveryFence::load(
        &wal,
        plan.wal_generation,
        plan.wal_replay_start_lsn,
    )? {
        fence.validate_retained(plan.retained_wal_len, plan.next_lsn_after_repair)?;
        if fence.protected_bytes != plan.retained_wal_len
            || fence.next_lsn != plan.next_lsn_after_repair
        {
            fence.protected_bytes = plan.retained_wal_len;
            fence.next_lsn = plan.next_lsn_after_repair;
            let directory = crate::file_io::SourceDirectory::capture_for_path(path)?;
            fence.publish(&wal, &directory)?;
        }
    }
    Ok(())
}

#[cfg(test)]
#[path = "doctor/recovery_tests.rs"]
mod recovery_tests;

#[cfg(test)]
thread_local! {
    static REPAIR_FAILURE: std::cell::RefCell<Option<(hawdb_core::WalRecoveryOperation, io::ErrorKind)>> = const { std::cell::RefCell::new(None) };
}
