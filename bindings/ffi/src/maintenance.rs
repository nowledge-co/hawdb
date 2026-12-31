// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

//! Backup, restore, scrub and file-only storage probing over the library
//! maintenance API (`Database::backup_to`, `Database::restore_backup`,
//! `Database::scrub_storage`, `hawdb::probe_storage`), each returning a JSON
//! report.

use std::ffi::c_char;
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::path::Path;

use hawdb::{
    BranchStorageProbe, Database, HawDBEmbedded, StorageBackupReport, StorageCompatibility,
    StorageLayout, StorageProbe, StorageRestoreReport, StorageScrubReport, StorageUpgradeStatus,
    UpgradeBackupMetadata,
};
use serde_json::json;

use super::HawdbDatabase;
use super::{clear_buffer, read_str, set_buffer, set_error, FfiError, FfiStr, HawdbBuffer};

fn backup_report_json(report: &StorageBackupReport) -> serde_json::Value {
    json!({
        "generation": report.generation,
        "checkpoint_commit_epoch": report.checkpoint_commit_epoch,
        "file_count": report.file_count,
        "total_bytes": report.total_bytes,
        "manifest_checksum": report.manifest_checksum,
    })
}

fn restore_report_json(report: &StorageRestoreReport) -> serde_json::Value {
    json!({
        "generation": report.generation,
        "checkpoint_commit_epoch": report.checkpoint_commit_epoch,
        "file_count": report.file_count,
        "total_bytes": report.total_bytes,
        "manifest_checksum": report.manifest_checksum,
    })
}

fn scrub_report_json(report: &StorageScrubReport) -> serde_json::Value {
    json!({
        "generation": report.generation,
        "checked_file_count": report.checked_file_count,
        "checked_bytes": report.checked_bytes,
        "sha256_verified_file_count": report.sha256_verified_file_count,
        "wal_record_count": report.wal_record_count,
        "wal_bytes": report.wal_bytes,
    })
}

fn storage_layout_str(layout: StorageLayout) -> &'static str {
    match layout {
        StorageLayout::Missing => "missing",
        StorageLayout::Legacy => "legacy",
        StorageLayout::BranchProject => "branch_project",
    }
}

fn storage_compatibility_json(compatibility: StorageCompatibility) -> serde_json::Value {
    match compatibility {
        StorageCompatibility::Current => json!({ "status": "current" }),
        StorageCompatibility::WouldUpgrade { from, to } => json!({
            "status": "would_upgrade",
            "from": from,
            "to": to,
        }),
        StorageCompatibility::Unsupported { found, supported } => json!({
            "status": "unsupported",
            "found": found,
            "supported": supported,
        }),
    }
}

fn branch_probe_json(branch: &BranchStorageProbe) -> serde_json::Value {
    json!({
        "id": branch.id.to_string(),
        "name": branch.name,
        "is_main": branch.is_main,
        "manifest_revision": branch.manifest_revision,
        "compatibility": storage_compatibility_json(branch.compatibility),
    })
}

fn probe_report_json(report: &StorageProbe) -> serde_json::Value {
    json!({
        "layout": storage_layout_str(report.layout),
        "manifest_revision": report.manifest_revision,
        "compatibility": storage_compatibility_json(report.compatibility),
        "branches": report.branches.iter().map(branch_probe_json).collect::<Vec<_>>(),
    })
}

fn upgrade_backup_metadata_json(meta: &UpgradeBackupMetadata) -> serde_json::Value {
    json!({
        "backup_path": meta.backup_path.display().to_string(),
        "from_revision": meta.from_revision,
        "to_revision": meta.to_revision,
        "created_unix_secs": meta.created_unix_secs,
        "file_count": meta.file_count,
        "logical_bytes": meta.logical_bytes,
        "deduplicated_bytes": meta.deduplicated_bytes,
        "manifest_sha256": meta.manifest_sha256,
    })
}

fn upgrade_status_json(status: &StorageUpgradeStatus) -> serde_json::Value {
    json!({
        "layout": storage_layout_str(status.layout),
        "manifest_revision": status.manifest_revision,
        "compatibility": storage_compatibility_json(status.compatibility),
        "requires_upgrade": status.requires_upgrade,
        "branches": status.branches.iter().map(branch_probe_json).collect::<Vec<_>>(),
        "latest_backup": status.latest_backup.as_ref().map(upgrade_backup_metadata_json),
    })
}

/// Maintenance needs a consistent published state; an open user
/// transaction on the handle must be finished first.
fn ensure_no_transaction(database: &HawDBEmbedded) -> Result<(), FfiError> {
    if database.transaction_active() {
        return Err(FfiError {
            kind: "transaction_open".to_string(),
            message: "hawdb: commit or roll back the open transaction before maintenance"
                .to_string(),
            retryable: false,
            resource_budget: None,
            reason_fields: None,
            live_overlay_limit: None,
            storage_limit: None,
            disk_capacity: None,
        });
    }
    Ok(())
}

/// Run `action` with the shared panic, report and error conventions.
unsafe fn report_call(
    report_out: *mut HawdbBuffer,
    err_out: *mut HawdbBuffer,
    action: impl FnOnce() -> Result<serde_json::Value, FfiError>,
) -> bool {
    unsafe {
        clear_buffer(report_out);
        clear_buffer(err_out);
    }
    match catch_unwind(AssertUnwindSafe(action)) {
        Ok(Ok(report)) => {
            unsafe { set_buffer(report_out, report) };
            true
        }
        Ok(Err(error)) => {
            unsafe { set_error(err_out, error) };
            false
        }
        Err(_) => {
            unsafe { set_error(err_out, FfiError::panic()) };
            false
        }
    }
}

unsafe fn live<'a>(db: *mut HawdbDatabase) -> Result<&'a HawdbDatabase, FfiError> {
    if db.is_null() {
        return Err(FfiError::invalid("hawdb: database handle is NULL"));
    }
    Ok(unsafe { &*db })
}

/// Publish the committed state of an open persistent database and fold the
/// WAL into a new checkpoint generation. No-op returning `true` for an
/// in-memory handle. Read-only handles fail with `read_only`; an open
/// transaction fails with `transaction_open`.
///
/// # Safety
/// `db` must be a live [`super::hawdb_open`] handle; `err_out` must be NULL
/// or writable [`HawdbBuffer`] storage.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn hawdb_checkpoint(
    db: *mut HawdbDatabase,
    err_out: *mut HawdbBuffer,
) -> bool {
    unsafe {
        clear_buffer(err_out);
    }
    match catch_unwind(AssertUnwindSafe(|| unsafe {
        live(db)?.with_embedded_mut(|inner| {
            ensure_no_transaction(inner)?;
            inner
                .database_mut()
                .checkpoint()
                .map_err(|error| FfiError::open(&error))
        })
    })) {
        Ok(Ok(())) => true,
        Ok(Err(error)) => {
            unsafe { set_error(err_out, error) };
            false
        }
        Err(_) => {
            unsafe { set_error(err_out, FfiError::panic()) };
            false
        }
    }
}

/// Write a consistent, self-verifying backup of an open database to
/// `dest_path`, a directory that must not exist yet (its parent must).
///
/// The database first checkpoints, so the backup holds every transaction
/// committed before the call; the handle stays open and usable. Writes are
/// paused for the duration of the call. Requires a writable persistent
/// handle: a read-only or in-memory handle, an open transaction
/// (`transaction_open`) or an existing destination fail without writing a
/// backup.
///
/// On success returns true and `report_out` receives
/// `{"generation", "checkpoint_commit_epoch", "file_count", "total_bytes",
/// "manifest_checksum"}` (unsigned 64-bit integers; preserve their
/// precision). On failure returns false and fills `err_out`.
///
/// # Safety
/// `db` must be a live [`super::hawdb_open`] handle; `dest_path` must be
/// readable for `dest_len` bytes or NULL; `report_out` and `err_out` must be
/// NULL or writable [`HawdbBuffer`] storage.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn hawdb_backup(
    db: *mut HawdbDatabase,
    dest_path: *const c_char,
    dest_len: usize,
    report_out: *mut HawdbBuffer,
    err_out: *mut HawdbBuffer,
) -> bool {
    unsafe {
        report_call(report_out, err_out, || {
            let database = live(db)?;
            let destination = read_str(
                FfiStr {
                    ptr: dest_path,
                    len: dest_len,
                },
                "dest_path",
            )?;
            database.with_embedded_mut(|inner| {
                ensure_no_transaction(inner)?;
                inner
                    .database_mut()
                    .backup_to(Path::new(destination))
                    .map(|report| backup_report_json(&report))
                    .map_err(|error| FfiError::open(&error))
            })
        })
    }
}

/// Restore the backup directory at `src_path` into `dest_path`, a new
/// directory that must not exist yet. Every backup file is verified against
/// the backup manifest (length, CRC32C and SHA-256) before anything is
/// written; the result is an ordinary database to open with
/// [`super::hawdb_open`]. No database handle is needed, and the backup is
/// never modified.
///
/// On success returns true and `report_out` receives
/// `{"generation", "checkpoint_commit_epoch", "file_count", "total_bytes",
/// "manifest_checksum"}`, matching the [`hawdb_backup`] report of the same
/// backup. A damaged or incomplete backup fails without creating
/// `dest_path`.
///
/// # Safety
/// `src_path` and `dest_path` must be readable for `src_len` / `dest_len`
/// bytes or NULL; `report_out` and `err_out` must be NULL or writable
/// [`HawdbBuffer`] storage.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn hawdb_restore(
    src_path: *const c_char,
    src_len: usize,
    dest_path: *const c_char,
    dest_len: usize,
    report_out: *mut HawdbBuffer,
    err_out: *mut HawdbBuffer,
) -> bool {
    unsafe {
        report_call(report_out, err_out, || {
            let source = read_str(
                FfiStr {
                    ptr: src_path,
                    len: src_len,
                },
                "src_path",
            )?;
            let destination = read_str(
                FfiStr {
                    ptr: dest_path,
                    len: dest_len,
                },
                "dest_path",
            )?;
            hawdb_binding_zstd::install();
            Database::restore_backup(Path::new(source), Path::new(destination))
                .map(|report| restore_report_json(&report))
                .map_err(|error| FfiError::open(&error))
        })
    }
}

/// Verify every durable file of the open database's published generation
/// and its WAL against their recorded checksums (CRC32C, and SHA-256 where
/// recorded), streaming without loading the database.
///
/// On success returns true and `report_out` receives
/// `{"generation", "checked_file_count", "checked_bytes",
/// "sha256_verified_file_count", "wal_record_count", "wal_bytes"}`.
/// Damage fails with the engine's storage error kind and a message naming
/// the mismatch; the handle is then poisoned so that later statements fail
/// until it is closed and the database reopened (or restored from a
/// backup). An in-memory handle or an open transaction (`transaction_open`)
/// fails without scrubbing. Read-only handles can be scrubbed.
///
/// # Safety
/// `db` must be a live [`super::hawdb_open`] handle; `report_out` and
/// `err_out` must be NULL or writable [`HawdbBuffer`] storage.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn hawdb_scrub(
    db: *mut HawdbDatabase,
    report_out: *mut HawdbBuffer,
    err_out: *mut HawdbBuffer,
) -> bool {
    unsafe {
        report_call(report_out, err_out, || {
            live(db)?.with_embedded_mut(|inner| {
                ensure_no_transaction(inner)?;
                inner
                    .database_mut()
                    .scrub_storage()
                    .map(|report| scrub_report_json(&report))
                    .map_err(|error| FfiError::open(&error))
            })
        })
    }
}

/// Inspect the on-disk storage layout and reachable durable-manifest revision
/// of the database directory at `path` using read-only file access only.
///
/// Never creates directories, opens files for writing, acquires branch or
/// catalog leases, replays WAL records or mutates any file on disk. Safe to
/// call while another handle or process holds the writer lease on `path`.
///
/// On success returns true and `report_out` receives a JSON object with
/// `layout` (`"missing"`, `"legacy"`, or `"branch_project"`),
/// `manifest_revision` (highest reachable integer revision or `null`),
/// `compatibility` (`{"status": "current"}`,
/// `{"status": "would_upgrade", "from": <n>, "to": <n>}`, or
/// `{"status": "unsupported", "found": <n>, "supported": <n>}`), and
/// `branches` (one entry per ready branch in a branch project, each with
/// `id`, `name`, `is_main`, `manifest_revision`, and `compatibility`).
///
/// On failure (for example NULL/empty path, or a torn, corrupt or missing
/// reachable object) returns false and fills `err_out`, still writing nothing.
/// When concurrent checkpoints or branch updates prevent a consistent
/// observation within the bounded retry limit without taking leases, returns
/// false with retryable error kind `"branch_busy"` rather than
/// `"storage_integrity"`.
///
/// # Safety
/// `path` must be readable for `path_len` bytes or NULL; `report_out` and
/// `err_out` must be NULL or writable [`HawdbBuffer`] storage.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn hawdb_probe_storage(
    path: *const c_char,
    path_len: usize,
    report_out: *mut HawdbBuffer,
    err_out: *mut HawdbBuffer,
) -> bool {
    unsafe {
        report_call(report_out, err_out, || {
            let path = read_str(
                FfiStr {
                    ptr: path,
                    len: path_len,
                },
                "path",
            )?;
            if path.is_empty() {
                return Err(FfiError::invalid("hawdb: path must not be empty"));
            }
            hawdb::probe_storage(Path::new(path))
                .map(|report| probe_report_json(&report))
                .map_err(|error| FfiError::open(&error))
        })
    }
}

/// Pure read-only pre-upgrade inspection built on [`hawdb_probe_storage`] (#2008).
///
/// Never creates directories, acquires leases, replays WAL, or mutates any file.
/// When `backup_dir` is non-NULL (and `backup_dir_len > 0`), also discovers and
/// validates the latest completed pre-upgrade backup under `backup_dir`.
///
/// # Safety
/// `path` and `backup_dir` must be readable for their respective lengths or
/// NULL; `report_out` and `err_out` must be NULL or writable [`HawdbBuffer`]
/// storage.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn hawdb_upgrade_status(
    path: *const c_char,
    path_len: usize,
    backup_dir: *const c_char,
    backup_dir_len: usize,
    report_out: *mut HawdbBuffer,
    err_out: *mut HawdbBuffer,
) -> bool {
    unsafe {
        report_call(report_out, err_out, || {
            let path = read_str(
                FfiStr {
                    ptr: path,
                    len: path_len,
                },
                "path",
            )?;
            if path.is_empty() {
                return Err(FfiError::invalid("hawdb: path must not be empty"));
            }
            let backup_dir = if backup_dir.is_null() && backup_dir_len == 0 {
                None
            } else {
                let value = read_str(
                    FfiStr {
                        ptr: backup_dir,
                        len: backup_dir_len,
                    },
                    "backup_dir",
                )?;
                if value.is_empty() {
                    return Err(FfiError::invalid("hawdb: backup_dir must not be empty"));
                }
                Some(Path::new(value))
            };
            Database::upgrade_status(Path::new(path), backup_dir)
                .map(|status| upgrade_status_json(&status))
                .map_err(|error| FfiError::open(&error))
        })
    }
}

/// Restore a verified pre-upgrade backup at `backup_path` into `dest_path` and
/// run a read-only scrub integrity verification on the restored directory (#2008).
///
/// # Safety
/// `backup_path` and `dest_path` must be readable for their respective lengths
/// or NULL; `report_out` and `err_out` must be NULL or writable [`HawdbBuffer`]
/// storage.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn hawdb_restore_upgrade_backup(
    backup_path: *const c_char,
    backup_len: usize,
    dest_path: *const c_char,
    dest_len: usize,
    report_out: *mut HawdbBuffer,
    err_out: *mut HawdbBuffer,
) -> bool {
    unsafe {
        report_call(report_out, err_out, || {
            let backup_path = read_str(
                FfiStr {
                    ptr: backup_path,
                    len: backup_len,
                },
                "backup_path",
            )?;
            if backup_path.is_empty() {
                return Err(FfiError::invalid("hawdb: backup_path must not be empty"));
            }
            let dest_path = read_str(
                FfiStr {
                    ptr: dest_path,
                    len: dest_len,
                },
                "dest_path",
            )?;
            if dest_path.is_empty() {
                return Err(FfiError::invalid("hawdb: dest_path must not be empty"));
            }
            hawdb_binding_zstd::install();
            Database::restore_upgrade_backup(Path::new(backup_path), Path::new(dest_path))
                .map(|meta| upgrade_backup_metadata_json(&meta))
                .map_err(|error| FfiError::open(&error))
        })
    }
}
