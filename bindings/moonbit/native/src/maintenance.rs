// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

//! Open options, format versions, storage probing, logical dump export/import,
//! backup/restore, scrub, checkpoint, and Cypher EXPLAIN for the MoonBit
//! native adapter.

use std::num::NonZeroUsize;
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::path::{Path, PathBuf};

use hawdb::{
    BranchStorageProbe, Database, DatabaseConfig, DurabilityPolicy, HawDBEmbedded,
    HawDBEmbeddedOpenOptions, LogicalDumpExportReport, LogicalDumpImportReport,
    LogicalDumpVerifyReport, RecoveryMode, RuntimeGovernorConfig, StorageBackupReport,
    StorageCompatibility, StorageLayout, StorageProbe, StorageRestoreReport, StorageScrubReport,
};
use serde_json::{json, Value as Json};

use crate::wire::decode_bin_named_params;
use crate::{
    allocate_handle, engine_error, error_json, fail, input, owned_database, save_error,
    set_handle_db, take_database_for_call, to_moonbit_bytes, Failure, Handle,
};

const OPT_FLAG_READ_ONLY: u32 = 1 << 0;
const OPT_FLAG_SYNC_ON_CHECKPOINT: u32 = 1 << 1;
const OPT_FLAG_MONOTONIC_APPEND_FAST_PATH: u32 = 1 << 2;
const OPT_FLAG_RELATIONAL_ONLY_V9_RECOVERY: u32 = 1 << 3;
const OPT_FLAG_RELEASE_MAPPED_PAGES_AFTER_SEARCH: u32 = 1 << 4;
const OPT_KNOWN_FLAGS: u32 = OPT_FLAG_READ_ONLY
    | OPT_FLAG_SYNC_ON_CHECKPOINT
    | OPT_FLAG_MONOTONIC_APPEND_FAST_PATH
    | OPT_FLAG_RELATIONAL_ONLY_V9_RECOVERY
    | OPT_FLAG_RELEASE_MAPPED_PAGES_AFTER_SEARCH;

/// Primitive scalar options passed directly across the MoonBit FFI boundary.
/// `i64::MIN` represents `None` for optional `Int32` ceilings so negative
/// caller values are rejected instead of colliding with the sentinel.
#[derive(Clone, Copy)]
pub(crate) struct RawOpenOptions {
    pub(crate) flags: u32,
    pub(crate) max_read_result_rows: i64,
    pub(crate) max_read_intermediate_rows: i64,
    pub(crate) max_read_result_payload_bytes: i64,
}

fn optional_non_negative_usize(value: i64, name: &str) -> Result<Option<usize>, Failure> {
    if value == i64::MIN {
        return Ok(None);
    }
    if value < 0 {
        return Err(fail(
            "invalid_argument",
            format!("hawdb: \"{name}\" must be a non-negative integer"),
        ));
    }
    usize::try_from(value).map(Some).map_err(|_| {
        fail(
            "invalid_argument",
            format!("hawdb: \"{name}\" out of range"),
        )
    })
}

fn optional_positive_usize(value: i64, name: &str) -> Result<Option<usize>, Failure> {
    if value == i64::MIN {
        return Ok(None);
    }
    let parsed = usize::try_from(value)
        .ok()
        .and_then(NonZeroUsize::new)
        .ok_or_else(|| {
            fail(
                "invalid_argument",
                format!("hawdb: \"{name}\" must be a positive integer"),
            )
        })?;
    Ok(Some(parsed.get()))
}

pub(crate) fn runtime_governor_config(config: &DatabaseConfig) -> RuntimeGovernorConfig {
    let mut governor = RuntimeGovernorConfig::shared_host();
    if let Some(bytes) = config.max_read_result_payload_bytes {
        governor.result_budget_bytes = u64::try_from(bytes).unwrap_or(u64::MAX);
    }
    governor
}

pub(crate) fn build_open_options(
    path: PathBuf,
    raw: RawOpenOptions,
) -> Result<HawDBEmbeddedOpenOptions, Failure> {
    if raw.flags & !OPT_KNOWN_FLAGS != 0 {
        return Err(fail("invalid_argument", "hawdb: unknown open option flag"));
    }
    let mut options = HawDBEmbeddedOpenOptions::new(path);
    let read_only = raw.flags & OPT_FLAG_READ_ONLY != 0;
    options.config.read_only = read_only;
    if read_only {
        options.config.recovery_mode = RecoveryMode::Strict;
    }
    options.durability = if raw.flags & OPT_FLAG_SYNC_ON_CHECKPOINT != 0 {
        DurabilityPolicy::SyncOnCheckpoint
    } else {
        DurabilityPolicy::SyncOnEveryWrite
    };
    if let Some(rows) =
        optional_non_negative_usize(raw.max_read_result_rows, "max_read_result_rows")?
    {
        options.config.max_read_result_rows = Some(rows);
    }
    if let Some(rows) =
        optional_non_negative_usize(raw.max_read_intermediate_rows, "max_read_intermediate_rows")?
    {
        options.config.max_read_intermediate_rows = Some(rows);
    }
    if let Some(bytes) = optional_positive_usize(
        raw.max_read_result_payload_bytes,
        "max_read_result_payload_bytes",
    )? {
        options.config.max_read_result_payload_bytes = Some(bytes);
    }
    options.config.relational_monotonic_append_fast_path =
        raw.flags & OPT_FLAG_MONOTONIC_APPEND_FAST_PATH != 0;
    options.config.release_mapped_pages_after_search =
        raw.flags & OPT_FLAG_RELEASE_MAPPED_PAGES_AFTER_SEARCH != 0;
    let v9_recovery = raw.flags & OPT_FLAG_RELATIONAL_ONLY_V9_RECOVERY != 0;
    options.config.relational_only_v9_recovery = v9_recovery;
    if v9_recovery {
        if !read_only {
            return Err(fail(
                "invalid_argument",
                "hawdb: relational_only_v9_recovery requires read_only = true",
            ));
        }
        options.config.recovery_mode = RecoveryMode::Strict;
    }
    options.runtime_governor_config = Some(runtime_governor_config(&options.config));
    Ok(options)
}

/// Stateless tagged byte envelope:
/// - `[1, payload...]` on success
/// - `[0, error_json...]` on failure
pub(crate) fn tagged_ok(payload: &[u8]) -> *mut u8 {
    let mut out = Vec::with_capacity(1 + payload.len());
    out.push(1);
    out.extend_from_slice(payload);
    to_moonbit_bytes(&out)
}

pub(crate) fn tagged_err(error: Failure) -> *mut u8 {
    let encoded = error_json(error);
    let bytes = encoded.as_bytes();
    let mut out = Vec::with_capacity(1 + bytes.len());
    out.push(0);
    out.extend_from_slice(bytes);
    to_moonbit_bytes(&out)
}

pub(crate) fn finish_tagged(
    result: std::thread::Result<Result<Vec<u8>, Failure>>,
    op: &str,
) -> *mut u8 {
    match result {
        Ok(Ok(bytes)) => tagged_ok(&bytes),
        Ok(Err(error)) => tagged_err(error),
        Err(_) => tagged_err(fail("panic", format!("panic during {op}"))),
    }
}

pub(crate) fn ensure_no_transaction(db: &HawDBEmbedded, op: &str) -> Result<(), Failure> {
    if db.transaction_active() {
        return Err(fail(
            "transaction_open",
            format!("hawdb: commit or roll back the open transaction before {op}"),
        ));
    }
    Ok(())
}

fn backup_report_json(report: &StorageBackupReport) -> Json {
    json!({
        "generation": report.generation,
        "checkpoint_commit_epoch": report.checkpoint_commit_epoch,
        "file_count": report.file_count,
        "total_bytes": report.total_bytes,
        "manifest_checksum": report.manifest_checksum,
    })
}

fn restore_report_json(report: &StorageRestoreReport) -> Json {
    json!({
        "generation": report.generation,
        "checkpoint_commit_epoch": report.checkpoint_commit_epoch,
        "file_count": report.file_count,
        "total_bytes": report.total_bytes,
        "manifest_checksum": report.manifest_checksum,
    })
}

fn scrub_report_json(report: &StorageScrubReport) -> Json {
    json!({
        "generation": report.generation,
        "checked_file_count": report.checked_file_count,
        "checked_bytes": report.checked_bytes,
        "sha256_verified_file_count": report.sha256_verified_file_count,
        "wal_record_count": report.wal_record_count,
        "wal_bytes": report.wal_bytes,
    })
}

fn export_report_json(report: &LogicalDumpExportReport) -> Json {
    json!({
        "dump_format_version": report.dump_format_version,
        "persistent_format_version": report.persistent_format_version,
        "hawdb_version": report.hawdb_version,
        "branch": report.branch,
        "commit_epoch": report.commit_epoch,
        "table_count": report.table_count,
        "table_row_count": report.table_row_count,
        "node_count": report.node_count,
        "relationship_count": report.relationship_count,
        "file_count": report.file_count,
        "total_bytes": report.total_bytes,
        "manifest_sha256": report.manifest_sha256,
    })
}

fn import_report_json(report: &LogicalDumpImportReport) -> Json {
    json!({
        "dump_format_version": report.dump_format_version,
        "source_hawdb_version": report.source_hawdb_version,
        "source_persistent_format_version": report.source_persistent_format_version,
        "persistent_format_version": report.persistent_format_version,
        "table_count": report.table_count,
        "table_row_count": report.table_row_count,
        "node_count": report.node_count,
        "relationship_count": report.relationship_count,
        "file_count": report.file_count,
        "total_bytes": report.total_bytes,
        "manifest_sha256": report.manifest_sha256,
    })
}

fn verify_report_json(report: &LogicalDumpVerifyReport) -> Json {
    json!({
        "dump_format_version": report.dump_format_version,
        "source_hawdb_version": report.source_hawdb_version,
        "source_persistent_format_version": report.source_persistent_format_version,
        "branch": report.branch,
        "commit_epoch": report.commit_epoch,
        "table_count": report.table_count,
        "table_row_count": report.table_row_count,
        "node_count": report.node_count,
        "relationship_count": report.relationship_count,
        "file_count": report.file_count,
        "total_bytes": report.total_bytes,
        "manifest_sha256": report.manifest_sha256,
    })
}

fn storage_layout_str(layout: StorageLayout) -> &'static str {
    match layout {
        StorageLayout::Missing => "missing",
        StorageLayout::Legacy => "legacy",
        StorageLayout::BranchProject => "branch_project",
    }
}

fn storage_compatibility_json(compatibility: StorageCompatibility) -> Json {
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

fn branch_probe_json(branch: &BranchStorageProbe) -> Json {
    json!({
        "id": branch.id.to_string(),
        "name": branch.name,
        "is_main": branch.is_main,
        "manifest_revision": branch.manifest_revision,
        "compatibility": storage_compatibility_json(branch.compatibility),
    })
}

fn probe_report_json(report: &StorageProbe) -> Json {
    json!({
        "layout": storage_layout_str(report.layout),
        "manifest_revision": report.manifest_revision,
        "compatibility": storage_compatibility_json(report.compatibility),
        "branches": report.branches.iter().map(branch_probe_json).collect::<Vec<_>>(),
    })
}

#[unsafe(no_mangle)]
pub extern "C" fn moonbit_hawdb_format_version() -> u32 {
    hawdb::persistent_format_version()
}

#[unsafe(no_mangle)]
pub extern "C" fn moonbit_hawdb_dump_format_version() -> u32 {
    u32::from(hawdb::LOGICAL_DUMP_FORMAT_VERSION)
}

/// # Safety
///
/// `path` must be readable for `path_len` bytes. MoonBit borrows it for the
/// duration of the call.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn moonbit_hawdb_open_with_options(
    path: *const u8,
    path_len: i32,
    flags: u32,
    max_read_result_rows: i64,
    max_read_intermediate_rows: i64,
    max_read_result_payload_bytes: i64,
) -> *mut Handle {
    let handle = allocate_handle();
    if handle.is_null() {
        return handle;
    }
    let opened = catch_unwind(AssertUnwindSafe(|| {
        hawdb_binding_zstd::install();
        let path = unsafe { input(path, path_len, "path") }?;
        let options = build_open_options(
            PathBuf::from(path),
            RawOpenOptions {
                flags,
                max_read_result_rows,
                max_read_intermediate_rows,
                max_read_result_payload_bytes,
            },
        )?;
        HawDBEmbedded::open_with_options(options).map_err(|e| engine_error(&e))
    }));
    match opened {
        Ok(Ok(db)) => set_handle_db(handle, owned_database(db)),
        Ok(Err(err)) => save_error(handle, err),
        Err(_) => save_error(handle, fail("panic", "panic during open_with_options")),
    }
    handle
}

#[unsafe(no_mangle)]
pub extern "C" fn moonbit_hawdb_open_in_memory_with_options(
    flags: u32,
    max_read_result_rows: i64,
    max_read_intermediate_rows: i64,
    max_read_result_payload_bytes: i64,
) -> *mut Handle {
    let handle = allocate_handle();
    if handle.is_null() {
        return handle;
    }
    let opened = catch_unwind(AssertUnwindSafe(|| {
        hawdb_binding_zstd::install();
        let options = build_open_options(
            PathBuf::new(),
            RawOpenOptions {
                flags,
                max_read_result_rows,
                max_read_intermediate_rows,
                max_read_result_payload_bytes,
            },
        )?;
        if options.config.read_only || options.config.relational_only_v9_recovery {
            return Err(fail(
                "invalid_argument",
                "hawdb: in-memory database cannot be opened read_only or in v9 recovery mode",
            ));
        }
        let governor = runtime_governor_config(&options.config);
        Ok(HawDBEmbedded::open_in_memory_with_runtime_governor_config(
            options.config,
            Some(governor),
        ))
    }));
    match opened {
        Ok(Ok(db)) => set_handle_db(handle, owned_database(db)),
        Ok(Err(err)) => save_error(handle, err),
        Err(_) => save_error(
            handle,
            fail("panic", "panic during open_in_memory_with_options"),
        ),
    }
    handle
}

/// # Safety
///
/// `path` must be readable for `path_len` bytes.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn moonbit_hawdb_probe_storage(path: *const u8, path_len: i32) -> *mut u8 {
    let result = catch_unwind(AssertUnwindSafe(|| {
        let path = unsafe { input(path, path_len, "path") }?;
        if path.is_empty() {
            return Err(fail("invalid_argument", "hawdb: path must not be empty"));
        }
        let report = hawdb::probe_storage(Path::new(path)).map_err(|e| engine_error(&e))?;
        serde_json::to_vec(&probe_report_json(&report))
            .map_err(|e| fail("execution", e.to_string()))
    }));
    finish_tagged(result, "probe_storage")
}

/// # Safety
///
/// `handle` must be null or a live database handle from this adapter.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn moonbit_hawdb_checkpoint(handle: *mut Handle) -> *mut u8 {
    let Some(db) = take_database_for_call(handle) else {
        return tagged_err(fail("closed", "database is closed"));
    };
    let result = catch_unwind(AssertUnwindSafe(|| {
        db.with_engine(|engine| {
            ensure_no_transaction(&engine.db, "checkpoint")?;
            engine
                .db
                .database_mut()
                .checkpoint()
                .map_err(|e| engine_error(&e))?;
            Ok(Vec::new())
        })
    }));
    if let Ok(Err(ref err)) = result {
        save_error(handle, err.clone());
    }
    finish_tagged(result, "checkpoint")
}

/// # Safety
///
/// `handle` must be null or a live database handle from this adapter.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn moonbit_hawdb_settle_pending_schema_checkpoints(
    handle: *mut Handle,
) -> *mut u8 {
    let Some(db) = take_database_for_call(handle) else {
        return tagged_err(fail("closed", "database is closed"));
    };
    let result = catch_unwind(AssertUnwindSafe(|| {
        db.with_engine(|engine| {
            ensure_no_transaction(&engine.db, "settle_pending_schema_checkpoints")?;
            let settled = engine
                .db
                .database_mut()
                .settle_pending_schema_checkpoints()
                .map_err(|e| engine_error(&e))?;
            Ok(vec![u8::from(settled)])
        })
    }));
    if let Ok(Err(ref err)) = result {
        save_error(handle, err.clone());
    }
    finish_tagged(result, "settle_pending_schema_checkpoints")
}

/// # Safety
///
/// `handle` must be null or a live database handle, and `dest_path` readable
/// for `dest_len` bytes.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn moonbit_hawdb_backup(
    handle: *mut Handle,
    dest_path: *const u8,
    dest_len: i32,
) -> *mut u8 {
    let Some(db) = take_database_for_call(handle) else {
        return tagged_err(fail("closed", "database is closed"));
    };
    let result = catch_unwind(AssertUnwindSafe(|| {
        let dest = unsafe { input(dest_path, dest_len, "dest_path") }?;
        db.with_engine(|engine| {
            ensure_no_transaction(&engine.db, "backup")?;
            let report = engine
                .db
                .database_mut()
                .backup_to(Path::new(dest))
                .map_err(|e| engine_error(&e))?;
            serde_json::to_vec(&backup_report_json(&report))
                .map_err(|e| fail("execution", e.to_string()))
        })
    }));
    if let Ok(Err(ref err)) = result {
        save_error(handle, err.clone());
    }
    finish_tagged(result, "backup")
}

/// # Safety
///
/// `src_path` and `dest_path` must be readable for their lengths.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn moonbit_hawdb_restore(
    src_path: *const u8,
    src_len: i32,
    dest_path: *const u8,
    dest_len: i32,
) -> *mut u8 {
    let result = catch_unwind(AssertUnwindSafe(|| {
        hawdb_binding_zstd::install();
        let src = unsafe { input(src_path, src_len, "src_path") }?;
        let dest = unsafe { input(dest_path, dest_len, "dest_path") }?;
        let report = Database::restore_backup(Path::new(src), Path::new(dest))
            .map_err(|e| engine_error(&e))?;
        serde_json::to_vec(&restore_report_json(&report))
            .map_err(|e| fail("execution", e.to_string()))
    }));
    finish_tagged(result, "restore")
}

/// # Safety
///
/// `handle` must be null or a live database handle from this adapter.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn moonbit_hawdb_scrub(handle: *mut Handle) -> *mut u8 {
    let Some(db) = take_database_for_call(handle) else {
        return tagged_err(fail("closed", "database is closed"));
    };
    let result = catch_unwind(AssertUnwindSafe(|| {
        db.with_engine(|engine| {
            ensure_no_transaction(&engine.db, "scrub")?;
            let report = engine
                .db
                .database_mut()
                .scrub_storage()
                .map_err(|e| engine_error(&e))?;
            serde_json::to_vec(&scrub_report_json(&report))
                .map_err(|e| fail("execution", e.to_string()))
        })
    }));
    if let Ok(Err(ref err)) = result {
        save_error(handle, err.clone());
    }
    finish_tagged(result, "scrub")
}

/// # Safety
///
/// `handle` must be null or a live database handle, and `dest_path` readable
/// for `dest_len` bytes.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn moonbit_hawdb_export_dump(
    handle: *mut Handle,
    dest_path: *const u8,
    dest_len: i32,
) -> *mut u8 {
    let Some(db) = take_database_for_call(handle) else {
        return tagged_err(fail("closed", "database is closed"));
    };
    let result = catch_unwind(AssertUnwindSafe(|| {
        let dest = unsafe { input(dest_path, dest_len, "dest_path") }?;
        db.with_engine(|engine| {
            ensure_no_transaction(&engine.db, "export")?;
            let report = engine
                .db
                .export_logical_dump(dest)
                .map_err(|e| engine_error(&e))?;
            serde_json::to_vec(&export_report_json(&report))
                .map_err(|e| fail("execution", e.to_string()))
        })
    }));
    if let Ok(Err(ref err)) = result {
        save_error(handle, err.clone());
    }
    finish_tagged(result, "export_logical_dump")
}

/// # Safety
///
/// `src_path` and `dest_path` must be readable for their lengths.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn moonbit_hawdb_import_dump(
    src_path: *const u8,
    src_len: i32,
    dest_path: *const u8,
    dest_len: i32,
) -> *mut u8 {
    let result = catch_unwind(AssertUnwindSafe(|| {
        hawdb_binding_zstd::install();
        let src = unsafe { input(src_path, src_len, "src_path") }?;
        let dest = unsafe { input(dest_path, dest_len, "dest_path") }?;
        let report = HawDBEmbedded::import_logical_dump(src, dest).map_err(|e| engine_error(&e))?;
        serde_json::to_vec(&import_report_json(&report))
            .map_err(|e| fail("execution", e.to_string()))
    }));
    finish_tagged(result, "import_logical_dump")
}

/// # Safety
///
/// `path` must be readable for `path_len` bytes.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn moonbit_hawdb_verify_dump(path: *const u8, path_len: i32) -> *mut u8 {
    let result = catch_unwind(AssertUnwindSafe(|| {
        let path = unsafe { input(path, path_len, "path") }?;
        let report = hawdb::verify_logical_dump(path).map_err(|e| engine_error(&e))?;
        serde_json::to_vec(&verify_report_json(&report))
            .map_err(|e| fail("execution", e.to_string()))
    }));
    finish_tagged(result, "verify_logical_dump")
}

/// # Safety
///
/// `dest_path` must be readable for `dest_len` bytes.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn moonbit_hawdb_confirm_dump_publication(
    dest_path: *const u8,
    dest_len: i32,
) -> *mut u8 {
    let result = catch_unwind(AssertUnwindSafe(|| {
        let dest = unsafe { input(dest_path, dest_len, "dest_path") }?;
        hawdb::confirm_logical_dump_publication(dest).map_err(|e| engine_error(&e))?;
        Ok(Vec::new())
    }));
    finish_tagged(result, "confirm_logical_dump_publication")
}

/// # Safety
///
/// `handle` must be null or a live database handle, and `statement` / `params`
/// must be readable for their lengths.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn moonbit_hawdb_explain(
    handle: *mut Handle,
    statement: *const u8,
    statement_len: i32,
    params: *const u8,
    params_len: i32,
) -> *mut u8 {
    let Some(db) = take_database_for_call(handle) else {
        return tagged_err(fail("closed", "database is closed"));
    };
    let result = catch_unwind(AssertUnwindSafe(|| {
        let cypher = unsafe { input(statement, statement_len, "statement") }?;
        let raw_params = unsafe { crate::input_bytes(params, params_len, "params") }?;
        let named = decode_bin_named_params(raw_params)?;
        db.with_engine(|engine| {
            ensure_no_transaction(&engine.db, "explain")?;
            let plan = engine
                .db
                .database()
                .explain_query_with_params(cypher, &named)
                .map_err(|e| engine_error(&e))?;
            Ok(plan.physical_plan.explain(0).into_bytes())
        })
    }));
    if let Ok(Err(ref err)) = result {
        save_error(handle, err.clone());
    }
    finish_tagged(result, "explain")
}
