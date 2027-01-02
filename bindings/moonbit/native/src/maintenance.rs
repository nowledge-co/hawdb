// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

//! Open options, format versions, storage probing, logical dump export/import,
//! backup/restore, scrub, checkpoint, and Cypher EXPLAIN for the MoonBit
//! native adapter.

use std::num::NonZeroUsize;
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::path::{Path, PathBuf};

use hawdb::{
    BranchStorageProbe, Database, DiskCapacityPolicy, DurabilityPolicy, EmbeddedDeploymentProfile,
    HawDBEmbedded, HawDBEmbeddedOpenOptions, LogicalDumpExportReport, LogicalDumpImportReport,
    LogicalDumpVerifyReport, RecoveryMode, RuntimeGovernorConfig, StorageBackupReport,
    StorageCompatibility, StorageLayout, StorageProbe, StorageRestoreReport, StorageScrubReport,
};
use serde_json::{json, Value as Json};

use crate::wire::decode_bin_named_params;
use crate::{
    allocate_handle, engine_error, error_json, fail, input, owned_database, save_error,
    set_handle_db, take_database_for_call, to_tagged_moonbit_bytes, Failure, Handle,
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

pub(crate) fn runtime_governor_config_for_profile(
    profile: EmbeddedDeploymentProfile,
    explicit_payload_bytes: Option<usize>,
) -> Option<RuntimeGovernorConfig> {
    let bytes = explicit_payload_bytes?;
    let mut governor = match profile {
        EmbeddedDeploymentProfile::SharedHost => RuntimeGovernorConfig::shared_host(),
        EmbeddedDeploymentProfile::MobileEmbedded => RuntimeGovernorConfig::mobile_embedded(),
    };
    governor.result_budget_bytes = u64::try_from(bytes).unwrap_or(u64::MAX);
    Some(governor)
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
    let explicit_payload_bytes = optional_positive_usize(
        raw.max_read_result_payload_bytes,
        "max_read_result_payload_bytes",
    )?;
    if let Some(bytes) = explicit_payload_bytes {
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
    options.runtime_governor_config =
        runtime_governor_config_for_profile(options.deployment_profile, explicit_payload_bytes);
    Ok(options)
}

const OPEN_OPTION_KEYS: [&str; 11] = [
    "deployment_profile",
    "namespace_durability_anchor",
    "read_only",
    "durability",
    "max_read_result_rows",
    "max_read_intermediate_rows",
    "max_read_result_payload_bytes",
    "relational_monotonic_append_fast_path",
    "relational_only_v9_recovery",
    "release_mapped_pages_after_search",
    "disk_capacity_policy",
];

const DISK_CAPACITY_POLICY_KEYS: [&str; 4] = [
    "stop_percent",
    "warning_percent",
    "recovery_percent",
    "max_bytes",
];

fn json_bool_option(value: &Json, name: &str) -> Result<bool, Failure> {
    value.as_bool().ok_or_else(|| {
        fail(
            "invalid_argument",
            format!("hawdb: \"{name}\" must be a bool"),
        )
    })
}

fn json_usize_option(value: &Json, name: &str, expected: &str) -> Result<usize, Failure> {
    value
        .as_u64()
        .and_then(|v| usize::try_from(v).ok())
        .ok_or_else(|| {
            fail(
                "invalid_argument",
                format!("hawdb: \"{name}\" must be {expected}"),
            )
        })
}

fn json_required_u8_option(
    object: &serde_json::Map<String, Json>,
    name: &str,
) -> Result<u8, Failure> {
    object
        .get(name)
        .and_then(Json::as_u64)
        .and_then(|v| u8::try_from(v).ok())
        .ok_or_else(|| {
            fail(
                "invalid_argument",
                format!(
                    "hawdb: \"disk_capacity_policy.{name}\" must be an integer between 0 and 100"
                ),
            )
        })
}

pub(crate) fn parse_disk_capacity_policy_json(
    value: &Json,
) -> Result<Option<DiskCapacityPolicy>, Failure> {
    if value.is_null() {
        return Ok(None);
    }
    let object = value.as_object().ok_or_else(|| {
        fail(
            "invalid_argument",
            "hawdb: \"disk_capacity_policy\" must be a JSON object or null",
        )
    })?;
    if let Some(unknown) = object
        .keys()
        .find(|key| !DISK_CAPACITY_POLICY_KEYS.contains(&key.as_str()))
    {
        return Err(fail(
            "invalid_argument",
            format!(
                "hawdb: unknown disk_capacity_policy option \"{unknown}\"; supported options are {}",
                DISK_CAPACITY_POLICY_KEYS
                    .iter()
                    .map(|key| format!("\"{key}\""))
                    .collect::<Vec<_>>()
                    .join(", ")
            ),
        ));
    }
    let stop_percent = json_required_u8_option(object, "stop_percent")?;
    let warning_percent = json_required_u8_option(object, "warning_percent")?;
    let recovery_percent = json_required_u8_option(object, "recovery_percent")?;
    let max_bytes = match object.get("max_bytes") {
        None => None,
        Some(v) if v.is_null() => None,
        Some(Json::Number(n)) => Some(n.as_u64().ok_or_else(|| {
            fail(
                "invalid_argument",
                "hawdb: \"disk_capacity_policy.max_bytes\" must be a positive integer or null",
            )
        })?),
        Some(Json::String(s)) => Some(s.parse::<u64>().map_err(|_| {
            fail(
                "invalid_argument",
                "hawdb: \"disk_capacity_policy.max_bytes\" must be a positive integer or null",
            )
        })?),
        Some(_) => {
            return Err(fail(
                "invalid_argument",
                "hawdb: \"disk_capacity_policy.max_bytes\" must be a positive integer or null",
            ));
        }
    };
    DiskCapacityPolicy::new(stop_percent, warning_percent, recovery_percent, max_bytes)
        .map(Some)
        .map_err(|message| {
            fail(
                "invalid_argument",
                format!("hawdb: \"disk_capacity_policy\": {message}"),
            )
        })
}

pub(crate) fn build_open_options_from_json(
    path: PathBuf,
    options_json: &str,
) -> Result<HawDBEmbeddedOpenOptions, Failure> {
    let parsed: Json = serde_json::from_str(options_json).map_err(|e| {
        fail(
            "invalid_argument",
            format!("hawdb: invalid options JSON: {e}"),
        )
    })?;
    let object = parsed.as_object().ok_or_else(|| {
        fail(
            "invalid_argument",
            "hawdb: open options must be a JSON object",
        )
    })?;
    if let Some(unknown) = object
        .keys()
        .find(|key| !OPEN_OPTION_KEYS.contains(&key.as_str()))
    {
        return Err(fail(
            "invalid_argument",
            format!(
                "hawdb: unknown open option \"{unknown}\"; supported options are {}",
                OPEN_OPTION_KEYS
                    .iter()
                    .map(|key| format!("\"{key}\""))
                    .collect::<Vec<_>>()
                    .join(", ")
            ),
        ));
    }

    // Apply deployment_profile first so explicit sibling options always
    // override profile defaults regardless of JSON key order.
    let mut options = match object.get("deployment_profile") {
        None => HawDBEmbeddedOpenOptions::new(path),
        Some(value) => {
            let profile = match value.as_str() {
                Some("shared_host") => EmbeddedDeploymentProfile::SharedHost,
                Some("mobile_embedded") => EmbeddedDeploymentProfile::MobileEmbedded,
                _ => {
                    return Err(fail(
                        "invalid_argument",
                        "hawdb: \"deployment_profile\" must be \"shared_host\" or \"mobile_embedded\"",
                    ));
                }
            };
            HawDBEmbeddedOpenOptions::for_profile(path, profile)
        }
    };

    if let Some(value) = object.get("namespace_durability_anchor") {
        options.config.namespace_durability_anchor = if value.is_null() {
            None
        } else {
            let anchor = value
                .as_str()
                .filter(|anchor| !anchor.is_empty())
                .ok_or_else(|| {
                    fail(
                        "invalid_argument",
                        "hawdb: \"namespace_durability_anchor\" must be a non-empty string or null",
                    )
                })?;
            Some(PathBuf::from(anchor))
        };
    }

    if let Some(value) = object.get("read_only") {
        let read_only = json_bool_option(value, "read_only")?;
        options.config.read_only = read_only;
        if read_only {
            options.config.recovery_mode = RecoveryMode::Strict;
        }
    }

    if let Some(value) = object.get("durability") {
        options.durability = match value.as_str() {
            Some("sync_on_every_write") => DurabilityPolicy::SyncOnEveryWrite,
            Some("sync_on_checkpoint") => DurabilityPolicy::SyncOnCheckpoint,
            _ => {
                return Err(fail(
                    "invalid_argument",
                    "hawdb: \"durability\" must be \"sync_on_every_write\" or \"sync_on_checkpoint\"",
                ));
            }
        };
    }

    if let Some(value) = object.get("max_read_result_rows") {
        options.config.max_read_result_rows = if value.is_null() {
            None
        } else {
            Some(json_usize_option(
                value,
                "max_read_result_rows",
                "a non-negative integer or null",
            )?)
        };
    }

    if let Some(value) = object.get("max_read_intermediate_rows") {
        options.config.max_read_intermediate_rows = if value.is_null() {
            None
        } else {
            Some(json_usize_option(
                value,
                "max_read_intermediate_rows",
                "a non-negative integer or null",
            )?)
        };
    }

    let mut explicit_payload_bytes = None;
    if let Some(value) = object.get("max_read_result_payload_bytes")
        && !value.is_null()
    {
        let bytes = json_usize_option(
            value,
            "max_read_result_payload_bytes",
            "a positive integer or null",
        )?;
        let bytes = NonZeroUsize::new(bytes).ok_or_else(|| {
            fail(
                "invalid_argument",
                "hawdb: \"max_read_result_payload_bytes\" must be a positive integer",
            )
        })?;
        options.config.max_read_result_payload_bytes = Some(bytes.get());
        explicit_payload_bytes = Some(bytes.get());
    }

    if let Some(value) = object.get("relational_monotonic_append_fast_path") {
        options.config.relational_monotonic_append_fast_path =
            json_bool_option(value, "relational_monotonic_append_fast_path")?;
    }

    if let Some(value) = object.get("relational_only_v9_recovery") {
        let v9_recovery = json_bool_option(value, "relational_only_v9_recovery")?;
        options.config.relational_only_v9_recovery = v9_recovery;
        if v9_recovery {
            if !options.config.read_only {
                return Err(fail(
                    "invalid_argument",
                    "hawdb: relational_only_v9_recovery requires read_only = true",
                ));
            }
            options.config.recovery_mode = RecoveryMode::Strict;
        }
    }

    if let Some(value) = object.get("release_mapped_pages_after_search") {
        options.config.release_mapped_pages_after_search =
            json_bool_option(value, "release_mapped_pages_after_search")?;
    }

    if let Some(value) = object.get("disk_capacity_policy") {
        options.config.disk_capacity_policy = parse_disk_capacity_policy_json(value)?;
    }

    options.runtime_governor_config =
        runtime_governor_config_for_profile(options.deployment_profile, explicit_payload_bytes);
    Ok(options)
}

/// Stateless tagged byte envelope written directly into a raw MoonBit `Bytes`
/// allocation without an intermediate Rust `Vec` copy or zero-fill:
/// - `[1, payload...]` on success
/// - `[0, error_json...]` on failure
pub(crate) fn tagged_ok(payload: &[u8]) -> *mut u8 {
    to_tagged_moonbit_bytes(1, payload)
}

pub(crate) fn tagged_err(error: Failure) -> *mut u8 {
    let encoded = error_json(error);
    to_tagged_moonbit_bytes(0, encoded.as_bytes())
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

pub(crate) fn export_report_json(report: &LogicalDumpExportReport) -> Json {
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

pub(crate) fn import_report_json(report: &LogicalDumpImportReport) -> Json {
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

pub(crate) fn verify_report_json(report: &LogicalDumpVerifyReport) -> Json {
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
        let governor = options.runtime_governor_config;
        Ok(HawDBEmbedded::open_in_memory_with_runtime_governor_config(
            options.config,
            governor,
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
/// `path` and `options_json` must be readable for `path_len` / `options_len`
/// bytes. MoonBit borrows both for the duration of the call.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn moonbit_hawdb_open_with_options_json(
    path: *const u8,
    path_len: i32,
    options_json: *const u8,
    options_len: i32,
) -> *mut Handle {
    let handle = allocate_handle();
    if handle.is_null() {
        return handle;
    }
    let opened = catch_unwind(AssertUnwindSafe(|| {
        hawdb_binding_zstd::install();
        let path = unsafe { input(path, path_len, "path") }?;
        let raw_options = unsafe { input(options_json, options_len, "options_json") }?;
        let options = build_open_options_from_json(PathBuf::from(path), raw_options)?;
        HawDBEmbedded::open_with_options(options).map_err(|e| engine_error(&e))
    }));
    match opened {
        Ok(Ok(db)) => set_handle_db(handle, owned_database(db)),
        Ok(Err(err)) => save_error(handle, err),
        Err(_) => save_error(handle, fail("panic", "panic during open_with_options_json")),
    }
    handle
}

pub(crate) fn build_in_memory_open_options_from_json(
    options_json: &str,
) -> Result<HawDBEmbeddedOpenOptions, Failure> {
    let options = build_open_options_from_json(PathBuf::new(), options_json)?;
    if options.config.read_only || options.config.relational_only_v9_recovery {
        return Err(fail(
            "invalid_argument",
            "hawdb: in-memory database cannot be opened read_only or in v9 recovery mode",
        ));
    }
    if options.config.namespace_durability_anchor.is_some() {
        return Err(fail(
            "invalid_argument",
            "hawdb: namespace_durability_anchor requires a database path",
        ));
    }
    if options.deployment_profile != EmbeddedDeploymentProfile::SharedHost {
        return Err(fail(
            "invalid_argument",
            "hawdb: in-memory database only supports deployment_profile \"shared_host\"",
        ));
    }
    Ok(options)
}

/// # Safety
///
/// `options_json` must be readable for `options_len` bytes. MoonBit borrows it
/// for the duration of the call.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn moonbit_hawdb_open_in_memory_with_options_json(
    options_json: *const u8,
    options_len: i32,
) -> *mut Handle {
    let handle = allocate_handle();
    if handle.is_null() {
        return handle;
    }
    let opened = catch_unwind(AssertUnwindSafe(|| {
        hawdb_binding_zstd::install();
        let raw_options = unsafe { input(options_json, options_len, "options_json") }?;
        let options = build_in_memory_open_options_from_json(raw_options)?;
        let governor = options.runtime_governor_config;
        Ok(HawDBEmbedded::open_in_memory_with_runtime_governor_config(
            options.config,
            governor,
        ))
    }));
    match opened {
        Ok(Ok(db)) => set_handle_db(handle, owned_database(db)),
        Ok(Err(err)) => save_error(handle, err),
        Err(_) => save_error(
            handle,
            fail("panic", "panic during open_in_memory_with_options_json"),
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
