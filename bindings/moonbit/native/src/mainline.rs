// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

//! Mainline Rust API bindings for the MoonBit native adapter, designed for
//! near-zero FFI friction:
//! - Scalar/struct queries (`is_in_memory`, `deployment_profile`,
//!   `commit_epoch`, `graph_change_commit_epoch`, `refresh_runtime_resources`,
//!   `disk_capacity_policy`, `set_disk_capacity_policy`,
//!   `disk_capacity_snapshot`) pass primitives and flat `u64` buffers directly
//!   across the C ABI with zero JSON serialization and zero heap allocation.
//! - Branch selectors (`describe_branch`, `delete_branch`) pass `(kind, utf8)`
//!   directly without JSON input encoding.
//! - `export_logical_dump_archive` writes the archive into a single raw
//!   MoonBit `Bytes` allocation (`moonbit_make_bytes_raw`) with one `memcpy`
//!   and delivers the small report JSON via `#borrow Ref[Bytes]`.
//! - `explain_analyze`, `write_slow_query_log_jsonl`, `list_branches`,
//!   `create_branch`, `verify_logical_dump_archive`, and
//!   `import_logical_dump_with_schema_migrations`.

use std::panic::{catch_unwind, AssertUnwindSafe};
use std::path::Path;

use hawdb::{
    BranchCreateRequest, BranchInfo, BranchLifecycleState, BranchSelector, Database,
    DiskCapacityPolicy, DiskCapacitySnapshot, DiskCapacityState, EmbeddedDeploymentProfile,
    HawDBError, LogicalDumpOptions, Uuid,
};
use serde_json::{json, Value as Json};

use crate::maintenance::{
    ensure_no_transaction, export_report_json, finish_tagged, import_report_json, tagged_err,
    verify_report_json,
};
use crate::schema::decode_registries;
use crate::wire::decode_bin_named_params;
use crate::{
    engine_error, fail, input, input_bytes, save_error, take_database_for_call, to_moonbit_bytes,
    write_moonbit_bytes_ref, Failure, Handle,
};

const SELECTOR_NAME: i32 = 0;
const SELECTOR_ID: i32 = 1;

fn disk_capacity_state_code(state: DiskCapacityState) -> u64 {
    match state {
        DiskCapacityState::Unknown => 0,
        DiskCapacityState::Healthy => 1,
        DiskCapacityState::Low => 2,
        DiskCapacityState::Stopped => 3,
    }
}

fn deployment_profile_code(profile: EmbeddedDeploymentProfile) -> i32 {
    match profile {
        EmbeddedDeploymentProfile::SharedHost => 0,
        EmbeddedDeploymentProfile::MobileEmbedded => 1,
    }
}

fn branch_state_str(state: BranchLifecycleState) -> &'static str {
    match state {
        BranchLifecycleState::Creating => "creating",
        BranchLifecycleState::Ready => "ready",
        BranchLifecycleState::Deleting => "deleting",
        BranchLifecycleState::Deleted => "deleted",
    }
}

fn branch_info_json(info: &BranchInfo) -> Json {
    json!({
        "id": info.id.to_string(),
        "name": info.name,
        "parent_id": info.parent_id.map(|id| id.to_string()),
        "source_commit_epoch": info.source_commit_epoch,
        "metadata_revision": info.metadata_revision,
        "state": branch_state_str(info.state),
        "owner": info.owner,
    })
}

fn decode_scalar_branch_selector(kind: i32, raw: &str) -> Result<BranchSelector, Failure> {
    match kind {
        SELECTOR_NAME => {
            if raw.is_empty() {
                return Err(fail(
                    "invalid_argument",
                    "hawdb: branch name must not be empty",
                ));
            }
            Ok(BranchSelector::Name(raw.to_owned()))
        }
        SELECTOR_ID => {
            let id = Uuid::parse_str(raw).map_err(|_| {
                fail(
                    "invalid_argument",
                    format!("hawdb: invalid branch UUID: {raw}"),
                )
            })?;
            Ok(BranchSelector::Id(id))
        }
        other => Err(fail(
            "invalid_argument",
            format!("hawdb: unknown branch selector kind: {other}"),
        )),
    }
}

fn write_policy_slots(out: &mut [u64; 6], policy: Option<DiskCapacityPolicy>) {
    match policy {
        None => *out = [0; 6],
        Some(p) => {
            out[0] = 1;
            out[1] = u64::from(p.stop_percent());
            out[2] = u64::from(p.warning_percent());
            out[3] = u64::from(p.recovery_percent());
            match p.max_bytes() {
                Some(max_bytes) => {
                    out[4] = 1;
                    out[5] = max_bytes;
                }
                None => {
                    out[4] = 0;
                    out[5] = 0;
                }
            }
        }
    }
}

fn write_snapshot_slots(out: &mut [u64; 10], snapshot: Option<DiskCapacitySnapshot>) {
    match snapshot {
        None => *out = [0; 10],
        Some(snap) => {
            out[0] = 1;
            out[1] = disk_capacity_state_code(snap.state);
            out[2] = u64::from(snap.observation_known);
            match snap.available_bytes {
                Some(bytes) => {
                    out[3] = 1;
                    out[4] = bytes;
                }
                None => {
                    out[3] = 0;
                    out[4] = 0;
                }
            }
            match snap.total_bytes {
                Some(bytes) => {
                    out[5] = 1;
                    out[6] = bytes;
                }
                None => {
                    out[5] = 0;
                    out[6] = 0;
                }
            }
            out[7] = snap.thresholds.stop_bytes;
            out[8] = snap.thresholds.warning_bytes;
            out[9] = snap.thresholds.recovery_bytes;
        }
    }
}

fn build_scalar_disk_capacity_policy(
    has_policy: i32,
    stop_percent: i32,
    warning_percent: i32,
    recovery_percent: i32,
    has_max_bytes: i32,
    max_bytes: u64,
) -> Result<Option<DiskCapacityPolicy>, Failure> {
    if has_policy == 0 {
        return Ok(None);
    }
    let stop = u8::try_from(stop_percent).map_err(|_| {
        fail(
            "invalid_argument",
            "hawdb: \"disk_capacity_policy.stop_percent\" must be between 0 and 100",
        )
    })?;
    let warning = u8::try_from(warning_percent).map_err(|_| {
        fail(
            "invalid_argument",
            "hawdb: \"disk_capacity_policy.warning_percent\" must be between 0 and 100",
        )
    })?;
    let recovery = u8::try_from(recovery_percent).map_err(|_| {
        fail(
            "invalid_argument",
            "hawdb: \"disk_capacity_policy.recovery_percent\" must be between 0 and 100",
        )
    })?;
    let cap = if has_max_bytes != 0 {
        Some(max_bytes)
    } else {
        None
    };
    DiskCapacityPolicy::new(stop, warning, recovery, cap)
        .map(Some)
        .map_err(|message| {
            fail(
                "invalid_argument",
                format!("hawdb: \"disk_capacity_policy\": {message}"),
            )
        })
}

/// Returns `0` (false), `1` (true), or `-1` on error (error saved on handle).
///
/// # Safety
///
/// `handle` must be null or a live database handle from this adapter.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn moonbit_hawdb_is_in_memory(handle: *mut Handle) -> i32 {
    let Some(db) = take_database_for_call(handle) else {
        save_error(handle, fail("closed", "database is closed"));
        return -1;
    };
    let result = catch_unwind(AssertUnwindSafe(|| {
        db.with_engine(|engine| Ok(i32::from(engine.db.is_in_memory())))
    }));
    match result {
        Ok(Ok(val)) => val,
        Ok(Err(err)) => {
            save_error(handle, err);
            -1
        }
        Err(_) => {
            save_error(handle, fail("panic", "panic during is_in_memory"));
            -1
        }
    }
}

/// Returns `0` (`SharedHost`), `1` (`MobileEmbedded`), or `-1` on error.
///
/// # Safety
///
/// `handle` must be null or a live database handle from this adapter.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn moonbit_hawdb_deployment_profile(handle: *mut Handle) -> i32 {
    let Some(db) = take_database_for_call(handle) else {
        save_error(handle, fail("closed", "database is closed"));
        return -1;
    };
    let result = catch_unwind(AssertUnwindSafe(|| {
        db.with_engine(|engine| Ok(deployment_profile_code(engine.db.deployment_profile())))
    }));
    match result {
        Ok(Ok(code)) => code,
        Ok(Err(err)) => {
            save_error(handle, err);
            -1
        }
        Err(_) => {
            save_error(handle, fail("panic", "panic during deployment_profile"));
            -1
        }
    }
}

/// Returns `0` (unchanged), `1` (changed), or `-1` on error.
///
/// # Safety
///
/// `handle` must be null or a live database handle from this adapter.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn moonbit_hawdb_refresh_runtime_resources(handle: *mut Handle) -> i32 {
    let Some(db) = take_database_for_call(handle) else {
        save_error(handle, fail("closed", "database is closed"));
        return -1;
    };
    let result = catch_unwind(AssertUnwindSafe(|| {
        db.with_engine(|engine| Ok(i32::from(engine.db.refresh_runtime_resources())))
    }));
    match result {
        Ok(Ok(changed)) => changed,
        Ok(Err(err)) => {
            save_error(handle, err);
            -1
        }
        Err(_) => {
            save_error(
                handle,
                fail("panic", "panic during refresh_runtime_resources"),
            );
            -1
        }
    }
}

/// Writes commit epoch to `*out_epoch` and returns `1` on success, `0` on error.
///
/// # Safety
///
/// `handle` must be null or a live database handle; `out_epoch` must point to
/// writable `u64` storage.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn moonbit_hawdb_commit_epoch(
    handle: *mut Handle,
    out_epoch: *mut u64,
) -> i32 {
    let Some(db) = take_database_for_call(handle) else {
        save_error(handle, fail("closed", "database is closed"));
        return 0;
    };
    if out_epoch.is_null() {
        save_error(handle, fail("invalid_argument", "out_epoch is null"));
        return 0;
    }
    let result = catch_unwind(AssertUnwindSafe(|| {
        db.with_engine(|engine| {
            engine
                .db
                .database()
                .commit_epoch()
                .map_err(|e| engine_error(&e))
        })
    }));
    match result {
        Ok(Ok(epoch)) => {
            unsafe { *out_epoch = epoch };
            1
        }
        Ok(Err(err)) => {
            save_error(handle, err);
            0
        }
        Err(_) => {
            save_error(handle, fail("panic", "panic during commit_epoch"));
            0
        }
    }
}

/// Writes graph-change commit epoch to `*out_epoch` and returns `1` on success,
/// `0` on error.
///
/// # Safety
///
/// `handle` must be null or a live database handle; `out_epoch` must point to
/// writable `u64` storage.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn moonbit_hawdb_graph_change_commit_epoch(
    handle: *mut Handle,
    out_epoch: *mut u64,
) -> i32 {
    let Some(db) = take_database_for_call(handle) else {
        save_error(handle, fail("closed", "database is closed"));
        return 0;
    };
    if out_epoch.is_null() {
        save_error(handle, fail("invalid_argument", "out_epoch is null"));
        return 0;
    }
    let result = catch_unwind(AssertUnwindSafe(|| {
        db.with_engine(|engine| {
            engine
                .db
                .database()
                .graph_change_commit_epoch()
                .map_err(|e| engine_error(&e))
        })
    }));
    match result {
        Ok(Ok(epoch)) => {
            unsafe { *out_epoch = epoch };
            1
        }
        Ok(Err(err)) => {
            save_error(handle, err);
            0
        }
        Err(_) => {
            save_error(
                handle,
                fail("panic", "panic during graph_change_commit_epoch"),
            );
            0
        }
    }
}

/// Writes `[has_policy, stop, warning, recovery, has_max_bytes, max_bytes]`
/// into `out_slots` (6 `u64` elements) and returns `1` on success, `0` on error.
///
/// # Safety
///
/// `handle` must be null or a live database handle; `out_slots` must point to
/// at least 6 writable `u64` elements.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn moonbit_hawdb_disk_capacity_policy(
    handle: *mut Handle,
    out_slots: *mut u64,
) -> i32 {
    let Some(db) = take_database_for_call(handle) else {
        save_error(handle, fail("closed", "database is closed"));
        return 0;
    };
    if out_slots.is_null() {
        save_error(handle, fail("invalid_argument", "out_slots is null"));
        return 0;
    }
    let result = catch_unwind(AssertUnwindSafe(|| {
        db.with_engine(|engine| Ok(engine.db.database().disk_capacity_policy()))
    }));
    match result {
        Ok(Ok(policy)) => {
            let mut slots = [0u64; 6];
            write_policy_slots(&mut slots, policy);
            unsafe { std::ptr::copy_nonoverlapping(slots.as_ptr(), out_slots, 6) };
            1
        }
        Ok(Err(err)) => {
            save_error(handle, err);
            0
        }
        Err(_) => {
            save_error(handle, fail("panic", "panic during disk_capacity_policy"));
            0
        }
    }
}

/// Configures, updates, or clears (`has_policy == 0`) the runtime disk capacity
/// policy directly from register scalars. Returns `1` on success, `0` on error.
///
/// # Safety
///
/// `handle` must be null or a live database handle from this adapter.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn moonbit_hawdb_set_disk_capacity_policy(
    handle: *mut Handle,
    has_policy: i32,
    stop_percent: i32,
    warning_percent: i32,
    recovery_percent: i32,
    has_max_bytes: i32,
    max_bytes: u64,
) -> i32 {
    let Some(db) = take_database_for_call(handle) else {
        save_error(handle, fail("closed", "database is closed"));
        return 0;
    };
    let result = catch_unwind(AssertUnwindSafe(|| {
        let policy = build_scalar_disk_capacity_policy(
            has_policy,
            stop_percent,
            warning_percent,
            recovery_percent,
            has_max_bytes,
            max_bytes,
        )?;
        db.with_engine(|engine| {
            ensure_no_transaction(&engine.db, "set_disk_capacity_policy")?;
            engine
                .db
                .database_mut()
                .set_disk_capacity_policy(policy)
                .map_err(|e| engine_error(&e))
        })
    }));
    match result {
        Ok(Ok(())) => 1,
        Ok(Err(err)) => {
            save_error(handle, err);
            0
        }
        Err(_) => {
            save_error(
                handle,
                fail("panic", "panic during set_disk_capacity_policy"),
            );
            0
        }
    }
}

/// Writes `[has_snap, state, obs_known, has_avail, avail, has_total, total,
/// stop_bytes, warning_bytes, recovery_bytes]` into `out_slots` (10 `u64`
/// elements) and returns `1` on success, `0` on error.
///
/// # Safety
///
/// `handle` must be null or a live database handle; `out_slots` must point to
/// at least 10 writable `u64` elements.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn moonbit_hawdb_disk_capacity_snapshot(
    handle: *mut Handle,
    out_slots: *mut u64,
) -> i32 {
    let Some(db) = take_database_for_call(handle) else {
        save_error(handle, fail("closed", "database is closed"));
        return 0;
    };
    if out_slots.is_null() {
        save_error(handle, fail("invalid_argument", "out_slots is null"));
        return 0;
    }
    let result = catch_unwind(AssertUnwindSafe(|| {
        db.with_engine(|engine| {
            engine
                .db
                .database()
                .disk_capacity_snapshot()
                .map_err(|e| engine_error(&e))
        })
    }));
    match result {
        Ok(Ok(snapshot)) => {
            let mut slots = [0u64; 10];
            write_snapshot_slots(&mut slots, snapshot);
            unsafe { std::ptr::copy_nonoverlapping(slots.as_ptr(), out_slots, 10) };
            1
        }
        Ok(Err(err)) => {
            save_error(handle, err);
            0
        }
        Err(_) => {
            save_error(handle, fail("panic", "panic during disk_capacity_snapshot"));
            0
        }
    }
}

/// # Safety
///
/// `handle` must be null or a live database handle, and `path` must be readable
/// for `path_len` bytes.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn moonbit_hawdb_write_slow_query_log_jsonl(
    handle: *mut Handle,
    path: *const u8,
    path_len: i32,
) -> i32 {
    let Some(db) = take_database_for_call(handle) else {
        save_error(handle, fail("closed", "database is closed"));
        return 0;
    };
    let result = catch_unwind(AssertUnwindSafe(|| {
        let path = unsafe { input(path, path_len, "path") }?;
        if path.is_empty() {
            return Err(fail("invalid_argument", "hawdb: path must not be empty"));
        }
        db.with_engine(|engine| {
            engine
                .db
                .write_slow_query_log_jsonl(Path::new(path))
                .map_err(|e| engine_error(&e))
        })
    }));
    match result {
        Ok(Ok(())) => 1,
        Ok(Err(err)) => {
            save_error(handle, err);
            0
        }
        Err(_) => {
            save_error(
                handle,
                fail("panic", "panic during write_slow_query_log_jsonl"),
            );
            0
        }
    }
}

fn closed_tagged_err(handle: *mut Handle) -> *mut u8 {
    let err = fail("closed", "database is closed");
    save_error(handle, err.clone());
    tagged_err(err)
}

fn validate_archive_export_lengths(archive_len: usize, report_len: usize) -> Result<(), Failure> {
    if i32::try_from(archive_len).is_err() {
        return Err(fail(
            "execution",
            "hawdb: logical dump archive exceeds MoonBit Bytes i32 length limit",
        ));
    }
    if report_len == 0 || i32::try_from(report_len).is_err() {
        return Err(fail(
            "execution",
            "hawdb: logical dump archive report exceeds MoonBit Bytes i32 length limit",
        ));
    }
    Ok(())
}

/// # Safety
///
/// `handle` must be null or a live database handle, and `statement` / `params`
/// must be readable for their lengths.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn moonbit_hawdb_explain_analyze(
    handle: *mut Handle,
    statement: *const u8,
    statement_len: i32,
    params: *const u8,
    params_len: i32,
) -> *mut u8 {
    let Some(db) = take_database_for_call(handle) else {
        return closed_tagged_err(handle);
    };
    let result = catch_unwind(AssertUnwindSafe(|| {
        let cypher = unsafe { input(statement, statement_len, "statement") }?;
        let raw_params = unsafe { input_bytes(params, params_len, "params") }?;
        let named = decode_bin_named_params(raw_params)?;
        db.with_engine(|engine| {
            ensure_no_transaction(&engine.db, "explain_analyze")?;
            let analyzed = engine
                .db
                .database_mut()
                .explain_analyze_query_with_params(cypher, &named)
                .map_err(|e| engine_error(&e))?;
            Ok(analyzed.to_string().into_bytes())
        })
    }));
    if let Ok(Err(ref err)) = result {
        save_error(handle, err.clone());
    }
    finish_tagged(result, "explain_analyze")
}

/// # Safety
///
/// `handle` must be null or a live database handle from this adapter.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn moonbit_hawdb_list_branches(handle: *mut Handle) -> *mut u8 {
    let Some(db) = take_database_for_call(handle) else {
        return closed_tagged_err(handle);
    };
    let result = catch_unwind(AssertUnwindSafe(|| {
        db.with_engine(|engine| {
            let branches = engine
                .db
                .database()
                .list_branches()
                .map_err(|e| engine_error(&HawDBError::from(e)))?;
            let encoded: Vec<Json> = branches.iter().map(branch_info_json).collect();
            serde_json::to_vec(&encoded).map_err(|e| fail("execution", e.to_string()))
        })
    }));
    if let Ok(Err(ref err)) = result {
        save_error(handle, err.clone());
    }
    finish_tagged(result, "list_branches")
}

/// # Safety
///
/// `handle` must be null or a live database handle, and `selector_value` must
/// be readable for `selector_len` bytes.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn moonbit_hawdb_describe_branch(
    handle: *mut Handle,
    selector_kind: i32,
    selector_value: *const u8,
    selector_len: i32,
) -> *mut u8 {
    let Some(db) = take_database_for_call(handle) else {
        return closed_tagged_err(handle);
    };
    let result = catch_unwind(AssertUnwindSafe(|| {
        let raw = unsafe { input(selector_value, selector_len, "selector") }?;
        let selector = decode_scalar_branch_selector(selector_kind, raw)?;
        db.with_engine(|engine| {
            let info = engine
                .db
                .database()
                .describe_branch(selector)
                .map_err(|e| engine_error(&HawDBError::from(e)))?;
            serde_json::to_vec(&branch_info_json(&info))
                .map_err(|e| fail("execution", e.to_string()))
        })
    }));
    if let Ok(Err(ref err)) = result {
        save_error(handle, err.clone());
    }
    finish_tagged(result, "describe_branch")
}

/// # Safety
///
/// `handle` must be null or a live database handle; `parent_value`,
/// `idempotency_key`, `name`, and `owner` must be readable for their lengths.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn moonbit_hawdb_create_branch(
    handle: *mut Handle,
    parent_kind: i32,
    parent_value: *const u8,
    parent_len: i32,
    expected_source_commit_epoch: u64,
    idempotency_key: *const u8,
    idempotency_len: i32,
    has_name: i32,
    name: *const u8,
    name_len: i32,
    has_owner: i32,
    owner: *const u8,
    owner_len: i32,
) -> *mut u8 {
    let Some(db) = take_database_for_call(handle) else {
        return closed_tagged_err(handle);
    };
    let result = catch_unwind(AssertUnwindSafe(|| {
        let parent_raw = unsafe { input(parent_value, parent_len, "parent") }?;
        let parent = decode_scalar_branch_selector(parent_kind, parent_raw)?;
        let key = unsafe { input(idempotency_key, idempotency_len, "idempotency_key") }?.to_owned();
        let name = if has_name != 0 {
            Some(unsafe { input(name, name_len, "name") }?.to_owned())
        } else {
            None
        };
        let owner = if has_owner != 0 {
            Some(unsafe { input(owner, owner_len, "owner") }?.to_owned())
        } else {
            None
        };
        let request = BranchCreateRequest {
            name,
            parent,
            expected_source_commit_epoch,
            owner,
            idempotency_key: key,
        };
        db.with_engine(|engine| {
            ensure_no_transaction(&engine.db, "create_branch")?;
            let info = engine
                .db
                .database_mut()
                .create_branch(request)
                .map_err(|e| engine_error(&HawDBError::from(e)))?;
            serde_json::to_vec(&branch_info_json(&info))
                .map_err(|e| fail("execution", e.to_string()))
        })
    }));
    if let Ok(Err(ref err)) = result {
        save_error(handle, err.clone());
    }
    finish_tagged(result, "create_branch")
}

/// # Safety
///
/// `handle` must be null or a live database handle, and `selector_value` must
/// be readable for `selector_len` bytes.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn moonbit_hawdb_delete_branch(
    handle: *mut Handle,
    selector_kind: i32,
    selector_value: *const u8,
    selector_len: i32,
) -> *mut u8 {
    let Some(db) = take_database_for_call(handle) else {
        return closed_tagged_err(handle);
    };
    let result = catch_unwind(AssertUnwindSafe(|| {
        let raw = unsafe { input(selector_value, selector_len, "selector") }?;
        let selector = decode_scalar_branch_selector(selector_kind, raw)?;
        db.with_engine(|engine| {
            ensure_no_transaction(&engine.db, "delete_branch")?;
            let info = engine
                .db
                .database()
                .delete_branch(selector)
                .map_err(|e| engine_error(&HawDBError::from(e)))?;
            serde_json::to_vec(&branch_info_json(&info))
                .map_err(|e| fail("execution", e.to_string()))
        })
    }));
    if let Ok(Err(ref err)) = result {
        save_error(handle, err.clone());
    }
    finish_tagged(result, "delete_branch")
}

/// Exports the logical dump archive directly into a single raw MoonBit `Bytes`
/// return value (one `memcpy`, no intermediate framing copy) and writes the
/// small report JSON into `*report_out`. On failure saves the error on `handle`
/// and returns empty `Bytes` (report_out left empty).
///
/// # Safety
///
/// `handle` must be null or a live database handle; `report_out` must be null
/// or point to an initialized MoonBit `Ref[Bytes]`.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn moonbit_hawdb_export_dump_archive(
    handle: *mut Handle,
    report_out: *mut *mut u8,
) -> *mut u8 {
    let Some(db) = take_database_for_call(handle) else {
        save_error(handle, fail("closed", "database is closed"));
        return to_moonbit_bytes(&[]);
    };
    if report_out.is_null() {
        save_error(handle, fail("invalid_argument", "report_out is null"));
        return to_moonbit_bytes(&[]);
    }
    let result = catch_unwind(AssertUnwindSafe(|| {
        db.with_engine(|engine| {
            ensure_no_transaction(&engine.db, "export_logical_dump_archive")?;
            let (archive, report) = engine
                .db
                .database()
                .export_logical_dump_archive()
                .map_err(|e| engine_error(&e))?;
            let report_bytes = serde_json::to_vec(&export_report_json(&report))
                .map_err(|e| fail("execution", e.to_string()))?;
            validate_archive_export_lengths(archive.len(), report_bytes.len())?;
            Ok((archive, report_bytes))
        })
    }));
    match result {
        Ok(Ok((archive, report_bytes))) => {
            let archive_out = to_moonbit_bytes(&archive);
            if archive_out.is_null() {
                save_error(
                    handle,
                    fail(
                        "execution",
                        "failed to allocate MoonBit Bytes for logical dump archive",
                    ),
                );
                return archive_out;
            }
            unsafe { write_moonbit_bytes_ref(report_out, &report_bytes) };
            archive_out
        }
        Ok(Err(err)) => {
            save_error(handle, err);
            to_moonbit_bytes(&[])
        }
        Err(_) => {
            save_error(
                handle,
                fail("panic", "panic during export_logical_dump_archive"),
            );
            to_moonbit_bytes(&[])
        }
    }
}

/// # Safety
///
/// `archive` must be readable for `archive_len` bytes.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn moonbit_hawdb_verify_dump_archive(
    archive: *const u8,
    archive_len: i32,
) -> *mut u8 {
    let result = catch_unwind(AssertUnwindSafe(|| {
        hawdb_binding_zstd::install();
        let bytes = unsafe { input_bytes(archive, archive_len, "archive") }?;
        let report = hawdb::verify_logical_dump_archive(bytes).map_err(|e| engine_error(&e))?;
        serde_json::to_vec(&verify_report_json(&report))
            .map_err(|e| fail("execution", e.to_string()))
    }));
    finish_tagged(result, "verify_logical_dump_archive")
}

/// # Safety
///
/// `src_path`, `dest_path`, and `registries_json` must be readable for their
/// respective lengths.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn moonbit_hawdb_import_dump_with_schema_migrations(
    src_path: *const u8,
    src_len: i32,
    dest_path: *const u8,
    dest_len: i32,
    registries_json: *const u8,
    registries_len: i32,
) -> *mut u8 {
    let result = catch_unwind(AssertUnwindSafe(|| {
        hawdb_binding_zstd::install();
        let src = unsafe { input(src_path, src_len, "src_path") }?;
        let dest = unsafe { input(dest_path, dest_len, "dest_path") }?;
        let raw_registries = unsafe { input(registries_json, registries_len, "registries_json") }?;
        let registries = decode_registries(raw_registries)?;
        let report = Database::import_logical_dump_with_schema_migrations(
            src,
            dest,
            &LogicalDumpOptions::default(),
            &registries,
        )
        .map_err(|e| engine_error(&e))?;
        serde_json::to_vec(&import_report_json(&report))
            .map_err(|e| fail("execution", e.to_string()))
    }));
    finish_tagged(result, "import_logical_dump_with_schema_migrations")
}

#[cfg(test)]
mod tests {
    use super::*;
    use hawdb::{HawDBEmbedded, HawDBEmbeddedOpenOptions};

    #[test]
    fn disk_capacity_policy_runtime_update_and_snapshot() {
        hawdb_binding_zstd::install();
        let stamp = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let tmp = std::env::temp_dir().join(format!(
            "hawdb-moonbit-mainline-disk-{}-{stamp}",
            std::process::id()
        ));
        let mut opts = HawDBEmbeddedOpenOptions::new(tmp.clone());
        opts.config.namespace_durability_anchor = Some(std::env::temp_dir());
        let mut embedded = HawDBEmbedded::open_with_options(opts).unwrap();
        assert!(embedded.database().disk_capacity_policy().is_none());

        let policy = build_scalar_disk_capacity_policy(1, 1, 2, 3, 1, 1_048_576)
            .unwrap()
            .unwrap();
        embedded
            .database_mut()
            .set_disk_capacity_policy(Some(policy))
            .unwrap();
        let mut policy_slots = [0u64; 6];
        write_policy_slots(
            &mut policy_slots,
            embedded.database().disk_capacity_policy(),
        );
        assert_eq!(policy_slots, [1, 1, 2, 3, 1, 1_048_576]);

        let snap = embedded
            .database()
            .disk_capacity_snapshot()
            .unwrap()
            .expect("disk capacity snapshot when policy configured");
        let mut snap_slots = [0u64; 10];
        write_snapshot_slots(&mut snap_slots, Some(snap));
        assert_eq!(snap_slots[0], 1);
        assert!(snap_slots[9] > 0);

        embedded
            .database_mut()
            .set_disk_capacity_policy(None)
            .unwrap();
        write_policy_slots(
            &mut policy_slots,
            embedded.database().disk_capacity_policy(),
        );
        assert_eq!(policy_slots, [0; 6]);
        drop(embedded);
        let _ = std::fs::remove_dir_all(&tmp);
    }

    #[test]
    fn branch_selector_decoding_validates_uuid_and_name() {
        let id = Uuid::parse_str("01960000-0000-7000-8000-000000000001").unwrap();
        let parsed = decode_scalar_branch_selector(SELECTOR_ID, &id.to_string()).unwrap();
        assert!(matches!(parsed, BranchSelector::Id(found) if found == id));

        let by_name = decode_scalar_branch_selector(SELECTOR_NAME, "main").unwrap();
        assert!(matches!(by_name, BranchSelector::Name(name) if name == "main"));

        let bad_uuid = decode_scalar_branch_selector(SELECTOR_ID, "not-a-uuid").unwrap_err();
        assert_eq!(bad_uuid.kind, "invalid_argument");

        let empty_name = decode_scalar_branch_selector(SELECTOR_NAME, "").unwrap_err();
        assert_eq!(empty_name.kind, "invalid_argument");

        let bad_kind = decode_scalar_branch_selector(99, "main").unwrap_err();
        assert_eq!(bad_kind.kind, "invalid_argument");
    }

    #[test]
    fn logical_dump_archive_export_and_verify_roundtrip() {
        hawdb_binding_zstd::install();
        let mut embedded = HawDBEmbedded::open_in_memory();
        embedded
            .database_mut()
            .query("CREATE (:ArchiveNode {name: 'hello'})")
            .unwrap();
        let (archive, export_report) = embedded.database().export_logical_dump_archive().unwrap();
        assert_eq!(export_report.node_count, 1);
        let verify_report = hawdb::verify_logical_dump_archive(&archive).unwrap();
        assert_eq!(verify_report.node_count, 1);
        assert_eq!(verify_report.manifest_sha256, export_report.manifest_sha256);
    }

    #[test]
    fn archive_export_length_validation_fails_closed() {
        let max_len = i32::MAX as usize;
        assert!(validate_archive_export_lengths(max_len, 1).is_ok());
        assert!(validate_archive_export_lengths(0, max_len).is_ok());

        let err = validate_archive_export_lengths(max_len + 1, 64).unwrap_err();
        assert_eq!(err.kind, "execution");

        let err = validate_archive_export_lengths(64, 0).unwrap_err();
        assert_eq!(err.kind, "execution");

        let err = validate_archive_export_lengths(64, max_len + 1).unwrap_err();
        assert_eq!(err.kind, "execution");
    }
}
