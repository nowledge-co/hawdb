// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

//! Mainline Rust API bindings for the MoonBit native adapter:
//! - Disk-capacity runtime policy & snapshot (`Database::disk_capacity_policy`,
//!   `set_disk_capacity_policy`, `disk_capacity_snapshot`)
//! - Embedded runtime introspection & diagnostics (`is_in_memory`,
//!   `deployment_profile`, `commit_epoch`, `graph_change_commit_epoch`,
//!   `refresh_runtime_resources`, `write_slow_query_log_jsonl`,
//!   `explain_analyze_query_with_params`)
//! - Branch lifecycle (`list_branches`, `describe_branch`, `create_branch`,
//!   `delete_branch`)
//! - Logical dump archive & schema-migration-verified import
//!   (`export_logical_dump_archive`, `verify_logical_dump_archive`,
//!   `import_logical_dump_with_schema_migrations`).

use std::panic::{catch_unwind, AssertUnwindSafe};
use std::path::Path;

use hawdb::{
    BranchCreateRequest, BranchInfo, BranchLifecycleState, BranchSelector, Database,
    DiskCapacityPolicy, DiskCapacitySnapshot, DiskCapacityState, EmbeddedDeploymentProfile,
    HawDBError, LogicalDumpOptions, Uuid,
};
use serde_json::{json, Value as Json};

use crate::maintenance::{
    ensure_no_transaction, export_report_json, finish_tagged, import_report_json,
    parse_disk_capacity_policy_json, tagged_err, verify_report_json,
};
use crate::schema::decode_registries;
use crate::wire::decode_bin_named_params;
use crate::{
    engine_error, fail, input, input_bytes, save_error, take_database_for_call, Failure, Handle,
};

fn disk_capacity_policy_json(policy: DiskCapacityPolicy) -> Json {
    json!({
        "stop_percent": policy.stop_percent(),
        "warning_percent": policy.warning_percent(),
        "recovery_percent": policy.recovery_percent(),
        "max_bytes": policy.max_bytes(),
    })
}

fn disk_capacity_state_str(state: DiskCapacityState) -> &'static str {
    match state {
        DiskCapacityState::Unknown => "unknown",
        DiskCapacityState::Healthy => "healthy",
        DiskCapacityState::Low => "low",
        DiskCapacityState::Stopped => "stopped",
    }
}

fn disk_capacity_snapshot_json(snapshot: DiskCapacitySnapshot) -> Json {
    json!({
        "state": disk_capacity_state_str(snapshot.state),
        "observation_known": snapshot.observation_known,
        "available_bytes": snapshot.available_bytes,
        "total_bytes": snapshot.total_bytes,
        "thresholds": {
            "stop_bytes": snapshot.thresholds.stop_bytes,
            "warning_bytes": snapshot.thresholds.warning_bytes,
            "recovery_bytes": snapshot.thresholds.recovery_bytes,
        },
    })
}

fn deployment_profile_str(profile: EmbeddedDeploymentProfile) -> &'static str {
    match profile {
        EmbeddedDeploymentProfile::SharedHost => "shared_host",
        EmbeddedDeploymentProfile::MobileEmbedded => "mobile_embedded",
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

fn decode_branch_selector(value: &Json) -> Result<BranchSelector, Failure> {
    let obj = value.as_object().ok_or_else(|| {
        fail(
            "invalid_argument",
            "hawdb: branch selector must be a JSON object",
        )
    })?;
    let kind = obj
        .get("kind")
        .and_then(Json::as_str)
        .ok_or_else(|| fail("invalid_argument", "hawdb: branch selector missing kind"))?;
    let raw = obj
        .get("value")
        .and_then(Json::as_str)
        .ok_or_else(|| fail("invalid_argument", "hawdb: branch selector missing value"))?;
    match kind {
        "name" => {
            if raw.is_empty() {
                return Err(fail(
                    "invalid_argument",
                    "hawdb: branch name must not be empty",
                ));
            }
            Ok(BranchSelector::Name(raw.to_owned()))
        }
        "id" => {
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

fn decode_u64_json(value: &Json, field: &str) -> Result<u64, Failure> {
    match value {
        Json::Number(n) => n
            .as_u64()
            .ok_or_else(|| fail("invalid_argument", format!("hawdb: invalid u64 {field}"))),
        Json::String(s) => s.parse::<u64>().map_err(|_| {
            fail(
                "invalid_argument",
                format!("hawdb: invalid u64 {field}: {s}"),
            )
        }),
        _ => Err(fail(
            "invalid_argument",
            format!("hawdb: {field} must be an unsigned integer"),
        )),
    }
}

/// # Safety
///
/// `handle` must be null or a live database handle from this adapter.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn moonbit_hawdb_disk_capacity_policy(handle: *mut Handle) -> *mut u8 {
    let Some(db) = take_database_for_call(handle) else {
        return tagged_err(fail("closed", "database is closed"));
    };
    let result = catch_unwind(AssertUnwindSafe(|| {
        db.with_engine(|engine| {
            let payload = match engine.db.database().disk_capacity_policy() {
                Some(policy) => json!({ "policy": disk_capacity_policy_json(policy) }),
                None => json!({ "policy": Json::Null }),
            };
            serde_json::to_vec(&payload).map_err(|e| fail("execution", e.to_string()))
        })
    }));
    if let Ok(Err(ref err)) = result {
        save_error(handle, err.clone());
    }
    finish_tagged(result, "disk_capacity_policy")
}

/// # Safety
///
/// `handle` must be null or a live database handle, and `policy_json` must be
/// readable for `policy_len` bytes.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn moonbit_hawdb_set_disk_capacity_policy(
    handle: *mut Handle,
    policy_json: *const u8,
    policy_len: i32,
) -> *mut u8 {
    let Some(db) = take_database_for_call(handle) else {
        return tagged_err(fail("closed", "database is closed"));
    };
    let result = catch_unwind(AssertUnwindSafe(|| {
        let raw = unsafe { input(policy_json, policy_len, "policy_json") }?;
        let parsed: Json = serde_json::from_str(raw).map_err(|e| {
            fail(
                "invalid_argument",
                format!("hawdb: invalid policy JSON: {e}"),
            )
        })?;
        let policy = parse_disk_capacity_policy_json(&parsed)?;
        db.with_engine(|engine| {
            ensure_no_transaction(&engine.db, "set_disk_capacity_policy")?;
            engine
                .db
                .database_mut()
                .set_disk_capacity_policy(policy)
                .map_err(|e| engine_error(&e))?;
            Ok(Vec::new())
        })
    }));
    if let Ok(Err(ref err)) = result {
        save_error(handle, err.clone());
    }
    finish_tagged(result, "set_disk_capacity_policy")
}

/// # Safety
///
/// `handle` must be null or a live database handle from this adapter.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn moonbit_hawdb_disk_capacity_snapshot(handle: *mut Handle) -> *mut u8 {
    let Some(db) = take_database_for_call(handle) else {
        return tagged_err(fail("closed", "database is closed"));
    };
    let result = catch_unwind(AssertUnwindSafe(|| {
        db.with_engine(|engine| {
            let snapshot = engine
                .db
                .database()
                .disk_capacity_snapshot()
                .map_err(|e| engine_error(&e))?;
            let payload = match snapshot {
                Some(snap) => json!({ "snapshot": disk_capacity_snapshot_json(snap) }),
                None => json!({ "snapshot": Json::Null }),
            };
            serde_json::to_vec(&payload).map_err(|e| fail("execution", e.to_string()))
        })
    }));
    if let Ok(Err(ref err)) = result {
        save_error(handle, err.clone());
    }
    finish_tagged(result, "disk_capacity_snapshot")
}

/// # Safety
///
/// `handle` must be null or a live database handle from this adapter.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn moonbit_hawdb_runtime_status(handle: *mut Handle) -> *mut u8 {
    let Some(db) = take_database_for_call(handle) else {
        return tagged_err(fail("closed", "database is closed"));
    };
    let result = catch_unwind(AssertUnwindSafe(|| {
        db.with_engine(|engine| {
            let is_in_memory = engine.db.is_in_memory();
            let deployment_profile = deployment_profile_str(engine.db.deployment_profile());
            let commit_epoch = engine
                .db
                .database()
                .commit_epoch()
                .map_err(|e| engine_error(&e))?;
            let graph_change_commit_epoch = engine
                .db
                .database()
                .graph_change_commit_epoch()
                .map_err(|e| engine_error(&e))?;
            serde_json::to_vec(&json!({
                "is_in_memory": is_in_memory,
                "deployment_profile": deployment_profile,
                "commit_epoch": commit_epoch,
                "graph_change_commit_epoch": graph_change_commit_epoch,
            }))
            .map_err(|e| fail("execution", e.to_string()))
        })
    }));
    if let Ok(Err(ref err)) = result {
        save_error(handle, err.clone());
    }
    finish_tagged(result, "runtime_status")
}

/// # Safety
///
/// `handle` must be null or a live database handle from this adapter.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn moonbit_hawdb_refresh_runtime_resources(handle: *mut Handle) -> *mut u8 {
    let Some(db) = take_database_for_call(handle) else {
        return tagged_err(fail("closed", "database is closed"));
    };
    let result = catch_unwind(AssertUnwindSafe(|| {
        db.with_engine(|engine| {
            let changed = engine.db.refresh_runtime_resources();
            Ok(vec![u8::from(changed)])
        })
    }));
    if let Ok(Err(ref err)) = result {
        save_error(handle, err.clone());
    }
    finish_tagged(result, "refresh_runtime_resources")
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
) -> *mut u8 {
    let Some(db) = take_database_for_call(handle) else {
        return tagged_err(fail("closed", "database is closed"));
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
                .map_err(|e| engine_error(&e))?;
            Ok(Vec::new())
        })
    }));
    if let Ok(Err(ref err)) = result {
        save_error(handle, err.clone());
    }
    finish_tagged(result, "write_slow_query_log_jsonl")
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
        return tagged_err(fail("closed", "database is closed"));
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
        return tagged_err(fail("closed", "database is closed"));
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
/// `handle` must be null or a live database handle, and `selector_json` must
/// be readable for `selector_len` bytes.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn moonbit_hawdb_describe_branch(
    handle: *mut Handle,
    selector_json: *const u8,
    selector_len: i32,
) -> *mut u8 {
    let Some(db) = take_database_for_call(handle) else {
        return tagged_err(fail("closed", "database is closed"));
    };
    let result = catch_unwind(AssertUnwindSafe(|| {
        let raw = unsafe { input(selector_json, selector_len, "selector_json") }?;
        let parsed: Json = serde_json::from_str(raw).map_err(|e| {
            fail(
                "invalid_argument",
                format!("hawdb: invalid selector JSON: {e}"),
            )
        })?;
        let selector = decode_branch_selector(&parsed)?;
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
/// `handle` must be null or a live database handle, and `request_json` must be
/// readable for `request_len` bytes.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn moonbit_hawdb_create_branch(
    handle: *mut Handle,
    request_json: *const u8,
    request_len: i32,
) -> *mut u8 {
    let Some(db) = take_database_for_call(handle) else {
        return tagged_err(fail("closed", "database is closed"));
    };
    let result = catch_unwind(AssertUnwindSafe(|| {
        let raw = unsafe { input(request_json, request_len, "request_json") }?;
        let parsed: Json = serde_json::from_str(raw).map_err(|e| {
            fail(
                "invalid_argument",
                format!("hawdb: invalid branch request JSON: {e}"),
            )
        })?;
        let obj = parsed.as_object().ok_or_else(|| {
            fail(
                "invalid_argument",
                "hawdb: create_branch request must be a JSON object",
            )
        })?;
        let parent = decode_branch_selector(
            obj.get("parent")
                .ok_or_else(|| fail("invalid_argument", "hawdb: missing parent selector"))?,
        )?;
        let expected_source_commit_epoch = decode_u64_json(
            obj.get("expected_source_commit_epoch").ok_or_else(|| {
                fail(
                    "invalid_argument",
                    "hawdb: missing expected_source_commit_epoch",
                )
            })?,
            "expected_source_commit_epoch",
        )?;
        let idempotency_key = obj
            .get("idempotency_key")
            .and_then(Json::as_str)
            .ok_or_else(|| fail("invalid_argument", "hawdb: missing idempotency_key"))?
            .to_owned();
        let name = match obj.get("name") {
            None | Some(Json::Null) => None,
            Some(Json::String(s)) => Some(s.clone()),
            _ => {
                return Err(fail(
                    "invalid_argument",
                    "hawdb: branch name must be a string or null",
                ));
            }
        };
        let owner = match obj.get("owner") {
            None | Some(Json::Null) => None,
            Some(Json::String(s)) => Some(s.clone()),
            _ => {
                return Err(fail(
                    "invalid_argument",
                    "hawdb: branch owner must be a string or null",
                ));
            }
        };
        let request = BranchCreateRequest {
            name,
            parent,
            expected_source_commit_epoch,
            owner,
            idempotency_key,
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
/// `handle` must be null or a live database handle, and `selector_json` must
/// be readable for `selector_len` bytes.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn moonbit_hawdb_delete_branch(
    handle: *mut Handle,
    selector_json: *const u8,
    selector_len: i32,
) -> *mut u8 {
    let Some(db) = take_database_for_call(handle) else {
        return tagged_err(fail("closed", "database is closed"));
    };
    let result = catch_unwind(AssertUnwindSafe(|| {
        let raw = unsafe { input(selector_json, selector_len, "selector_json") }?;
        let parsed: Json = serde_json::from_str(raw).map_err(|e| {
            fail(
                "invalid_argument",
                format!("hawdb: invalid selector JSON: {e}"),
            )
        })?;
        let selector = decode_branch_selector(&parsed)?;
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

/// # Safety
///
/// `handle` must be null or a live database handle from this adapter.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn moonbit_hawdb_export_dump_archive(handle: *mut Handle) -> *mut u8 {
    let Some(db) = take_database_for_call(handle) else {
        return tagged_err(fail("closed", "database is closed"));
    };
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
            let report_len = u32::try_from(report_bytes.len())
                .map_err(|_| fail("execution", "export report exceeds u32 length"))?;
            let mut out = Vec::with_capacity(4 + report_bytes.len() + archive.len());
            out.extend_from_slice(&report_len.to_le_bytes());
            out.extend_from_slice(&report_bytes);
            out.extend_from_slice(&archive);
            Ok(out)
        })
    }));
    if let Ok(Err(ref err)) = result {
        save_error(handle, err.clone());
    }
    finish_tagged(result, "export_logical_dump_archive")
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

        let policy = DiskCapacityPolicy::new(1, 2, 3, Some(1_048_576)).unwrap();
        embedded
            .database_mut()
            .set_disk_capacity_policy(Some(policy))
            .unwrap();
        assert_eq!(embedded.database().disk_capacity_policy(), Some(policy));
        let snap = embedded
            .database()
            .disk_capacity_snapshot()
            .unwrap()
            .expect("disk capacity snapshot when policy configured");
        let encoded = disk_capacity_snapshot_json(snap);
        assert!(encoded["state"].is_string());
        assert!(encoded["thresholds"]["recovery_bytes"].is_u64());

        embedded
            .database_mut()
            .set_disk_capacity_policy(None)
            .unwrap();
        assert!(embedded.database().disk_capacity_policy().is_none());
        drop(embedded);
        let _ = std::fs::remove_dir_all(&tmp);
    }

    #[test]
    fn branch_selector_decoding_validates_uuid_and_name() {
        let id = Uuid::parse_str("01960000-0000-7000-8000-000000000001").unwrap();
        let parsed = decode_branch_selector(&json!({
            "kind": "id",
            "value": id.to_string(),
        }))
        .unwrap();
        assert!(matches!(parsed, BranchSelector::Id(found) if found == id));

        let by_name = decode_branch_selector(&json!({
            "kind": "name",
            "value": "main",
        }))
        .unwrap();
        assert!(matches!(by_name, BranchSelector::Name(name) if name == "main"));

        let bad_uuid = decode_branch_selector(&json!({
            "kind": "id",
            "value": "not-a-uuid",
        }))
        .unwrap_err();
        assert_eq!(bad_uuid.kind, "invalid_argument");

        let empty_name = decode_branch_selector(&json!({
            "kind": "name",
            "value": "",
        }))
        .unwrap_err();
        assert_eq!(empty_name.kind, "invalid_argument");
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
}
