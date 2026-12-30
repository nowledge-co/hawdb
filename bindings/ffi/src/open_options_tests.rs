// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

use super::*;
use hawdb::{DatabaseConfig, DurabilityPolicy};
use std::path::Path;
use std::sync::atomic::{AtomicU64, Ordering};

static NEXT_DIRECTORY: AtomicU64 = AtomicU64::new(1);

struct TestDirectory(PathBuf);

impl TestDirectory {
    fn new(name: &str) -> Self {
        let path = std::env::temp_dir().join(format!(
            "hawdb-ffi-open-options-{name}-{}-{}",
            std::process::id(),
            NEXT_DIRECTORY.fetch_add(1, Ordering::Relaxed)
        ));
        let _ = std::fs::remove_dir_all(&path);
        Self(path)
    }

    fn database(&self) -> PathBuf {
        self.0.join("database")
    }
}

impl Drop for TestDirectory {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn empty_buffer() -> HawdbBuffer {
    HawdbBuffer {
        ptr: ptr::null_mut(),
        len: 0,
    }
}

unsafe fn take(buffer: &mut HawdbBuffer) -> Option<serde_json::Value> {
    if buffer.ptr.is_null() {
        return None;
    }
    let bytes = unsafe { std::slice::from_raw_parts(buffer.ptr.cast::<u8>(), buffer.len) };
    let value = serde_json::from_slice(bytes).unwrap();
    unsafe { hawdb_buffer_free(buffer) };
    Some(value)
}

fn open(path: &Path, options: &str) -> Result<*mut HawdbDatabase, serde_json::Value> {
    let path = path.to_str().unwrap();
    let mut error = empty_buffer();
    let db = unsafe {
        hawdb_open(
            path.as_ptr().cast(),
            path.len(),
            options.as_ptr().cast(),
            options.len(),
            &mut error,
        )
    };
    let error = unsafe { take(&mut error) };
    if db.is_null() {
        Err(error.expect("a failed open reports an error"))
    } else {
        assert!(error.is_none(), "successful open reported {error:?}");
        Ok(db)
    }
}

fn sql(
    db: *mut HawdbDatabase,
    text: &str,
    params: serde_json::Value,
) -> Result<serde_json::Value, serde_json::Value> {
    let params = params.to_string();
    let mut result = empty_buffer();
    let mut error = empty_buffer();
    let ok = unsafe {
        hawdb_query_sql(
            db,
            text.as_ptr().cast(),
            text.len(),
            params.as_ptr().cast(),
            params.len(),
            &mut result,
            &mut error,
        )
    };
    let (result, error) = unsafe { (take(&mut result), take(&mut error)) };
    if ok {
        Ok(result.unwrap())
    } else {
        Err(error.unwrap())
    }
}

fn config(db: *mut HawdbDatabase) -> DatabaseConfig {
    unsafe { &*db }
        .inner
        .with_embedded_mut(|embedded| embedded.database().config().clone())
}

fn applied(options: serde_json::Value) -> Result<HawDBEmbeddedOpenOptions, FfiError> {
    let mut open = HawDBEmbeddedOpenOptions::new("unused");
    open_options::apply_open_options(&mut open, options.as_object().unwrap())?;
    Ok(open)
}

#[test]
fn absent_options_keep_power_loss_safe_defaults() {
    let defaults = HawDBEmbeddedOpenOptions::new("unused");
    let open = applied(json!({})).unwrap();
    assert_eq!(open.durability, DurabilityPolicy::SyncOnEveryWrite);
    assert_eq!(open.durability, defaults.durability);
    assert_eq!(open.config, defaults.config);
    assert!(!open.config.relational_monotonic_append_fast_path);
    assert!(!open.config.release_mapped_pages_after_search);
    assert_eq!(open.config.max_read_result_rows, None);
    assert_eq!(open.config.max_read_intermediate_rows, None);
    assert_eq!(
        open.config.max_read_result_payload_bytes,
        Some(hawdb::DEFAULT_MAX_READ_RESULT_PAYLOAD_BYTES)
    );
}

#[test]
fn every_option_maps_to_its_typed_field() {
    let open = applied(json!({
        "read_only": false,
        "durability": "sync_on_checkpoint",
        "max_read_result_rows": 10_000,
        "max_read_intermediate_rows": 250_000,
        "max_read_result_payload_bytes": 8_388_608,
        "relational_monotonic_append_fast_path": true,
        "release_mapped_pages_after_search": true,
        "disk_capacity_policy": {
            "stop_percent": 5,
            "warning_percent": 10,
            "recovery_percent": 15,
            "max_bytes": 1073741824,
        },
    }))
    .unwrap();
    assert_eq!(open.durability, DurabilityPolicy::SyncOnCheckpoint);
    assert!(!open.config.read_only);
    assert_eq!(open.config.max_read_result_rows, Some(10_000));
    assert_eq!(open.config.max_read_intermediate_rows, Some(250_000));
    assert_eq!(open.config.read_intermediate_row_limit(), Some(250_000));
    assert_eq!(open.config.max_read_result_payload_bytes, Some(8_388_608));
    assert!(open.config.relational_monotonic_append_fast_path);
    assert!(open.config.release_mapped_pages_after_search);
    assert_eq!(
        open.config.disk_capacity_policy,
        Some(hawdb::DiskCapacityPolicy::new(5, 10, 15, Some(1_073_741_824)).unwrap())
    );

    let uncapped = applied(json!({
        "disk_capacity_policy": {
            "stop_percent": 1,
            "warning_percent": 2,
            "recovery_percent": 3,
        }
    }))
    .unwrap();
    assert_eq!(
        uncapped.config.disk_capacity_policy,
        Some(hawdb::DiskCapacityPolicy::new(1, 2, 3, None).unwrap())
    );
    let disabled = applied(json!({"disk_capacity_policy": null})).unwrap();
    assert_eq!(disabled.config.disk_capacity_policy, None);

    let explicit_default = applied(json!({"durability": "sync_on_every_write"})).unwrap();
    assert_eq!(
        explicit_default.durability,
        DurabilityPolicy::SyncOnEveryWrite
    );

    let read_only = applied(json!({"read_only": true})).unwrap();
    assert!(read_only.config.read_only);
    assert_eq!(read_only.config.recovery_mode, hawdb::RecoveryMode::Strict);

    for unlimited in [json!(null), json!(0)] {
        let open = applied(json!({"max_read_result_rows": unlimited})).unwrap();
        assert_eq!(open.config.read_result_row_limit(), None, "{unlimited}");
    }
    let inherited = applied(json!({
        "max_read_result_rows": 100,
        "max_read_intermediate_rows": null,
    }))
    .unwrap();
    assert_eq!(inherited.config.read_intermediate_row_limit(), Some(100));
    let unbounded = applied(json!({
        "max_read_result_rows": 100,
        "max_read_intermediate_rows": 0,
    }))
    .unwrap();
    assert_eq!(unbounded.config.read_result_row_limit(), Some(100));
    assert_eq!(unbounded.config.read_intermediate_row_limit(), None);
}

#[test]
fn unknown_keys_and_invalid_values_are_rejected() {
    for (options, needle) in [
        (
            json!({"durability": "SyncOnCheckpoint"}),
            "\"durability\" must be",
        ),
        (json!({"durability": "relaxed"}), "\"durability\" must be"),
        (json!({"durability": null}), "\"durability\" must be"),
        (json!({"read_only": 1}), "\"read_only\" must be a bool"),
        (
            json!({"relational_monotonic_append_fast_path": "yes"}),
            "\"relational_monotonic_append_fast_path\" must be a bool",
        ),
        (
            json!({"release_mapped_pages_after_search": "yes"}),
            "\"release_mapped_pages_after_search\" must be a bool",
        ),
        (
            json!({"max_read_result_rows": -1}),
            "\"max_read_result_rows\" must be",
        ),
        (
            json!({"max_read_result_rows": 1.5}),
            "\"max_read_result_rows\" must be",
        ),
        (
            json!({"max_read_result_rows": "10"}),
            "\"max_read_result_rows\" must be",
        ),
        (
            json!({"max_read_intermediate_rows": -1}),
            "\"max_read_intermediate_rows\" must be",
        ),
        (
            json!({"max_read_intermediate_rows": "10"}),
            "\"max_read_intermediate_rows\" must be",
        ),
        (
            json!({"max_read_result_payload_bytes": 0}),
            "\"max_read_result_payload_bytes\" must be a positive integer",
        ),
        (
            json!({"max_read_result_payload_bytes": null}),
            "\"max_read_result_payload_bytes\" must be a positive integer",
        ),
        (
            json!({"monotonic_append_fast_path": true}),
            "unknown open option \"monotonic_append_fast_path\"",
        ),
        (
            json!({"group_commit": true}),
            "unknown open option \"group_commit\"",
        ),
        (
            json!({"readOnly": true}),
            "unknown open option \"readOnly\"",
        ),
        (
            json!({"disk_capacity_policy": true}),
            "\"disk_capacity_policy\" must be a JSON object or null",
        ),
        (
            json!({"disk_capacity_policy": {"stop_percent": 1, "warning_percent": 2, "recovery_percent": 3, "extra": 1}}),
            "unknown disk_capacity_policy option \"extra\"",
        ),
        (
            json!({"disk_capacity_policy": {"stop_percent": 5, "warning_percent": 5, "recovery_percent": 10}}),
            "\"disk_capacity_policy\": disk capacity requires",
        ),
        (
            json!({"disk_capacity_policy": {"stop_percent": 1, "warning_percent": 2, "recovery_percent": 3, "max_bytes": 0}}),
            "\"disk_capacity_policy\": disk capacity requires",
        ),
        (
            json!({"disk_capacity_policy": {"stop_percent": 1, "warning_percent": 2}}),
            "\"disk_capacity_policy.recovery_percent\" must be an integer between 0 and 100",
        ),
    ] {
        let error = applied(options.clone()).err().unwrap_or_else(|| {
            panic!("{options} should be rejected");
        });
        assert_eq!(error.kind, "invalid_argument", "{options}");
        assert!(
            error.message.contains(needle),
            "{options}: {}",
            error.message
        );
    }
}

#[test]
fn rejected_options_fail_the_open_before_touching_the_path() {
    let directory = TestDirectory::new("rejected");
    for options in [
        r#"{"durability":"none"}"#,
        r#"{"unknown":true}"#,
        r#"{"max_read_result_payload_bytes":0}"#,
        r#"[]"#,
    ] {
        let error = open(&directory.database(), options).unwrap_err();
        assert_eq!(error["kind"], "invalid_argument", "{options}: {error}");
        assert!(!directory.0.exists(), "{options} created the database path");
    }
}

#[test]
fn open_options_reach_the_opened_database() {
    let directory = TestDirectory::new("applied");
    let db = open(
        &directory.database(),
        r#"{"durability":"sync_on_checkpoint","max_read_result_rows":2,"max_read_result_payload_bytes":8388608,"relational_monotonic_append_fast_path":true,"release_mapped_pages_after_search":true,"disk_capacity_policy":{"stop_percent":1,"warning_percent":2,"recovery_percent":3,"max_bytes":65536}}"#,
    )
    .unwrap();
    let applied = config(db);
    assert_eq!(applied.max_read_result_rows, Some(2));
    assert_eq!(applied.max_read_result_payload_bytes, Some(8_388_608));
    assert!(applied.relational_monotonic_append_fast_path);
    assert!(applied.release_mapped_pages_after_search);
    assert_eq!(
        applied.disk_capacity_policy,
        Some(hawdb::DiskCapacityPolicy::new(1, 2, 3, Some(65_536)).unwrap())
    );
    let branch = sql(db, "SHOW CURRENT BRANCH", json!([])).unwrap();
    let durability = branch["columns"]
        .as_array()
        .unwrap()
        .iter()
        .position(|column| column == "durability")
        .unwrap();
    assert_eq!(branch["rows"][0][durability], "sync_on_checkpoint");
    unsafe { hawdb_close(db) };

    // Options are per open: a reopen without options is power-loss safe again.
    let db = open(&directory.database(), "{}").unwrap();
    let branch = sql(db, "SHOW CURRENT BRANCH", json!([])).unwrap();
    assert_eq!(branch["rows"][0][durability], "sync_on_every_write");
    let defaults = config(db);
    assert_eq!(defaults.max_read_result_rows, None);
    assert!(!defaults.relational_monotonic_append_fast_path);
    assert!(!defaults.release_mapped_pages_after_search);
    unsafe { hawdb_close(db) };
}

#[test]
fn read_row_and_payload_budgets_refuse_instead_of_truncating() {
    let directory = TestDirectory::new("budgets");
    let db = open(&directory.database(), "{}").unwrap();
    sql(
        db,
        "CREATE TABLE events (id BIGINT PRIMARY KEY, body TEXT)",
        json!([]),
    )
    .unwrap();
    for id in 1..=3 {
        sql(
            db,
            "INSERT INTO events (id, body) VALUES ($1, $2)",
            json!([id, "x".repeat(4096)]),
        )
        .unwrap();
    }
    unsafe { hawdb_close(db) };

    let db = open(&directory.database(), r#"{"max_read_result_rows":2}"#).unwrap();
    assert_eq!(
        sql(
            db,
            "SELECT id FROM events WHERE id <= 2 ORDER BY id",
            json!([])
        )
        .unwrap()["rows"],
        json!([[1], [2]])
    );
    let error = sql(db, "SELECT id FROM events ORDER BY id", json!([])).unwrap_err();
    assert_eq!(error["kind"], "resource_budget_exceeded", "{error}");
    assert_eq!(error["resource_budget"]["budget"], 2, "{error}");
    unsafe { hawdb_close(db) };

    let db = open(
        &directory.database(),
        r#"{"max_read_result_payload_bytes":1024}"#,
    )
    .unwrap();
    assert_eq!(
        sql(db, "SELECT id FROM events ORDER BY id", json!([])).unwrap()["rows"],
        json!([[1], [2], [3]])
    );
    let error = sql(db, "SELECT body FROM events ORDER BY id", json!([])).unwrap_err();
    assert_eq!(error["kind"], "read_budget_exceeded", "{error}");
    unsafe { hawdb_close(db) };
}

#[test]
fn monotonic_append_fast_path_and_relaxed_durability_commits_survive_reopen() {
    let directory = TestDirectory::new("append");
    let db = open(
        &directory.database(),
        r#"{"durability":"sync_on_checkpoint","relational_monotonic_append_fast_path":true}"#,
    )
    .unwrap();
    sql(
        db,
        "CREATE TABLE log (id BIGINT PRIMARY KEY, body TEXT)",
        json!([]),
    )
    .unwrap();
    for id in 1..=64 {
        sql(
            db,
            "INSERT INTO log (id, body) VALUES ($1, $2)",
            json!([id, format!("event {id}")]),
        )
        .unwrap();
    }
    // Out-of-order and duplicate keys take the ordinary checked path.
    sql(
        db,
        "INSERT INTO log (id, body) VALUES (0, 'early')",
        json!([]),
    )
    .unwrap();
    let duplicate = sql(
        db,
        "INSERT INTO log (id, body) VALUES (7, 'again')",
        json!([]),
    );
    assert!(duplicate.is_err(), "duplicate primary key was accepted");
    unsafe { hawdb_close(db) };

    let db = open(&directory.database(), r#"{"read_only":true}"#).unwrap();
    assert_eq!(
        sql(
            db,
            "SELECT COUNT(*) AS n, MIN(id) AS lo, MAX(id) AS hi FROM log",
            json!([])
        )
        .unwrap()["rows"],
        json!([[65, 0, 64]])
    );
    unsafe { hawdb_close(db) };
}

fn cypher(
    db: *mut HawdbDatabase,
    text: &str,
    params: serde_json::Value,
) -> Result<serde_json::Value, serde_json::Value> {
    let params = params.to_string();
    let mut result = empty_buffer();
    let mut error = empty_buffer();
    let ok = unsafe {
        hawdb_query(
            db,
            text.as_ptr().cast(),
            text.len(),
            params.as_ptr().cast(),
            params.len(),
            &mut result,
            &mut error,
        )
    };
    let (result, error) = unsafe { (take(&mut result), take(&mut error)) };
    if ok {
        Ok(result.unwrap())
    } else {
        Err(error.unwrap())
    }
}

#[test]
fn deployment_profile_selects_defaults_and_allows_explicit_overrides() {
    let shared = applied(json!({"deployment_profile": "shared_host"})).unwrap();
    assert_eq!(shared, HawDBEmbeddedOpenOptions::new("unused"));

    let mobile = applied(json!({"deployment_profile": "mobile_embedded"})).unwrap();
    assert_eq!(mobile, HawDBEmbeddedOpenOptions::mobile("unused"));
    assert_eq!(mobile.config.max_read_result_rows, Some(512));

    let override_before = applied(json!({
        "max_read_result_rows": 128,
        "namespace_durability_anchor": "/tmp/hawdb-anchor",
        "deployment_profile": "mobile_embedded",
    }))
    .unwrap();
    let override_after = applied(json!({
        "deployment_profile": "mobile_embedded",
        "max_read_result_rows": 128,
        "namespace_durability_anchor": "/tmp/hawdb-anchor",
    }))
    .unwrap();
    assert_eq!(
        override_before.deployment_profile,
        hawdb::EmbeddedDeploymentProfile::MobileEmbedded
    );
    assert_eq!(override_before.config.max_read_result_rows, Some(128));
    assert_eq!(
        override_before.config.namespace_durability_anchor,
        Some(PathBuf::from("/tmp/hawdb-anchor"))
    );
    assert_eq!(override_before, override_after);

    let cleared = applied(json!({"namespace_durability_anchor": null})).unwrap();
    assert_eq!(cleared.config.namespace_durability_anchor, None);
}

#[test]
fn invalid_deployment_profile_and_anchor_fail_before_touching_disk() {
    let directory = TestDirectory::new("invalid-profile-anchor");
    for (options, needle) in [
        (
            json!({"deployment_profile": "desktop"}),
            "\"deployment_profile\" must be",
        ),
        (
            json!({"deployment_profile": null}),
            "\"deployment_profile\" must be",
        ),
        (
            json!({"deployment_profile": 1}),
            "\"deployment_profile\" must be",
        ),
        (
            json!({"namespace_durability_anchor": ""}),
            "\"namespace_durability_anchor\" must be",
        ),
        (
            json!({"namespace_durability_anchor": 42}),
            "\"namespace_durability_anchor\" must be",
        ),
        (
            json!({"namespace_durability_anchor": true}),
            "\"namespace_durability_anchor\" must be",
        ),
    ] {
        let error = open(&directory.database(), &options.to_string()).unwrap_err();
        assert_eq!(error["kind"], "invalid_argument", "{options}: {error}");
        assert!(
            error["message"].as_str().unwrap_or("").contains(needle),
            "{options}: {error}"
        );
        assert!(!directory.0.exists(), "{options} created the database path");
    }
}

#[test]
fn invalid_anchor_paths_refuse_before_creating_database() {
    let directory = TestDirectory::new("bad-anchor-paths");
    std::fs::create_dir_all(&directory.0).unwrap();
    let regular_file = directory.0.join("not-a-dir");
    std::fs::write(&regular_file, b"file").unwrap();
    let unrelated = directory.0.join("unrelated");
    std::fs::create_dir_all(&unrelated).unwrap();
    let missing = directory.0.join("missing");
    let database = directory.database();

    for anchor in [&missing, &regular_file, &unrelated] {
        let options = json!({"namespace_durability_anchor": anchor.to_str().unwrap()});
        let error = open(&database, &options.to_string()).unwrap_err();
        let message = error["message"].as_str().unwrap_or("");
        assert!(
            !message.contains("unknown open option"),
            "anchor rejected only as unknown option: {error}"
        );
        assert!(
            !database.exists(),
            "database path was created for invalid anchor {}",
            anchor.display()
        );
    }
}

#[cfg(unix)]
#[test]
fn anchored_open_export_import_and_reopen_work_below_execute_only_parent() {
    use std::os::unix::fs::PermissionsExt;

    let directory = TestDirectory::new("anchored-sandbox");
    let outer = directory.0.join("unreadable-outer");
    let app_files = outer.join("app-files");
    std::fs::create_dir_all(&app_files).unwrap();

    struct RestoreMode(PathBuf, std::fs::Permissions);
    impl Drop for RestoreMode {
        fn drop(&mut self) {
            let _ = std::fs::set_permissions(&self.0, self.1.clone());
        }
    }
    let original_mode = std::fs::metadata(&outer).unwrap().permissions();
    std::fs::set_permissions(&outer, std::fs::Permissions::from_mode(0o111)).unwrap();
    let _restore = RestoreMode(outer.clone(), original_mode);
    // Root or CAP_DAC_OVERRIDE can still enumerate an execute-only directory.
    if std::fs::read_dir(&outer).is_ok() {
        return;
    }

    let db_path = app_files.join("graph");
    assert!(
        open(&db_path, "{}").is_err(),
        "unanchored open must fail when outer directory is execute-only"
    );

    let options = json!({
        "deployment_profile": "mobile_embedded",
        "namespace_durability_anchor": app_files.to_str().unwrap(),
    })
    .to_string();
    let db = open(&db_path, &options).unwrap();
    assert_eq!(config(db).max_read_result_rows, Some(512));
    sql(
        db,
        "CREATE TABLE notes (id BIGINT PRIMARY KEY, body TEXT)",
        json!([]),
    )
    .unwrap();
    sql(
        db,
        "INSERT INTO notes (id, body) VALUES ($1, $2)",
        json!([1, "anchored"]),
    )
    .unwrap();
    cypher(db, "CREATE (:Note {body: $body})", json!({"body": "graph"})).unwrap();

    let dump_path = app_files.join("dump");
    let mut report = empty_buffer();
    let mut error = empty_buffer();
    let export_ok = unsafe {
        hawdb_export(
            db,
            dump_path.to_str().unwrap().as_ptr().cast(),
            dump_path.to_str().unwrap().len(),
            &mut report,
            &mut error,
        )
    };
    let (report, error) = unsafe { (take(&mut report), take(&mut error)) };
    assert!(export_ok, "export failed: {error:?}");
    assert!(report.is_some());
    unsafe { hawdb_close(db) };

    let ro_options = json!({
        "read_only": true,
        "namespace_durability_anchor": app_files.to_str().unwrap(),
    })
    .to_string();
    let reopened = open(&db_path, &ro_options).unwrap();
    assert_eq!(
        sql(reopened, "SELECT body FROM notes WHERE id = 1", json!([])).unwrap()["rows"],
        json!([["anchored"]])
    );
    assert_eq!(
        cypher(reopened, "MATCH (n:Note) RETURN n.body", json!({})).unwrap()["rows"],
        json!([["graph"]])
    );
    unsafe { hawdb_close(reopened) };

    let imported_path = app_files.join("imported");
    let mut report = empty_buffer();
    let mut error = empty_buffer();
    let import_ok = unsafe {
        hawdb_import(
            dump_path.to_str().unwrap().as_ptr().cast(),
            dump_path.to_str().unwrap().len(),
            imported_path.to_str().unwrap().as_ptr().cast(),
            imported_path.to_str().unwrap().len(),
            &mut report,
            &mut error,
        )
    };
    let (report, error) = unsafe { (take(&mut report), take(&mut error)) };
    assert!(import_ok, "import failed: {error:?}");
    assert!(report.is_some());

    let imported = open(&imported_path, &ro_options).unwrap();
    assert_eq!(
        sql(imported, "SELECT body FROM notes WHERE id = 1", json!([])).unwrap()["rows"],
        json!([["anchored"]])
    );
    assert_eq!(
        cypher(imported, "MATCH (n:Note) RETURN n.body", json!({})).unwrap()["rows"],
        json!([["graph"]])
    );
    unsafe { hawdb_close(imported) };
}

#[test]
fn storage_upgrade_policy_option_validates_and_maps() {
    let dir = TestDirectory::new("upgrade-policy");
    let db_path = dir.database();
    let backup_dir = dir.0.join("backups");

    // Valid values.
    let db = open(&db_path, r#"{"storage_upgrade_policy": "upgrade"}"#).unwrap();
    unsafe { hawdb_close(db) };
    let db = open(&db_path, r#"{"storage_upgrade_policy": "refuse"}"#).unwrap();
    unsafe { hawdb_close(db) };
    let opts = json!({
        "storage_upgrade_policy": {
            "backup_then_upgrade": { "backup_dir": backup_dir.to_str().unwrap() }
        }
    })
    .to_string();
    let db = open(&db_path, &opts).unwrap();
    unsafe { hawdb_close(db) };

    // Invalid forms fail before opening.
    for bad in [
        r#"{"storage_upgrade_policy": "invalid"}"#,
        r#"{"storage_upgrade_policy": 42}"#,
        r#"{"storage_upgrade_policy": {}}"#,
        r#"{"storage_upgrade_policy": {"backup_then_upgrade": {}}}"#,
        r#"{"storage_upgrade_policy": {"backup_then_upgrade": {"backup_dir": ""}}}"#,
        r#"{"storage_upgrade_policy": {"backup_then_upgrade": {"backup_dir": "/tmp", "extra": true}}}"#,
    ] {
        let error = open(&db_path, bad).unwrap_err();
        assert_eq!(error["kind"], "invalid_argument", "{bad}: {error}");
    }
}

#[test]
fn index_and_residency_modes_are_explicit_and_independent() {
    use hawdb::{RelationalIndexMode, StorageResidencyMode};
    for (name, expected) in [
        ("materialized", RelationalIndexMode::Materialized),
        ("shadow", RelationalIndexMode::Shadow),
        ("demand_paged", RelationalIndexMode::DemandPaged),
        ("authoritative", RelationalIndexMode::Authoritative),
    ] {
        let open = applied(json!({"relational_index_mode": name})).unwrap();
        assert_eq!(open.config.relational_index_mode, expected);
        assert_eq!(
            open.config.storage_residency_mode,
            StorageResidencyMode::Auto
        );
    }
    for (name, expected) in [
        ("auto", StorageResidencyMode::Auto),
        ("materialized", StorageResidencyMode::Materialized),
        ("out_of_core", StorageResidencyMode::OutOfCore),
    ] {
        let open = applied(json!({"storage_residency_mode": name})).unwrap();
        assert_eq!(open.config.storage_residency_mode, expected);
        assert_eq!(
            open.config.relational_index_mode,
            RelationalIndexMode::Materialized
        );
    }
    for key in ["relational_index_mode", "storage_residency_mode"] {
        for invalid in [json!(true), json!(null), json!("typo")] {
            assert!(applied(json!({(key): invalid})).is_err());
        }
    }
}
