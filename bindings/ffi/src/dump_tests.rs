// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

use super::*;
use std::path::Path;
use std::sync::atomic::{AtomicU64, Ordering};

static NEXT_DIRECTORY: AtomicU64 = AtomicU64::new(1);

struct TestDirectory(PathBuf);

impl TestDirectory {
    fn new(name: &str) -> Self {
        let path = std::env::temp_dir().join(format!(
            "hawdb-ffi-dump-{name}-{}-{}",
            std::process::id(),
            NEXT_DIRECTORY.fetch_add(1, Ordering::Relaxed)
        ));
        let _ = std::fs::remove_dir_all(&path);
        std::fs::create_dir_all(&path).unwrap();
        Self(path)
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

fn open(path: &Path) -> *mut HawdbDatabase {
    let path = path.to_str().unwrap();
    let mut error = empty_buffer();
    let db = unsafe { hawdb_open(path.as_ptr().cast(), path.len(), ptr::null(), 0, &mut error) };
    assert!(!db.is_null(), "{:?}", unsafe { take(&mut error) });
    db
}

fn sql(db: *mut HawdbDatabase, text: &str, params: serde_json::Value) -> serde_json::Value {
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
    assert!(ok, "{text}: {error:?}");
    result.unwrap()
}

fn export(
    db: *mut HawdbDatabase,
    destination: &Path,
) -> Result<serde_json::Value, serde_json::Value> {
    let destination = destination.to_str().unwrap();
    let mut report = empty_buffer();
    let mut error = empty_buffer();
    let ok = unsafe {
        hawdb_export(
            db,
            destination.as_ptr().cast(),
            destination.len(),
            &mut report,
            &mut error,
        )
    };
    let (report, error) = unsafe { (take(&mut report), take(&mut error)) };
    if ok {
        assert!(error.is_none());
        Ok(report.unwrap())
    } else {
        assert!(report.is_none());
        Err(error.unwrap())
    }
}

fn import(source: &Path, destination: &Path) -> Result<serde_json::Value, serde_json::Value> {
    let (source, destination) = (source.to_str().unwrap(), destination.to_str().unwrap());
    let mut report = empty_buffer();
    let mut error = empty_buffer();
    let ok = unsafe {
        hawdb_import(
            source.as_ptr().cast(),
            source.len(),
            destination.as_ptr().cast(),
            destination.len(),
            &mut report,
            &mut error,
        )
    };
    let (report, error) = unsafe { (take(&mut report), take(&mut error)) };
    if ok {
        assert!(error.is_none());
        Ok(report.unwrap())
    } else {
        assert!(report.is_none());
        Err(error.unwrap())
    }
}

#[test]
fn format_versions_match_the_engine() {
    assert_eq!(hawdb_format_version(), hawdb::PERSISTENT_FORMAT_VERSION);
    assert_eq!(
        hawdb_dump_format_version(),
        u32::from(hawdb::LOGICAL_DUMP_FORMAT_VERSION)
    );
}

#[test]
fn export_and_import_round_trip_with_json_reports() {
    let directory = TestDirectory::new("round-trip");
    let db = open(&directory.0.join("source"));
    sql(
        db,
        "CREATE TABLE t (id BIGINT PRIMARY KEY, body TEXT, blob BYTEA)",
        serde_json::json!([]),
    );
    sql(
        db,
        "INSERT INTO t (id, body, blob) VALUES ($1, $2, $3), ($4, $5, $6)",
        serde_json::json!([
            9223372036854775807i64, "最大", {"$binary": "AP8="},
            -9223372036854775808i64, "最小", null
        ]),
    );
    let dump = directory.0.join("dump");
    let exported = export(db, &dump).unwrap();
    assert_eq!(exported["table_count"], 2);
    assert_eq!(exported["table_row_count"], 3);
    assert_eq!(exported["dump_format_version"], 1);
    assert_eq!(
        exported["persistent_format_version"],
        hawdb_format_version()
    );
    assert_eq!(exported["branch"], "main");
    assert!(exported["manifest_sha256"].as_str().unwrap().len() == 64);
    unsafe { hawdb_close(db) };

    let imported_path = directory.0.join("imported");
    let imported = import(&dump, &imported_path).unwrap();
    assert_eq!(imported["table_row_count"], 3);
    assert_eq!(imported["manifest_sha256"], exported["manifest_sha256"]);
    assert_eq!(imported["source_hawdb_version"], exported["hawdb_version"]);
    let db = open(&imported_path);
    assert_eq!(
        sql(
            db,
            "SELECT id, body, blob FROM t ORDER BY id",
            serde_json::json!([])
        )["rows"],
        serde_json::json!([
            [-9223372036854775808i64, "最小", null],
            [9223372036854775807i64, "最大", {"$binary": "AP8="}]
        ])
    );

    // The destination already exists now.
    let error = import(&dump, &imported_path).unwrap_err();
    assert_eq!(error["kind"], "storage");
    let error = export(db, &dump).unwrap_err();
    assert_eq!(error["kind"], "storage");
    unsafe { hawdb_close(db) };
}

/// A host's migration records survive the C ABI path, which has no registry
/// to pass: the host's own open verifies them.
#[test]
fn host_system_schema_records_survive_export_and_import() {
    let directory = TestDirectory::new("ledger");
    let registry = hawdb::SchemaMigrationRegistry::new(
        "example.host",
        [hawdb::SchemaMigration::new(
            1,
            "create_host",
            ["CREATE TABLE host (id BIGINT PRIMARY KEY, body TEXT)"],
        )],
    );
    let source = directory.0.join("source");
    {
        hawdb_binding_zstd::install();
        let mut database = hawdb::Database::open(&source).unwrap();
        database.apply_schema_migration_registry(&registry).unwrap();
        database
            .query_sql("INSERT INTO host (id, body) VALUES (1, 'kept')")
            .unwrap();
    }
    let dump = directory.0.join("dump");
    let db = open(&source);
    export(db, &dump).unwrap();
    unsafe { hawdb_close(db) };
    let imported = directory.0.join("imported");
    import(&dump, &imported).unwrap();
    hawdb_binding_zstd::install();
    let mut database = hawdb::Database::open(&imported).unwrap();
    let report = database.apply_schema_migration_registry(&registry).unwrap();
    assert!(report.applied_versions.is_empty());
    assert_eq!(report.previous_version, 1);
    let output = database.query_sql("SELECT body FROM host").unwrap();
    assert_eq!(
        output.value_rows().next().unwrap().first(),
        Some(&hawdb::Value::String("kept".to_string()))
    );
}

#[test]
fn errors_use_the_engine_kinds() {
    let directory = TestDirectory::new("errors");
    let db = open(&directory.0.join("source"));
    sql(
        db,
        "CREATE TABLE ev (s TEXT NOT NULL, n BIGINT NOT NULL) \
         WITH (storage_mode = 'strict_append', partition_key = 's', order_key = 'n')",
        serde_json::json!([]),
    );
    let destination = directory.0.join("refused");
    let error = export(db, &destination).unwrap_err();
    assert_eq!(error["kind"], "semantic", "{error}");
    assert!(!destination.exists());

    let mut report = empty_buffer();
    let mut error = empty_buffer();
    let ok = unsafe { hawdb_export(ptr::null_mut(), ptr::null(), 0, &mut report, &mut error) };
    assert!(!ok);
    assert_eq!(
        unsafe { take(&mut error) }.unwrap()["kind"],
        "invalid_argument"
    );
    let ok = unsafe { hawdb_export(db, ptr::null(), 0, &mut report, &mut error) };
    assert!(!ok);
    assert_eq!(
        unsafe { take(&mut error) }.unwrap()["kind"],
        "invalid_argument"
    );
    let invalid = [0xffu8, 0xfe];
    let ok = unsafe {
        hawdb_import(
            invalid.as_ptr().cast(),
            invalid.len(),
            invalid.as_ptr().cast(),
            invalid.len(),
            &mut report,
            &mut error,
        )
    };
    assert!(!ok);
    assert_eq!(
        unsafe { take(&mut error) }.unwrap()["kind"],
        "invalid_argument"
    );

    // A dump from a newer HawDB is a typed compatibility refusal.
    let fresh = open(&directory.0.join("fresh"));
    let dump = directory.0.join("dump");
    export(fresh, &dump).unwrap();
    unsafe { hawdb_close(fresh) };
    let manifest = dump.join("manifest.json");
    let text = std::fs::read_to_string(&manifest)
        .unwrap()
        .replace("\"dump_format_version\": 1", "\"dump_format_version\": 999");
    std::fs::write(&manifest, text).unwrap();
    let error = import(&dump, &directory.0.join("newer")).unwrap_err();
    assert_eq!(error["kind"], "unsupported_storage_format", "{error}");
    assert!(error["message"].as_str().unwrap().contains("999"));
    assert!(!directory.0.join("newer").exists());

    // A damaged dump is an integrity failure.
    std::fs::write(&manifest, b"{\"format\": \"something else\"}").unwrap();
    let error = import(&dump, &directory.0.join("damaged")).unwrap_err();
    assert_eq!(error["kind"], "storage_integrity", "{error}");
    unsafe { hawdb_close(db) };
}

fn verify(path: &Path) -> Result<serde_json::Value, serde_json::Value> {
    let path = path.to_str().unwrap();
    let mut report = empty_buffer();
    let mut error = empty_buffer();
    let ok =
        unsafe { hawdb_verify_dump(path.as_ptr().cast(), path.len(), &mut report, &mut error) };
    let (report, error) = unsafe { (take(&mut report), take(&mut error)) };
    if ok {
        assert!(error.is_none());
        Ok(report.unwrap())
    } else {
        assert!(report.is_none());
        Err(error.unwrap())
    }
}

fn confirm(path: &Path) -> Result<(), serde_json::Value> {
    let path = path.to_str().unwrap();
    let mut error = empty_buffer();
    let ok =
        unsafe { hawdb_confirm_dump_publication(path.as_ptr().cast(), path.len(), &mut error) };
    let error = unsafe { take(&mut error) };
    if ok {
        assert!(error.is_none());
        Ok(())
    } else {
        Err(error.unwrap())
    }
}

#[test]
fn verify_and_confirm_reconcile_a_publication() {
    let directory = TestDirectory::new("reconcile");
    let db = open(&directory.0.join("source"));
    sql(
        db,
        "CREATE TABLE t (id BIGINT PRIMARY KEY)",
        serde_json::json!([]),
    );
    sql(
        db,
        "INSERT INTO t (id) VALUES ($1), ($2)",
        serde_json::json!([1, 2]),
    );
    let dump = directory.0.join("dump");
    let exported = export(db, &dump).unwrap();
    unsafe { hawdb_close(db) };

    confirm(&dump).unwrap();
    confirm(&dump).unwrap();
    let verified = verify(&dump).unwrap();
    for field in [
        "dump_format_version",
        "branch",
        "commit_epoch",
        "table_count",
        "table_row_count",
        "node_count",
        "relationship_count",
        "file_count",
        "total_bytes",
        "manifest_sha256",
    ] {
        assert_eq!(verified[field], exported[field], "{field}");
    }
    assert_eq!(verified["source_hawdb_version"], exported["hawdb_version"]);

    let imported = directory.0.join("imported");
    import(&dump, &imported).unwrap();
    confirm(&imported).unwrap();

    let error = confirm(&directory.0.join("absent")).unwrap_err();
    assert_eq!(error["kind"], "storage", "{error}");
    let mut error = empty_buffer();
    let ok = unsafe { hawdb_confirm_dump_publication(ptr::null(), 0, &mut error) };
    assert!(!ok);
    assert_eq!(
        unsafe { take(&mut error) }.unwrap()["kind"],
        "invalid_argument"
    );

    // Damage is an integrity failure, and verification wrote nothing.
    let table = std::fs::read_dir(dump.join("data"))
        .unwrap()
        .next()
        .unwrap()
        .unwrap()
        .path();
    let mut bytes = std::fs::read(&table).unwrap();
    bytes[0] ^= 0x20;
    std::fs::write(&table, &bytes).unwrap();
    let error = verify(&dump).unwrap_err();
    assert_eq!(error["kind"], "storage_integrity", "{error}");
    assert_eq!(std::fs::read(&table).unwrap(), bytes);
}

#[test]
fn import_installs_compression_backend_in_fresh_process() {
    const TEST: &str = "dump_tests::import_installs_compression_backend_in_fresh_process";
    const DUMP_ENV: &str = "HAWDB_FFI_TEST_FRESH_IMPORT_DUMP";
    const DEST_ENV: &str = "HAWDB_FFI_TEST_FRESH_IMPORT_DEST";

    if let (Some(dump_path), Some(dest_path)) =
        (std::env::var_os(DUMP_ENV), std::env::var_os(DEST_ENV))
    {
        // First HawDB call in this process; must not open a database or call install() first.
        let report = import(Path::new(&dump_path), Path::new(&dest_path))
            .expect("hawdb_import should install compression backend in a fresh process");
        assert!(report["table_row_count"].as_u64().unwrap() >= 2, "{report}");
        assert_eq!(report["node_count"], 1, "{report}");
        return;
    }

    let directory = TestDirectory::new("fresh-import");
    let db = open(&directory.0.join("source"));
    sql(
        db,
        "CREATE TABLE t (id BIGINT PRIMARY KEY, body TEXT)",
        serde_json::json!([]),
    );
    sql(
        db,
        "INSERT INTO t (id, body) VALUES ($1, $2), ($3, $4)",
        serde_json::json!([1, "one", 2, "two"]),
    );
    let create_node = "CREATE (:Note {body: 'fresh'})";
    let mut result = empty_buffer();
    let mut error = empty_buffer();
    let ok = unsafe {
        hawdb_query(
            db,
            create_node.as_ptr().cast(),
            create_node.len(),
            ptr::null(),
            0,
            &mut result,
            &mut error,
        )
    };
    let (_, error) = unsafe { (take(&mut result), take(&mut error)) };
    assert!(ok, "{create_node}: {error:?}");

    let dump_path = directory.0.join("dump");
    export(db, &dump_path).unwrap();
    unsafe { hawdb_close(db) };

    let imported_path = directory.0.join("imported");
    let output = std::process::Command::new(std::env::current_exe().unwrap())
        .args([TEST, "--exact", "--nocapture"])
        .env(DUMP_ENV, &dump_path)
        .env(DEST_ENV, &imported_path)
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "fresh-process hawdb_import failed (status {}):\nstdout:\n{}\nstderr:\n{}",
        output.status,
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );

    let imported = open(&imported_path);
    assert_eq!(
        sql(
            imported,
            "SELECT id, body FROM t ORDER BY id",
            serde_json::json!([])
        )["rows"],
        serde_json::json!([[1, "one"], [2, "two"]])
    );
    let read_node = "MATCH (n:Note) RETURN n.body AS body";
    let mut result = empty_buffer();
    let mut error = empty_buffer();
    let ok = unsafe {
        hawdb_query(
            imported,
            read_node.as_ptr().cast(),
            read_node.len(),
            ptr::null(),
            0,
            &mut result,
            &mut error,
        )
    };
    let (result, error) = unsafe { (take(&mut result), take(&mut error)) };
    assert!(ok, "{read_node}: {error:?}");
    assert_eq!(result.unwrap()["rows"], serde_json::json!([["fresh"]]));
    unsafe { hawdb_close(imported) };
}
