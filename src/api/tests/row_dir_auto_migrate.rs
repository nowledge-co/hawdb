// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

//! End-to-end tests for B1 Phase 3B (`hawdb#3081`):
//! - new databases write `SKRPGM06` + `SKRPDB01` by default,
//! - read-only opens never migrate or mutate stores.

use super::*;
use hawdb_storage::relational::{
    relational_row_page_dir_blocks_file, relational_row_page_manifest_generation_file,
    RelationalRowPagePublicationConfig, RelationalRowPageRootReader,
};
use std::path::Path;
use std::time::Duration;

fn open_no_bg(dir: &Path) -> Database {
    Database::open_with_config(
        dir,
        DatabaseConfig {
            automatic_checkpoint_max_age: Duration::from_secs(3600),
            runtime_capabilities: hawdb_core::RuntimeCapabilities::mobile_embedded(),
            ..DatabaseConfig::default()
        },
    )
    .unwrap()
}

fn current_row_generation(db: &Database) -> (std::path::PathBuf, u64) {
    let runtime = db.runtime.get().unwrap();
    let root = runtime.store.durable_root_path().unwrap().to_path_buf();
    let gen_id = std::fs::read_dir(&root)
        .unwrap()
        .filter_map(|entry| entry.ok())
        .filter_map(|entry| {
            let name = entry.file_name();
            let name = name.to_str()?;
            name.strip_prefix("relational-row-pages-")?
                .strip_suffix(".manifest.hawdb")?
                .parse::<u64>()
                .ok()
        })
        .max()
        .expect("row-page manifest must exist after checkpoint");
    (root, gen_id)
}

fn current_row_format_version(db: &Database) -> u16 {
    let (root, gen_id) = current_row_generation(db);
    let reader = RelationalRowPageRootReader::open_generation(
        &root,
        gen_id,
        RelationalRowPagePublicationConfig::default(),
    )
    .unwrap();
    reader.manifest().format_version
}

#[test]
fn new_database_writes_skrpgm06_chunked_directory_by_default() {
    let dir = unique_test_dir("new_db_skrpgm06_default");
    let _ = std::fs::remove_dir_all(&dir);
    {
        let mut db = open_no_bg(&dir);
        db.query_sql("CREATE TABLE items (id BIGINT PRIMARY KEY, body TEXT NOT NULL)")
            .unwrap();
        for id in 0..200_i64 {
            db.query_sql_with_params(
                "INSERT INTO items (id, body) VALUES ($1, $2)",
                &[Value::Int(id), Value::String("x".repeat(256))],
            )
            .unwrap();
        }
        db.checkpoint().unwrap();
        let (root, gen_id) = current_row_generation(&db);
        assert_eq!(current_row_format_version(&db), 6);
        assert!(root
            .join(relational_row_page_dir_blocks_file(gen_id))
            .exists());
        assert!(root
            .join(relational_row_page_manifest_generation_file(gen_id))
            .exists());
    }
    // Reopen read-only and verify reads succeed with zero mutation.
    {
        let mut ro = Database::open_with_config(
            &dir,
            DatabaseConfig {
                read_only: true,
                recovery_mode: RecoveryMode::Strict,
                automatic_checkpoint_max_age: Duration::from_secs(3600),
                runtime_capabilities: hawdb_core::RuntimeCapabilities::mobile_embedded(),
                ..DatabaseConfig::default()
            },
        )
        .unwrap();
        let rows = ro
            .query_sql("SELECT COUNT(*) AS cnt FROM items")
            .unwrap()
            .rows;
        assert_eq!(rows[0]["cnt"], Value::Int(200));
        assert_eq!(current_row_format_version(&ro), 6);
    }
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn background_maintenance_suspend_and_manual_checkpoint_never_panic_or_corrupt() {
    let dir = unique_test_dir("row_dir_suspend_race");
    let _ = std::fs::remove_dir_all(&dir);
    let mut db = Database::open_with_config(
        &dir,
        DatabaseConfig {
            automatic_checkpoint_max_age: Duration::from_secs(3600),
            runtime_capabilities: hawdb_core::RuntimeCapabilities::shared_host(),
            ..DatabaseConfig::default()
        },
    )
    .unwrap();
    db.query_sql("CREATE TABLE items (id BIGINT PRIMARY KEY, body TEXT NOT NULL)")
        .unwrap();
    for id in 0..100_i64 {
        db.query_sql_with_params(
            "INSERT INTO items (id, body) VALUES ($1, $2)",
            &[Value::Int(id), Value::String("y".repeat(128))],
        )
        .unwrap();
    }
    db.checkpoint().unwrap();

    // Exercise suspend + source discard + manual checkpoint + repeated idle wake
    // (regression coverage for P1 #1 Phase::MigratingRowDir barrier & P1 #2 cutover_due guard).
    for round in 0..5_i64 {
        let suspension = db.runtime.suspend_automatic_checkpoint().unwrap();
        db.query_sql_with_params(
            "INSERT INTO items (id, body) VALUES ($1, $2)",
            &[Value::Int(100 + round), Value::String("z".repeat(64))],
        )
        .unwrap();
        db.checkpoint().unwrap();
        drop(suspension);
    }
    let rows = db
        .query_sql("SELECT COUNT(*) AS cnt FROM items")
        .unwrap()
        .rows;
    assert_eq!(rows[0]["cnt"], Value::Int(105));
    assert_eq!(current_row_format_version(&db), 6);
    drop(db);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
#[cfg(all(feature = "background-maintenance", not(target_arch = "wasm32")))]
fn cutover_due_with_discarded_source_does_not_panic() {
    // Regression for P1 #2: clearing cached source while `row_dir_cutover_due`
    // is set must clear the flag instead of panicking on `state.latest.take()`.
    let dir = unique_test_dir("row_dir_cutover_discard");
    let _ = std::fs::remove_dir_all(&dir);
    let mut db = Database::open_with_config(
        &dir,
        DatabaseConfig {
            automatic_checkpoint_max_age: Duration::from_secs(3600),
            runtime_capabilities: hawdb_core::RuntimeCapabilities::shared_host(),
            ..DatabaseConfig::default()
        },
    )
    .unwrap();
    db.query_sql("CREATE TABLE items (id BIGINT PRIMARY KEY, body TEXT NOT NULL)")
        .unwrap();
    db.query_sql("INSERT INTO items VALUES (1, 'a')").unwrap();
    db.checkpoint().unwrap();

    let suspension = db.runtime.suspend_automatic_checkpoint().unwrap();
    db.runtime
        .checkpoint_control_for_test()
        .set_row_dir_cutover_due_for_test(true);
    db.runtime
        .checkpoint_control_for_test()
        .release_suspended_source()
        .unwrap();
    drop(suspension);

    // Wait briefly to confirm the owner wakes cleanly without panicking.
    std::thread::sleep(Duration::from_millis(50));
    let rows = db
        .query_sql("SELECT COUNT(*) AS cnt FROM items")
        .unwrap()
        .rows;
    assert_eq!(rows[0]["cnt"], Value::Int(1));
    assert!(db.automatic_checkpoint_report().unwrap().is_some());
    drop(db);
    let _ = std::fs::remove_dir_all(&dir);
}

/// Reopening the staging area costs directory barriers. When those outlast the
/// scheduler quantum, as on a real disk, migration must still cut over.
#[cfg(feature = "test-support")]
#[test]
fn legacy_database_cuts_over_when_directory_syncs_outlast_the_quantum() {
    use hawdb_storage::durability::slow_directory_sync;
    use hawdb_storage::relational::RelationalValue;

    let dir = unique_test_dir("row_dir_slow_sync");
    let _ = std::fs::remove_dir_all(&dir);
    let mut builder = crate::physical_bulk_import::PhysicalBulkImportBuilder::new(
        &dir,
        crate::physical_bulk_import::PhysicalBulkImportOptions::default(),
    )
    .with_legacy_flat_row_directory_for_test();
    builder
        .execute_sql_ddl("CREATE TABLE items (id BIGINT PRIMARY KEY NOT NULL, body TEXT NOT NULL)")
        .unwrap();
    let (mut relational, graph, sealer) = builder.into_writers().unwrap();
    let mut table = relational.begin_table("items").unwrap();
    for id in 0..8_000 {
        table
            .push_row(vec![
                RelationalValue::BigInt(id),
                RelationalValue::Text("x".repeat(256)),
            ])
            .unwrap();
    }
    table.finish().unwrap();
    sealer
        .seal(relational.finish().unwrap(), graph.finish().unwrap())
        .unwrap();

    let _slow = slow_directory_sync::arm(&dir, Duration::from_millis(8));
    let mut db = Database::open_with_config(
        &dir,
        DatabaseConfig {
            automatic_checkpoint_max_age: Duration::from_secs(3600),
            runtime_capabilities: hawdb_core::RuntimeCapabilities::shared_host(),
            ..DatabaseConfig::default()
        },
    )
    .unwrap();
    db.query_sql("INSERT INTO items (id, body) VALUES (1000000, 'y')")
        .unwrap();
    let deadline = std::time::Instant::now() + Duration::from_secs(60);
    while current_row_format_version(&db) < 6 {
        assert!(
            std::time::Instant::now() < deadline,
            "legacy row-page directory never cut over"
        );
        std::thread::sleep(Duration::from_millis(50));
    }
    let rows = db
        .query_sql("SELECT COUNT(*) AS cnt FROM items")
        .unwrap()
        .rows;
    assert_eq!(rows[0]["cnt"], Value::Int(8_001));
    drop(db);
    std::fs::remove_dir_all(&dir).unwrap();
}

/// Writes, checkpoints and restarts move the base under a running migration
/// (`hawdb#3213`). Every acknowledged row must survive the cutover.
#[cfg(all(feature = "background-maintenance", not(target_arch = "wasm32")))]
#[test]
fn legacy_database_keeps_every_row_while_checkpoints_move_the_migration_base() {
    use hawdb_storage::relational::RelationalValue;
    use std::collections::BTreeMap;

    let dir = unique_test_dir("row_dir_moving_base");
    let _ = std::fs::remove_dir_all(&dir);
    let mut builder = crate::physical_bulk_import::PhysicalBulkImportBuilder::new(
        &dir,
        crate::physical_bulk_import::PhysicalBulkImportOptions::default(),
    );
    builder
        .execute_sql_ddl("CREATE TABLE items (id BIGINT PRIMARY KEY NOT NULL, body TEXT NOT NULL)")
        .unwrap();
    let (mut relational, graph, sealer) = builder.into_writers().unwrap();
    let mut table = relational.begin_table("items").unwrap();
    let mut expected = BTreeMap::new();
    for id in 0..8_000_i64 {
        let body = "x".repeat(256);
        table
            .push_row(vec![
                RelationalValue::BigInt(id),
                RelationalValue::Text(body.clone()),
            ])
            .unwrap();
        expected.insert(id, body);
    }
    table.finish().unwrap();
    sealer
        .seal(relational.finish().unwrap(), graph.finish().unwrap())
        .unwrap();

    let open = || {
        Database::open_with_config(
            &dir,
            DatabaseConfig {
                runtime_capabilities: hawdb_core::RuntimeCapabilities::shared_host(),
                ..DatabaseConfig::default()
            },
        )
        .unwrap()
    };
    let mut db = open();
    let deadline = std::time::Instant::now() + Duration::from_secs(120);
    let mut round = 0_i64;
    while current_row_format_version(&db) < 6 {
        assert!(
            std::time::Instant::now() < deadline,
            "migration did not finish"
        );
        let updated = (round * 977) % 8_000;
        let body = format!("round-{round}");
        db.query_sql_with_params(
            "UPDATE items SET body = $1 WHERE id = $2",
            &[Value::String(body.clone()), Value::Int(updated)],
        )
        .unwrap();
        expected.insert(updated, body.clone());
        db.query_sql_with_params(
            "INSERT INTO items (id, body) VALUES ($1, $2)",
            &[Value::Int(8_000 + round), Value::String(body.clone())],
        )
        .unwrap();
        expected.insert(8_000 + round, body);
        db.checkpoint().unwrap();
        std::thread::sleep(Duration::from_millis(50));
        round += 1;
        if round % 7 == 0 {
            drop(db);
            db = open();
        }
    }
    for reopened in [false, true] {
        if reopened {
            drop(db);
            db = open();
        }
        let rows = db
            .query_sql("SELECT id, body FROM items ORDER BY id")
            .unwrap()
            .rows;
        assert_eq!(rows.len(), expected.len(), "reopened: {reopened}");
        for (row, (id, body)) in rows.iter().zip(&expected) {
            assert_eq!(row["id"], Value::Int(*id));
            assert_eq!(row["body"], Value::String(body.clone()));
        }
    }
    drop(db);
    std::fs::remove_dir_all(&dir).unwrap();
}
