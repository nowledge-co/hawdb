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
