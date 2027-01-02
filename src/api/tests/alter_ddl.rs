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

use super::*;
use crate::ConcurrentDatabase;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};

struct ScratchDir(PathBuf);

impl ScratchDir {
    fn new(prefix: &str) -> Self {
        static NEXT_ID: AtomicU64 = AtomicU64::new(0);
        let id = NEXT_ID.fetch_add(1, Ordering::Relaxed);
        let path = std::env::temp_dir().join(format!("hawdb_{prefix}_{}_{id}", std::process::id()));
        let _ = std::fs::remove_dir_all(&path);
        std::fs::create_dir_all(&path).unwrap();
        Self(path)
    }

    fn path(&self) -> &std::path::Path {
        &self.0
    }
}

impl Drop for ScratchDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn open_alter_ddl_db(path: &std::path::Path, config: Option<&DatabaseConfig>) -> Database {
    match config {
        Some(config) => Database::open_with_config(path, config.clone()).unwrap(),
        None => Database::open(path).unwrap(),
    }
}

#[test]
fn alter_table_rename_table_rename_column_and_drop_column_lifecycle() {
    let mut db = Database::new();
    db.query_sql(
        "CREATE TABLE items (id BIGINT PRIMARY KEY, code TEXT NOT NULL, note TEXT, score BIGINT)",
    )
    .unwrap();
    db.query_sql("CREATE UNIQUE INDEX idx_items_code ON items (code)")
        .unwrap();
    db.query_sql("CREATE INDEX idx_items_score ON items (score) WHERE score IS NOT NULL")
        .unwrap();
    db.query_sql(
        "INSERT INTO items (id, code, note, score) VALUES (1, 'a', 'first', 10), (2, 'b', 'second', NULL)",
    )
    .unwrap();

    // Warm the query plan cache before schema evolution.
    assert_eq!(
        db.query_sql("SELECT code, note FROM items WHERE id = 1")
            .unwrap()
            .rows[0]
            .get("code"),
        Some(&Value::String("a".into()))
    );

    // RENAME COLUMN updates primary/unique/partial index metadata transparently.
    db.query_sql("ALTER TABLE items RENAME COLUMN code TO sku")
        .unwrap();
    db.query_sql("ALTER TABLE items RENAME score TO points")
        .unwrap();
    assert!(db.query_sql("SELECT code FROM items").is_err());
    assert_eq!(
        db.query_sql("SELECT id, sku, points FROM items WHERE sku = 'a'")
            .unwrap()
            .rows[0]
            .get("points"),
        Some(&Value::Int(10))
    );
    // Unique index still enforces uniqueness on the renamed column.
    assert!(db
        .query_sql("INSERT INTO items (id, sku, note, points) VALUES (3, 'a', 'dup', 30)")
        .is_err());
    // Partial index predicate on renamed column still works.
    assert_eq!(
        db.query_sql("SELECT id FROM items WHERE points = 10")
            .unwrap()
            .rows
            .len(),
        1
    );

    // DROP COLUMN removes unindexed column and compacts rows; IF EXISTS is a no-op when missing.
    db.query_sql("ALTER TABLE items DROP COLUMN note RESTRICT")
        .unwrap();
    db.query_sql("ALTER TABLE items DROP COLUMN IF EXISTS note")
        .unwrap();
    assert!(db.query_sql("ALTER TABLE items DROP COLUMN note").is_err());
    assert!(db.query_sql("SELECT note FROM items").is_err());
    assert_eq!(
        db.query_sql("SELECT id, sku, points FROM items ORDER BY id")
            .unwrap()
            .rows
            .len(),
        2
    );
    // Re-add dropped column name with a different type.
    db.query_sql("ALTER TABLE items ADD COLUMN note BIGINT DEFAULT 99")
        .unwrap();
    assert_eq!(
        db.query_sql("SELECT note FROM items WHERE id = 1")
            .unwrap()
            .rows[0]
            .get("note"),
        Some(&Value::Int(99))
    );

    // RENAME TABLE moves schema + rows + indexes and invalidates plan cache.
    db.query_sql("ALTER TABLE items RENAME TO catalog_items")
        .unwrap();
    assert!(db.query_sql("SELECT * FROM items").is_err());
    assert_eq!(
        db.query_sql("SELECT sku, note FROM catalog_items WHERE id = 2")
            .unwrap()
            .rows[0]
            .get("sku"),
        Some(&Value::String("b".into()))
    );
    // Old table name can be reused cleanly.
    db.query_sql("CREATE TABLE items (id BIGINT PRIMARY KEY, fresh TEXT)")
        .unwrap();
    db.query_sql("INSERT INTO items (id, fresh) VALUES (1, 'new')")
        .unwrap();
    assert_eq!(
        db.query_sql("SELECT fresh FROM items WHERE id = 1")
            .unwrap()
            .rows[0]
            .get("fresh"),
        Some(&Value::String("new".into()))
    );

    // Table-level IF EXISTS is a no-op for missing tables.
    db.query_sql("ALTER TABLE IF EXISTS missing_tbl RENAME TO other_tbl")
        .unwrap();
    db.query_sql("ALTER TABLE IF EXISTS missing_tbl RENAME COLUMN a TO b")
        .unwrap();
    db.query_sql("ALTER TABLE IF EXISTS missing_tbl DROP COLUMN a")
        .unwrap();
}

#[test]
fn alter_table_updates_foreign_keys_and_enforces_dependency_and_object_kind_guards() {
    let mut db = Database::new();
    db.query_sql("CREATE TABLE parents (id BIGINT PRIMARY KEY, slug TEXT NOT NULL, extra TEXT)")
        .unwrap();
    db.query_sql("CREATE UNIQUE INDEX idx_parents_slug ON parents (slug)")
        .unwrap();
    db.query_sql(
        "CREATE TABLE children (id BIGINT PRIMARY KEY, parent_slug TEXT REFERENCES parents (slug))",
    )
    .unwrap();
    db.query_sql(
        "CREATE TABLE self_ref (id BIGINT PRIMARY KEY, parent_id BIGINT REFERENCES self_ref (id))",
    )
    .unwrap();
    db.query_sql("INSERT INTO parents (id, slug, extra) VALUES (1, 'alpha', 'x')")
        .unwrap();
    db.query_sql("INSERT INTO children (id, parent_slug) VALUES (1, 'alpha')")
        .unwrap();
    db.query_sql("INSERT INTO self_ref (id, parent_id) VALUES (1, 1)")
        .unwrap();

    // Rename parent table & referenced column: PostgreSQL automatically updates referencing FKs.
    db.query_sql("ALTER TABLE parents RENAME COLUMN slug TO handle")
        .unwrap();
    db.query_sql("ALTER TABLE parents RENAME TO owners")
        .unwrap();
    db.query_sql("ALTER TABLE self_ref RENAME TO tree_nodes")
        .unwrap();
    db.query_sql("ALTER TABLE tree_nodes RENAME COLUMN id TO node_id")
        .unwrap();
    // Foreign key enforcement remains active against renamed table/column.
    assert!(db
        .query_sql("INSERT INTO children (id, parent_slug) VALUES (2, 'missing')")
        .is_err());
    db.query_sql("INSERT INTO owners (id, handle, extra) VALUES (2, 'beta', 'y')")
        .unwrap();
    db.query_sql("INSERT INTO children (id, parent_slug) VALUES (2, 'beta')")
        .unwrap();
    assert!(db
        .query_sql("INSERT INTO tree_nodes (node_id, parent_id) VALUES (2, 999)")
        .is_err());
    db.query_sql("INSERT INTO tree_nodes (node_id, parent_id) VALUES (2, 1)")
        .unwrap();

    // DROP COLUMN refuses PK, indexed, local FK, and remote-referenced FK columns.
    assert!(db.query_sql("ALTER TABLE owners DROP COLUMN id").is_err());
    assert!(db
        .query_sql("ALTER TABLE owners DROP COLUMN handle")
        .is_err());
    assert!(db
        .query_sql("ALTER TABLE children DROP COLUMN parent_slug")
        .is_err());

    // Self-rename and duplicate destination names fail closed (PG 18.0 behavior).
    assert!(db.query_sql("ALTER TABLE owners RENAME TO owners").is_err());
    assert!(db
        .query_sql("ALTER TABLE owners RENAME TO children")
        .is_err());
    assert!(db
        .query_sql("ALTER TABLE owners RENAME COLUMN handle TO handle")
        .is_err());
    assert!(db
        .query_sql("ALTER TABLE owners RENAME COLUMN extra TO handle")
        .is_err());

    // Dependent materialized views and search indexes block ALTER TABLE RENAME / DROP COLUMN.
    db.query_sql("CREATE MATERIALIZED VIEW owner_counts AS SELECT COUNT(*) AS n FROM owners")
        .unwrap();
    db.query_sql("CREATE SEARCH INDEX idx_owners_handle_search ON owners (handle)")
        .unwrap();
    assert!(db
        .query_sql("ALTER TABLE owners RENAME TO owners_v2")
        .is_err());
    assert!(db
        .query_sql("ALTER TABLE owners RENAME COLUMN extra TO extra2")
        .is_err());
    assert!(db
        .query_sql("ALTER TABLE owners DROP COLUMN extra")
        .is_err());

    // Wrong object kind fails closed even with IF EXISTS.
    for sql in [
        "ALTER TABLE IF EXISTS owner_counts RENAME TO oc2",
        "ALTER TABLE IF EXISTS owner_counts RENAME COLUMN n TO m",
        "ALTER TABLE IF EXISTS owner_counts DROP COLUMN IF EXISTS n",
        "ALTER TABLE IF EXISTS idx_owners_handle_search RENAME TO s2",
        "ALTER TABLE IF EXISTS idx_owners_handle_search DROP COLUMN IF EXISTS handle",
    ] {
        assert!(db.query_sql(sql).is_err(), "expected refusal for {sql}");
    }

    // System table and strict append table guards (source and destination).
    db.query_sql(
        "CREATE TABLE append_events (stream TEXT NOT NULL, seq BIGINT NOT NULL, body TEXT) WITH (storage_mode = 'strict_append', partition_key = 'stream', order_key = 'seq')",
    )
    .unwrap();
    for sql in [
        "ALTER TABLE hawdb_schema_migrations RENAME TO bad",
        "ALTER TABLE IF EXISTS hawdb_schema_migrations DROP COLUMN IF EXISTS version",
        "ALTER TABLE children RENAME TO hawdb_schema_migrations",
        "ALTER TABLE append_events RENAME TO append_events_v2",
        "ALTER TABLE append_events RENAME COLUMN body TO payload",
        "ALTER TABLE append_events DROP COLUMN body",
        "ALTER TABLE children RENAME TO append_events",
        "ALTER TABLE other.children RENAME TO c2",
        "ALTER TABLE ONLY children RENAME TO c2",
        "ALTER TABLE children DROP COLUMN id CASCADE",
    ] {
        assert!(db.query_sql(sql).is_err(), "expected refusal for {sql}");
    }
}

fn run_alter_ddl_persistence_lifecycle(prefix: &str, config: Option<DatabaseConfig>) {
    let dir = ScratchDir::new(prefix);
    let path = dir.path().join("alter_ddl.hawdb");
    let big_len = 32 * 1024;

    {
        let mut db = open_alter_ddl_db(&path, config.as_ref());
        db.query_sql(
            "CREATE TABLE docs (id BIGINT PRIMARY KEY, tag TEXT NOT NULL, drop_me TEXT, keep_body TEXT)",
        )
        .unwrap();
        db.query_sql("CREATE INDEX idx_docs_tag ON docs (tag)")
            .unwrap();
        let big_drop = "d".repeat(big_len);
        let big_keep = "k".repeat(big_len);
        db.query_sql_with_params(
            "INSERT INTO docs (id, tag, drop_me, keep_body) VALUES (1, 'v1', $1, $2)",
            &[Value::String(big_drop), Value::String(big_keep)],
        )
        .unwrap();

        // Rollback preserves original table name, column names, and dropped column values.
        {
            let mut tx = db.begin_transaction().unwrap();
            tx.query_sql("ALTER TABLE docs RENAME COLUMN tag TO label")
                .unwrap();
            tx.query_sql("ALTER TABLE docs DROP COLUMN drop_me")
                .unwrap();
            tx.query_sql("ALTER TABLE docs RENAME TO articles").unwrap();
            tx.rollback();
        }
        let row = &db
            .query_sql("SELECT tag, drop_me, keep_body FROM docs WHERE id = 1")
            .unwrap()
            .rows[0];
        assert_eq!(row.get("tag"), Some(&Value::String("v1".into())));
        assert_eq!(
            row.get("drop_me").and_then(|v| match v {
                Value::String(s) => Some(s.len()),
                _ => None,
            }),
            Some(big_len)
        );

        // Commit RENAME COLUMN + DROP COLUMN + RENAME TABLE (WAL replay before checkpoint).
        db.query_sql("ALTER TABLE docs RENAME COLUMN tag TO label")
            .unwrap();
        db.query_sql("ALTER TABLE docs DROP COLUMN drop_me")
            .unwrap();
        db.query_sql("ALTER TABLE docs RENAME TO articles").unwrap();
    }

    // Reopen via WAL replay: verify renamed table/column, surviving 32 KiB overflow column, and index lookup.
    {
        let mut db = open_alter_ddl_db(&path, config.as_ref());
        assert!(db.query_sql("SELECT * FROM docs").is_err());
        assert!(db.query_sql("SELECT drop_me FROM articles").is_err());
        let row = &db
            .query_sql("SELECT id, label, keep_body FROM articles WHERE label = 'v1'")
            .unwrap()
            .rows[0];
        assert_eq!(row.get("id"), Some(&Value::Int(1)));
        assert_eq!(
            row.get("keep_body").and_then(|v| match v {
                Value::String(s) => Some(s.len()),
                _ => None,
            }),
            Some(big_len)
        );
        // Re-add dropped column name and checkpoint.
        db.query_sql("ALTER TABLE articles ADD COLUMN drop_me BIGINT DEFAULT 7")
            .unwrap();
        db.query_sql(
            "INSERT INTO articles (id, label, keep_body, drop_me) VALUES (2, 'v2', 'small', 42)",
        )
        .unwrap();
        db.checkpoint().unwrap();
    }

    // Reopen after checkpoint: verify surviving rows, recreated column, and index queries.
    {
        let mut db = open_alter_ddl_db(&path, config.as_ref());
        assert!(db.query_sql("SELECT * FROM docs").is_err());
        let r1 = &db
            .query_sql("SELECT id, drop_me, keep_body FROM articles WHERE label = 'v1'")
            .unwrap()
            .rows[0];
        assert_eq!(r1.get("id"), Some(&Value::Int(1)));
        assert_eq!(r1.get("drop_me"), Some(&Value::Int(7)));
        assert_eq!(
            r1.get("keep_body").and_then(|v| match v {
                Value::String(s) => Some(s.len()),
                _ => None,
            }),
            Some(big_len)
        );
        let r2 = &db
            .query_sql("SELECT id, drop_me FROM articles WHERE label = 'v2'")
            .unwrap()
            .rows[0];
        assert_eq!(r2.get("id"), Some(&Value::Int(2)));
        assert_eq!(r2.get("drop_me"), Some(&Value::Int(42)));
    }
}

#[test]
fn alter_table_transaction_rollback_and_persistence() {
    run_alter_ddl_persistence_lifecycle("alter_ddl", None);
}

#[test]
fn alter_table_persistence_materialized() {
    use hawdb_storage::config::{RelationalIndexMode, StorageResidencyMode};
    let config = DatabaseConfig {
        relational_index_mode: RelationalIndexMode::Materialized,
        storage_residency_mode: StorageResidencyMode::Auto,
        ..DatabaseConfig::default()
    };
    run_alter_ddl_persistence_lifecycle("alter_ddl_materialized", Some(config));
}

#[test]
fn alter_table_persistence_out_of_core_demand_paged() {
    use hawdb_storage::config::{RelationalIndexMode, StorageResidencyMode};
    let config = DatabaseConfig {
        relational_index_mode: RelationalIndexMode::DemandPaged,
        storage_residency_mode: StorageResidencyMode::OutOfCore,
        ..DatabaseConfig::default()
    };
    run_alter_ddl_persistence_lifecycle("alter_ddl_out_of_core_demand_paged", Some(config));
}

#[test]
fn alter_table_works_on_shared_concurrent_database() {
    let dir = ScratchDir::new("alter_ddl_shared");
    let path = dir.path().join("alter_ddl_shared.hawdb");
    let shared = ConcurrentDatabase::open(&path).unwrap();
    shared
        .query_sql("CREATE TABLE t (id BIGINT PRIMARY KEY, old_v BIGINT, tmp TEXT)")
        .unwrap();
    shared
        .query_sql("INSERT INTO t (id, old_v, tmp) VALUES (1, 42, 'x')")
        .unwrap();
    shared
        .query_sql("ALTER TABLE t RENAME COLUMN old_v TO new_v")
        .unwrap();
    shared.query_sql("ALTER TABLE t DROP COLUMN tmp").unwrap();
    shared.query_sql("ALTER TABLE t RENAME TO t2").unwrap();
    assert_eq!(
        shared
            .query_sql("SELECT new_v FROM t2 WHERE id = 1")
            .unwrap()
            .rows[0]
            .get("new_v"),
        Some(&Value::Int(42))
    );
}
