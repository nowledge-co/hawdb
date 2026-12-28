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

#[test]
fn drop_table_and_drop_index_lifecycle_recreate_and_if_exists() {
    let mut db = Database::new();
    db.query_sql("CREATE TABLE items (id BIGINT PRIMARY KEY, code TEXT NOT NULL, score BIGINT)")
        .unwrap();
    db.query_sql("CREATE UNIQUE INDEX idx_items_code ON items (code)")
        .unwrap();
    db.query_sql("CREATE INDEX idx_items_score ON items (score) WHERE score IS NOT NULL")
        .unwrap();
    db.query_sql("INSERT INTO items (id, code, score) VALUES (1, 'a', 10), (2, 'b', 20)")
        .unwrap();

    // Warm the query plan cache before schema mutations.
    assert_eq!(
        db.query_sql("SELECT code FROM items WHERE id = 1")
            .unwrap()
            .rows[0]
            .get("code"),
        Some(&Value::String("a".into()))
    );

    // Unique index blocks duplicate codes until dropped.
    assert!(db
        .query_sql("INSERT INTO items (id, code, score) VALUES (3, 'a', 30)")
        .is_err());

    db.query_sql("DROP INDEX idx_items_code").unwrap();
    db.query_sql("DROP INDEX IF EXISTS idx_items_code").unwrap();
    assert!(db.query_sql("DROP INDEX idx_items_code").is_err());

    // After dropping the unique index, duplicate codes are accepted and queries still work.
    db.query_sql("INSERT INTO items (id, code, score) VALUES (3, 'a', 30)")
        .unwrap();
    assert_eq!(
        db.query_sql("SELECT id FROM items WHERE code = 'a' ORDER BY id")
            .unwrap()
            .rows
            .len(),
        2
    );

    // Partial index drop and recreate with the same name.
    db.query_sql("DROP INDEX public.idx_items_score RESTRICT")
        .unwrap();
    db.query_sql("CREATE INDEX idx_items_score ON items (score)")
        .unwrap();
    assert_eq!(
        db.query_sql("SELECT id FROM items WHERE score = 20")
            .unwrap()
            .rows
            .len(),
        1
    );

    // Drop the table and verify IF EXISTS no-op and missing-table refusal.
    db.query_sql("DROP TABLE items").unwrap();
    db.query_sql("DROP TABLE IF EXISTS items").unwrap();
    assert!(db.query_sql("DROP TABLE items").is_err());
    assert!(db.query_sql("SELECT id FROM items").is_err());

    // Recreate with a completely different schema to prove catalog + plan cache invalidation.
    db.query_sql("CREATE TABLE items (id BIGINT PRIMARY KEY, label TEXT NOT NULL)")
        .unwrap();
    db.query_sql("INSERT INTO items (id, label) VALUES (1, 'reborn')")
        .unwrap();
    assert_eq!(
        db.query_sql("SELECT label FROM items WHERE id = 1")
            .unwrap()
            .rows[0]
            .get("label"),
        Some(&Value::String("reborn".into()))
    );
}

#[test]
fn drop_table_and_drop_index_enforce_dependency_and_object_kind_guards() {
    let mut db = Database::new();
    db.query_sql("CREATE TABLE parents (id BIGINT PRIMARY KEY, slug TEXT NOT NULL)")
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
    db.query_sql("CREATE MATERIALIZED VIEW parent_counts AS SELECT COUNT(*) AS n FROM parents")
        .unwrap();
    db.query_sql("CREATE INDEX idx_parent_counts_n ON parent_counts (n)")
        .unwrap();
    db.query_sql("CREATE SEARCH INDEX idx_parents_slug_search ON parents (slug)")
        .unwrap();
    db.query_sql("INSERT INTO parents (id, slug) VALUES (1, 'alpha')")
        .unwrap();

    // Dependent objects block DROP TABLE.
    assert!(db.query_sql("DROP TABLE parents").is_err());

    // Unique index backing a foreign key cannot be dropped unless another unique key covers it.
    let err = db.query_sql("DROP INDEX idx_parents_slug").unwrap_err();
    assert!(err.to_string().contains("foreign key"), "{err}");

    // Adding an identical unique index allows dropping the original one.
    db.query_sql("CREATE UNIQUE INDEX idx_parents_slug_alt ON parents (slug)")
        .unwrap();
    db.query_sql("DROP INDEX idx_parents_slug").unwrap();
    // Now the remaining unique index is required and blocked.
    assert!(db.query_sql("DROP INDEX idx_parents_slug_alt").is_err());

    // Wrong DROP kind on table, materialized view, or search index fails closed
    // even with IF EXISTS, leaving all original objects intact and readable.
    let err = db.query_sql("DROP TABLE parent_counts").unwrap_err();
    assert!(err.to_string().contains("DROP MATERIALIZED VIEW"), "{err}");
    let err = db
        .query_sql("DROP TABLE IF EXISTS parent_counts")
        .unwrap_err();
    assert!(err.to_string().contains("DROP MATERIALIZED VIEW"), "{err}");
    let err = db
        .query_sql("DROP TABLE idx_parents_slug_search")
        .unwrap_err();
    assert!(err.to_string().contains("DROP SEARCH INDEX"), "{err}");
    let err = db
        .query_sql("DROP TABLE IF EXISTS idx_parents_slug_search")
        .unwrap_err();
    assert!(err.to_string().contains("DROP SEARCH INDEX"), "{err}");
    let err = db.query_sql("DROP INDEX parents").unwrap_err();
    assert!(err.to_string().contains("DROP TABLE"), "{err}");
    let err = db.query_sql("DROP INDEX IF EXISTS parents").unwrap_err();
    assert!(err.to_string().contains("DROP TABLE"), "{err}");
    let err = db.query_sql("DROP INDEX parent_counts").unwrap_err();
    assert!(err.to_string().contains("DROP MATERIALIZED VIEW"), "{err}");
    let err = db
        .query_sql("DROP INDEX IF EXISTS parent_counts")
        .unwrap_err();
    assert!(err.to_string().contains("DROP MATERIALIZED VIEW"), "{err}");
    let err = db
        .query_sql("DROP INDEX idx_parents_slug_search")
        .unwrap_err();
    assert!(err.to_string().contains("DROP SEARCH INDEX"), "{err}");
    let err = db
        .query_sql("DROP INDEX IF EXISTS idx_parents_slug_search")
        .unwrap_err();
    assert!(err.to_string().contains("DROP SEARCH INDEX"), "{err}");
    // Actually absent index name succeeds as a no-op with IF EXISTS.
    db.query_sql("DROP INDEX IF EXISTS definitely_missing_index")
        .unwrap();

    // Verify all original objects remain readable after wrong-kind refusals.
    assert_eq!(
        db.query_sql("SELECT slug FROM parents WHERE id = 1")
            .unwrap()
            .rows[0]
            .get("slug"),
        Some(&Value::String("alpha".into()))
    );
    assert_eq!(
        db.query_sql("SELECT n FROM parent_counts").unwrap().rows[0].get("n"),
        Some(&Value::Int(1))
    );
    assert_eq!(
        db.query_sql("SELECT id FROM text_search('idx_parents_slug_search', 'alpha', top_k => 5)")
            .unwrap()
            .rows
            .len(),
        1
    );

    // Dropping a declared index on a materialized view is allowed.
    db.query_sql("DROP INDEX idx_parent_counts_n").unwrap();

    // Reserved internal index names are refused, even with IF EXISTS.
    assert!(db.query_sql("DROP INDEX __primary__").is_err());
    assert!(db.query_sql("DROP INDEX IF EXISTS __unique_0").is_err());
    assert!(db
        .query_sql("DROP INDEX IF EXISTS __foreign_key_0")
        .is_err());

    // System schema registry table and non-public schemas are refused.
    assert!(db.query_sql("DROP TABLE hawdb_schema_migrations").is_err());
    assert!(db
        .query_sql("DROP TABLE IF EXISTS hawdb_schema_migrations")
        .is_err());
    assert!(db.query_sql("DROP TABLE other.parents").is_err());
    assert!(db
        .query_sql("DROP INDEX other.idx_parents_slug_alt")
        .is_err());

    // Ambiguous index names across tables fail closed.
    db.query_sql("CREATE TABLE dup_a (id BIGINT PRIMARY KEY, k BIGINT)")
        .unwrap();
    db.query_sql("CREATE TABLE dup_b (id BIGINT PRIMARY KEY, k BIGINT)")
        .unwrap();
    db.query_sql("CREATE INDEX shared_idx ON dup_a (k)")
        .unwrap();
    db.query_sql("CREATE INDEX shared_idx ON dup_b (k)")
        .unwrap();
    let err = db.query_sql("DROP INDEX shared_idx").unwrap_err();
    assert!(err.to_string().contains("ambiguous"), "{err}");

    // Strict append tables reject DROP TABLE and DROP INDEX (even with IF EXISTS).
    db.query_sql(
        "CREATE TABLE append_events (stream TEXT NOT NULL, seq BIGINT NOT NULL, body TEXT) WITH (storage_mode = 'strict_append', partition_key = 'stream', order_key = 'seq')",
    )
    .unwrap();
    db.query_sql("INSERT INTO append_events (stream, seq, body) VALUES ('s1', 1, 'hello')")
        .unwrap();
    let err = db.query_sql("DROP TABLE append_events").unwrap_err();
    assert!(err.to_string().contains("strict append"), "{err}");
    let err = db.query_sql("DROP INDEX append_events").unwrap_err();
    assert!(err.to_string().contains("strict append"), "{err}");
    let err = db
        .query_sql("DROP INDEX IF EXISTS append_events")
        .unwrap_err();
    assert!(err.to_string().contains("strict append"), "{err}");
    assert_eq!(
        db.query_sql(
            "SELECT body FROM append_events WHERE stream = 's1' ORDER BY seq ASC LIMIT 10"
        )
        .unwrap()
        .rows[0]
            .get("body"),
        Some(&Value::String("hello".into()))
    );

    // Self-referencing FK table can be dropped cleanly.
    db.query_sql("DROP TABLE self_ref").unwrap();

    // Dropping dependents in order unblocks dropping parents.
    db.query_sql("DROP SEARCH INDEX idx_parents_slug_search")
        .unwrap();
    assert!(db.query_sql("DROP TABLE parents").is_err());
    db.query_sql("DROP MATERIALIZED VIEW parent_counts")
        .unwrap();
    assert!(db.query_sql("DROP TABLE parents").is_err());
    db.query_sql("DROP TABLE children").unwrap();
    db.query_sql("DROP TABLE parents").unwrap();
}

fn open_drop_ddl_db(path: &std::path::Path, config: Option<&DatabaseConfig>) -> Database {
    match config {
        Some(config) => Database::open_with_config(path, config.clone()).unwrap(),
        None => Database::open(path).unwrap(),
    }
}

fn run_drop_ddl_persistence_lifecycle(prefix: &str, config: Option<DatabaseConfig>) {
    let dir = ScratchDir::new(prefix);
    let path = dir.path().join("drop_ddl.hawdb");
    let big_len = 32 * 1024;

    {
        let mut db = open_drop_ddl_db(&path, config.as_ref());
        db.query_sql("CREATE TABLE docs (id BIGINT PRIMARY KEY, tag TEXT NOT NULL, body TEXT)")
            .unwrap();
        db.query_sql("CREATE INDEX idx_docs_tag ON docs (tag)")
            .unwrap();
        let big = "x".repeat(big_len);
        db.query_sql_with_params(
            "INSERT INTO docs (id, tag, body) VALUES (1, 'v1', $1)",
            &[Value::String(big)],
        )
        .unwrap();

        // Rollback preserves both index and table.
        {
            let mut tx = db.begin_transaction().unwrap();
            tx.query_sql("DROP INDEX idx_docs_tag").unwrap();
            tx.query_sql("DROP TABLE docs").unwrap();
            tx.rollback();
        }
        let row = &db
            .query_sql("SELECT tag, body FROM docs WHERE id = 1")
            .unwrap()
            .rows[0];
        assert_eq!(row.get("tag"), Some(&Value::String("v1".into())));
        assert_eq!(
            row.get("body").and_then(|v| match v {
                Value::String(s) => Some(s.len()),
                _ => None,
            }),
            Some(big_len)
        );
        // Recreating the same index name must still fail because rollback kept it.
        assert!(db
            .query_sql("CREATE INDEX idx_docs_tag ON docs (tag)")
            .is_err());

        // Commit DROP INDEX (WAL replay without checkpoint).
        db.query_sql("DROP INDEX idx_docs_tag").unwrap();
    }

    // Reopen via WAL replay: table remains, index is gone and its name can be reused.
    {
        let mut db = open_drop_ddl_db(&path, config.as_ref());
        let row = &db
            .query_sql("SELECT tag, body FROM docs WHERE id = 1")
            .unwrap()
            .rows[0];
        assert_eq!(row.get("tag"), Some(&Value::String("v1".into())));
        assert_eq!(
            row.get("body").and_then(|v| match v {
                Value::String(s) => Some(s.len()),
                _ => None,
            }),
            Some(big_len)
        );
        db.query_sql("CREATE INDEX idx_docs_tag ON docs (tag)")
            .unwrap();
        assert_eq!(
            db.query_sql("SELECT id FROM docs WHERE tag = 'v1'")
                .unwrap()
                .rows[0]
                .get("id"),
            Some(&Value::Int(1))
        );
        db.query_sql("DROP INDEX idx_docs_tag").unwrap();
        db.query_sql("DROP TABLE docs").unwrap();
    }

    // Reopen via WAL replay: table is gone; test checkpoint after DROP INDEX + DROP TABLE.
    {
        let mut db = open_drop_ddl_db(&path, config.as_ref());
        assert!(db.query_sql("SELECT * FROM docs").is_err());
        db.query_sql("CREATE TABLE survivor (id BIGINT PRIMARY KEY, val TEXT)")
            .unwrap();
        db.query_sql("CREATE INDEX idx_survivor_val ON survivor (val)")
            .unwrap();
        db.query_sql("INSERT INTO survivor (id, val) VALUES (1, 'ok')")
            .unwrap();
        db.query_sql("CREATE TABLE temp_drop (id BIGINT PRIMARY KEY, val TEXT)")
            .unwrap();
        db.query_sql("INSERT INTO temp_drop (id, val) VALUES (1, 'gone')")
            .unwrap();
        db.query_sql("DROP INDEX idx_survivor_val").unwrap();
        db.query_sql("DROP TABLE temp_drop").unwrap();
        db.checkpoint().unwrap();
    }

    // Reopen after checkpoint: dropped index & table stay dropped, survivor stays intact,
    // and the dropped index name can be created again and persisted across another checkpoint.
    {
        let mut db = open_drop_ddl_db(&path, config.as_ref());
        assert!(db.query_sql("SELECT * FROM temp_drop").is_err());
        assert_eq!(
            db.query_sql("SELECT val FROM survivor WHERE id = 1")
                .unwrap()
                .rows[0]
                .get("val"),
            Some(&Value::String("ok".into()))
        );
        db.query_sql("CREATE INDEX idx_survivor_val ON survivor (val)")
            .unwrap();
        db.query_sql("INSERT INTO survivor (id, val) VALUES (2, 'reused')")
            .unwrap();
        db.checkpoint().unwrap();
    }

    // Final reopen verifies surviving rows and recreated index across checkpoint.
    {
        let mut db = open_drop_ddl_db(&path, config.as_ref());
        assert!(db.query_sql("SELECT * FROM temp_drop").is_err());
        assert_eq!(
            db.query_sql("SELECT id FROM survivor WHERE val = 'ok'")
                .unwrap()
                .rows[0]
                .get("id"),
            Some(&Value::Int(1))
        );
        assert_eq!(
            db.query_sql("SELECT id FROM survivor WHERE val = 'reused'")
                .unwrap()
                .rows[0]
                .get("id"),
            Some(&Value::Int(2))
        );
    }
}

#[test]
fn drop_table_and_drop_index_transaction_rollback_and_persistence() {
    run_drop_ddl_persistence_lifecycle("drop_ddl", None);
}

#[test]
fn drop_table_and_drop_index_persistence_materialized() {
    use hawdb_storage::config::{RelationalIndexMode, StorageResidencyMode};
    let config = DatabaseConfig {
        relational_index_mode: RelationalIndexMode::Materialized,
        storage_residency_mode: StorageResidencyMode::Auto,
        ..DatabaseConfig::default()
    };
    run_drop_ddl_persistence_lifecycle("drop_ddl_materialized", Some(config));
}

#[test]
fn drop_table_and_drop_index_persistence_out_of_core_demand_paged() {
    use hawdb_storage::config::{RelationalIndexMode, StorageResidencyMode};
    let config = DatabaseConfig {
        relational_index_mode: RelationalIndexMode::DemandPaged,
        storage_residency_mode: StorageResidencyMode::OutOfCore,
        ..DatabaseConfig::default()
    };
    run_drop_ddl_persistence_lifecycle("drop_ddl_out_of_core_demand_paged", Some(config));
}

#[test]
fn drop_table_and_drop_index_work_on_shared_concurrent_database() {
    let dir = ScratchDir::new("drop_ddl_shared");
    let path = dir.path().join("drop_ddl_shared.hawdb");
    let shared = ConcurrentDatabase::open(&path).unwrap();
    shared
        .query_sql("CREATE TABLE t (id BIGINT PRIMARY KEY, v BIGINT)")
        .unwrap();
    shared.query_sql("CREATE INDEX idx_t_v ON t (v)").unwrap();
    shared
        .query_sql("INSERT INTO t (id, v) VALUES (1, 42)")
        .unwrap();
    shared.query_sql("DROP INDEX idx_t_v").unwrap();
    assert_eq!(
        shared
            .query_sql("SELECT v FROM t WHERE id = 1")
            .unwrap()
            .rows[0]
            .get("v"),
        Some(&Value::Int(42))
    );
    shared.query_sql("DROP TABLE t").unwrap();
    assert!(shared.query_sql("SELECT * FROM t").is_err());
}
