// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

//! PostgreSQL 18.0 `GENERATED { BY DEFAULT | ALWAYS } AS IDENTITY` and
//! `BIGSERIAL`/`SERIAL` column tests including WAL replay, checkpoint/reopen
//! across `Materialized` and `OutOfCore + DemandPaged`, and `ConcurrentDatabase`.

use super::*;
use crate::ConcurrentDatabase;
use hawdb_storage::config::{RelationalIndexMode, StorageResidencyMode};
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};

struct ScratchDir(PathBuf);

impl ScratchDir {
    fn new(prefix: &str) -> Self {
        static NEXT_ID: AtomicU64 = AtomicU64::new(0);
        let pid = std::process::id();
        for _ in 0..1024 {
            let id = NEXT_ID.fetch_add(1, Ordering::Relaxed);
            let path = std::env::temp_dir().join(format!("hawdb_{prefix}_{pid}_{id}"));
            match std::fs::create_dir(&path) {
                Ok(()) => return Self(path),
                Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => continue,
                Err(error) => panic!(
                    "failed to exclusively create scratch directory {}: {error}",
                    path.display()
                ),
            }
        }
        panic!("exhausted scratch directory candidates for prefix {prefix}");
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
fn identity_by_default_always_and_bigserial_match_pg18_semantics() {
    let mut db = Database::new();

    // 1) BIGSERIAL + SERIAL + SMALLSERIAL
    db.query_sql(
        "CREATE TABLE messages (
            id BIGSERIAL PRIMARY KEY,
            seq SERIAL NOT NULL,
            body TEXT DEFAULT 'empty'
        )",
    )
    .unwrap();
    let r1 = db
        .query_sql(
            "INSERT INTO messages (body) VALUES ('hello'), ('world') RETURNING id, seq, body",
        )
        .unwrap();
    assert_eq!(r1.rows.len(), 2);
    assert_eq!(r1.rows[0]["id"], Value::Int(1));
    assert_eq!(r1.rows[0]["seq"], Value::Int(1));
    assert_eq!(r1.rows[1]["id"], Value::Int(2));
    assert_eq!(r1.rows[1]["seq"], Value::Int(2));

    // Explicit value on BIGSERIAL does NOT reset/advance the sequence (PG 18.0 semantics)
    db.query_sql("INSERT INTO messages (id, seq, body) VALUES (100, 50, 'custom')")
        .unwrap();
    let r2 = db
        .query_sql("INSERT INTO messages DEFAULT VALUES RETURNING id, seq, body")
        .unwrap();
    assert_eq!(r2.rows[0]["id"], Value::Int(3));
    assert_eq!(r2.rows[0]["seq"], Value::Int(3));
    assert_eq!(r2.rows[0]["body"], Value::String("empty".into()));

    // Deleting highest row does NOT reuse sequence value
    db.query_sql("DELETE FROM messages WHERE id >= 3").unwrap();
    let r3 = db
        .query_sql("INSERT INTO messages (id, body) VALUES (DEFAULT, 'after_delete') RETURNING id")
        .unwrap();
    assert_eq!(r3.rows[0]["id"], Value::Int(4));

    // 2) GENERATED ALWAYS AS IDENTITY with custom START WITH & INCREMENT BY
    db.query_sql(
        "CREATE TABLE audit (
            id BIGINT GENERATED ALWAYS AS IDENTITY (START WITH 10 INCREMENT BY 5) PRIMARY KEY,
            note TEXT NOT NULL
        )",
    )
    .unwrap();
    let a1 = db
        .query_sql("INSERT INTO audit (note) VALUES ('first'), ('second') RETURNING id")
        .unwrap();
    assert_eq!(a1.rows[0]["id"], Value::Int(10));
    assert_eq!(a1.rows[1]["id"], Value::Int(15));

    // Explicit non-DEFAULT value is refused on GENERATED ALWAYS
    let always_err = db
        .query_sql("INSERT INTO audit (id, note) VALUES (99, 'bad')")
        .unwrap_err()
        .to_string();
    assert!(always_err.contains("GENERATED ALWAYS"), "{always_err}");

    // OVERRIDING SYSTEM VALUE allows explicit value without advancing sequence
    let a2 = db
        .query_sql("INSERT INTO audit (id, note) OVERRIDING SYSTEM VALUE VALUES (99, 'override') RETURNING id")
        .unwrap();
    assert_eq!(a2.rows[0]["id"], Value::Int(99));

    // Next omitted insert continues sequence from 20
    let a3 = db
        .query_sql("INSERT INTO audit (note) VALUES ('third') RETURNING id")
        .unwrap();
    assert_eq!(a3.rows[0]["id"], Value::Int(20));

    // OVERRIDING USER VALUE ignores supplied value and allocates next sequence value (25)
    let a4 = db
        .query_sql("INSERT INTO audit (id, note) OVERRIDING USER VALUE VALUES (777, 'ignored') RETURNING id")
        .unwrap();
    assert_eq!(a4.rows[0]["id"], Value::Int(25));

    // UPDATE of GENERATED ALWAYS column is refused
    let upd_err = db
        .query_sql("UPDATE audit SET id = 500 WHERE id = 10")
        .unwrap_err()
        .to_string();
    assert!(
        upd_err.contains("can only be updated to DEFAULT"),
        "{upd_err}"
    );

    // ON CONFLICT DO UPDATE targeting GENERATED ALWAYS column is refused
    let upsert_err = db
        .query_sql(
            "INSERT INTO audit (id, note) OVERRIDING SYSTEM VALUE VALUES (10, 'dup') \
             ON CONFLICT (id) DO UPDATE SET id = EXCLUDED.id",
        )
        .unwrap_err()
        .to_string();
    assert!(
        upsert_err.contains("can only be updated to DEFAULT"),
        "{upsert_err}"
    );

    // 3) GENERATED BY DEFAULT AS IDENTITY with negative increment (valid descending start <= -1)
    db.query_sql(
        "CREATE TABLE countdown (
            id BIGINT GENERATED BY DEFAULT AS IDENTITY (START WITH -10 INCREMENT BY -5) PRIMARY KEY,
            label TEXT
        )",
    )
    .unwrap();
    let c1 = db
        .query_sql("INSERT INTO countdown (label) VALUES ('a'), ('b') RETURNING id")
        .unwrap();
    assert_eq!(c1.rows[0]["id"], Value::Int(-10));
    assert_eq!(c1.rows[1]["id"], Value::Int(-15));
    db.query_sql("INSERT INTO countdown (id, label) VALUES (-42, 'manual')")
        .unwrap();
    let c2 = db
        .query_sql("INSERT INTO countdown (label) VALUES ('c') RETURNING id")
        .unwrap();
    assert_eq!(c2.rows[0]["id"], Value::Int(-20));

    // 4) Omitted START WITH chooses direction-specific default (1 ascending, -1 descending)
    db.query_sql(
        "CREATE TABLE asc_default_start (
            id BIGINT GENERATED ALWAYS AS IDENTITY (INCREMENT BY 3) PRIMARY KEY
        )",
    )
    .unwrap();
    let a_def1 = db
        .query_sql("INSERT INTO asc_default_start DEFAULT VALUES RETURNING id")
        .unwrap();
    let a_def2 = db
        .query_sql("INSERT INTO asc_default_start DEFAULT VALUES RETURNING id")
        .unwrap();
    assert_eq!(a_def1.rows[0]["id"], Value::Int(1));
    assert_eq!(a_def2.rows[0]["id"], Value::Int(4));

    db.query_sql(
        "CREATE TABLE desc_default_start (
            id BIGINT GENERATED ALWAYS AS IDENTITY (INCREMENT BY -2) PRIMARY KEY
        )",
    )
    .unwrap();
    let d_def1 = db
        .query_sql("INSERT INTO desc_default_start DEFAULT VALUES RETURNING id")
        .unwrap();
    let d_def2 = db
        .query_sql("INSERT INTO desc_default_start DEFAULT VALUES RETURNING id")
        .unwrap();
    assert_eq!(d_def1.rows[0]["id"], Value::Int(-1));
    assert_eq!(d_def2.rows[0]["id"], Value::Int(-3));
}

#[test]
fn identity_ddl_guards_and_transactions() {
    let mut db = Database::new();
    for (sql, expected) in [
        (
            "CREATE TABLE bad1 (id TEXT GENERATED BY DEFAULT AS IDENTITY)",
            "integer",
        ),
        (
            "CREATE TABLE bad2 (id BIGINT NULL GENERATED BY DEFAULT AS IDENTITY)",
            "NULL",
        ),
        (
            "CREATE TABLE bad3 (id BIGSERIAL NULL)",
            "NULL",
        ),
        (
            "CREATE TABLE bad4 (id BIGINT DEFAULT 1 GENERATED BY DEFAULT AS IDENTITY)",
            "multiple default",
        ),
        (
            "CREATE TABLE bad5 (id BIGSERIAL DEFAULT 1)",
            "multiple default",
        ),
        (
            "CREATE TABLE bad6 (id BIGINT GENERATED ALWAYS AS IDENTITY (INCREMENT BY 0))",
            "zero",
        ),
        (
            "CREATE TABLE bad7 (id BIGINT GENERATED ALWAYS AS IDENTITY (START WITH 0))",
            "minimum value (1)",
        ),
        (
            "CREATE TABLE bad8 (id BIGINT GENERATED ALWAYS AS IDENTITY (START WITH -5 INCREMENT BY 2))",
            "minimum value (1)",
        ),
        (
            "CREATE TABLE bad9 (id BIGINT GENERATED ALWAYS AS IDENTITY (START WITH 0 INCREMENT BY -1))",
            "maximum value (-1)",
        ),
        (
            "CREATE TABLE bad10 (id BIGINT GENERATED BY DEFAULT AS IDENTITY (START WITH 100 INCREMENT BY -10))",
            "maximum value (-1)",
        ),
        (
            "CREATE TABLE bad7 (id BIGINT GENERATED ALWAYS AS IDENTITY (START WITH 1 START WITH 2))",
            "duplicate START",
        ),
        (
            "CREATE TABLE bad8 (id BIGINT GENERATED ALWAYS AS IDENTITY (INCREMENT BY 1 INCREMENT BY 2))",
            "duplicate INCREMENT",
        ),
    ] {
        let err = db.query_sql(sql).unwrap_err().to_string();
        assert!(
            err.to_ascii_lowercase()
                .contains(&expected.to_ascii_lowercase()),
            "{sql}: expected '{expected}' in '{err}'"
        );
    }

    // Transaction allocation and rollback
    db.query_sql("CREATE TABLE items (id BIGSERIAL PRIMARY KEY, name TEXT NOT NULL)")
        .unwrap();
    let mut tx = db.begin_transaction().unwrap();
    let r1 = tx
        .query_sql("INSERT INTO items (name) VALUES ('tx1') RETURNING id")
        .unwrap();
    let r2 = tx
        .query_sql("INSERT INTO items (name) VALUES ('tx2') RETURNING id")
        .unwrap();
    assert_eq!(r1.rows[0]["id"], Value::Int(1));
    assert_eq!(r2.rows[0]["id"], Value::Int(2));
    tx.rollback();

    let committed = db
        .query_sql("INSERT INTO items (name) VALUES ('after_rb') RETURNING id")
        .unwrap();
    assert_eq!(committed.rows[0]["id"], Value::Int(1));
}

fn run_identity_persistence_lifecycle(label: &str, config: DatabaseConfig) {
    let dir = ScratchDir::new(label);
    let path = dir.path().join("identity.hawdb");
    {
        let mut db = Database::open_with_config(&path, config.clone()).unwrap();
        db.query_sql(
            "CREATE TABLE docs (
                id BIGINT GENERATED BY DEFAULT AS IDENTITY (START WITH 5 INCREMENT BY 3) PRIMARY KEY,
                title TEXT NOT NULL
            )",
        )
        .unwrap();
        db.query_sql("CREATE INDEX idx_docs_title ON docs (title)")
            .unwrap();
        let r = db
            .query_sql("INSERT INTO docs (title) VALUES ('a'), ('b') RETURNING id")
            .unwrap();
        assert_eq!(r.rows[0]["id"], Value::Int(5));
        assert_eq!(r.rows[1]["id"], Value::Int(8));
        // Reopen via WAL replay (no checkpoint yet)
    }
    {
        let mut db = Database::open_with_config(&path, config.clone()).unwrap();
        let r = db
            .query_sql("INSERT INTO docs (title) VALUES ('c') RETURNING id")
            .unwrap();
        assert_eq!(r.rows[0]["id"], Value::Int(11));
        db.query_sql("DELETE FROM docs WHERE id = 11").unwrap();
        db.checkpoint().unwrap();
    }
    {
        let mut db = Database::open_with_config(&path, config.clone()).unwrap();
        let r = db
            .query_sql("INSERT INTO docs (title) VALUES ('d') RETURNING id")
            .unwrap();
        // Sequence persisted across checkpoint + reopen even though id=11 was deleted
        assert_eq!(r.rows[0]["id"], Value::Int(14));
        let queried = db
            .query_sql("SELECT id, title FROM docs WHERE title = 'd'")
            .unwrap();
        assert_eq!(queried.rows.len(), 1);
        assert_eq!(queried.rows[0]["id"], Value::Int(14));
    }
}

#[test]
fn identity_persistence_materialized() {
    let config = DatabaseConfig {
        relational_index_mode: RelationalIndexMode::Materialized,
        storage_residency_mode: StorageResidencyMode::Auto,
        ..DatabaseConfig::default()
    };
    run_identity_persistence_lifecycle("identity_materialized", config);
}

#[test]
fn identity_persistence_out_of_core_demand_paged() {
    let config = DatabaseConfig {
        relational_index_mode: RelationalIndexMode::DemandPaged,
        storage_residency_mode: StorageResidencyMode::OutOfCore,
        ..DatabaseConfig::default()
    };
    run_identity_persistence_lifecycle("identity_out_of_core_demand_paged", config);
}

#[test]
fn identity_works_on_shared_concurrent_database() {
    let db = ConcurrentDatabase::new(Database::new());
    db.query_sql("CREATE TABLE jobs (id BIGSERIAL PRIMARY KEY, tag TEXT NOT NULL)")
        .unwrap();
    let r1 = db
        .query_sql("INSERT INTO jobs (tag) VALUES ('j1') RETURNING id")
        .unwrap();
    let r2 = db
        .query_sql("INSERT INTO jobs (tag) VALUES ('j2') RETURNING id")
        .unwrap();
    assert_eq!(r1.rows[0]["id"], Value::Int(1));
    assert_eq!(r2.rows[0]["id"], Value::Int(2));
}

fn run_identity_exhaustion_lifecycle(label: &str, config: DatabaseConfig) {
    let dir = ScratchDir::new(label);
    let path = dir.path().join("exhausted.hawdb");
    {
        let mut db = Database::open_with_config(&path, config.clone()).unwrap();
        db.query_sql(
            "CREATE TABLE ids_pos (
                id BIGINT GENERATED ALWAYS AS IDENTITY (START WITH 9223372036854775807) PRIMARY KEY
            )",
        )
        .unwrap();
        db.query_sql(
            "CREATE TABLE ids_neg (
                id BIGINT GENERATED ALWAYS AS IDENTITY (START WITH -9223372036854775808 INCREMENT BY -1) PRIMARY KEY
            )",
        )
        .unwrap();
        db.query_sql(
            "CREATE TABLE ids_neg_stride (
                id BIGINT GENERATED ALWAYS AS IDENTITY (START WITH -9223372036854775800 INCREMENT BY -10) PRIMARY KEY
            )",
        )
        .unwrap();

        // Rollback consuming the final valid value in both directions must preserve it.
        {
            let mut tx = db.begin_transaction().unwrap();
            let p = tx
                .query_sql("INSERT INTO ids_pos DEFAULT VALUES RETURNING id")
                .unwrap();
            assert_eq!(p.rows[0]["id"], Value::Int(i64::MAX));
            assert!(tx.query_sql("INSERT INTO ids_pos DEFAULT VALUES").is_err());

            let n = tx
                .query_sql("INSERT INTO ids_neg DEFAULT VALUES RETURNING id")
                .unwrap();
            assert_eq!(n.rows[0]["id"], Value::Int(i64::MIN));
            assert!(tx.query_sql("INSERT INTO ids_neg DEFAULT VALUES").is_err());
            tx.rollback();
        }

        // First committed insert in each direction emits the exact boundary value.
        let p = db
            .query_sql("INSERT INTO ids_pos DEFAULT VALUES RETURNING id")
            .unwrap();
        assert_eq!(p.rows[0]["id"], Value::Int(i64::MAX));
        let p_err = db
            .query_sql("INSERT INTO ids_pos DEFAULT VALUES")
            .unwrap_err()
            .to_string();
        assert!(p_err.contains("maximum"), "unexpected error: {p_err}");

        let n = db
            .query_sql("INSERT INTO ids_neg DEFAULT VALUES RETURNING id")
            .unwrap();
        assert_eq!(n.rows[0]["id"], Value::Int(i64::MIN));
        let n_err = db
            .query_sql("INSERT INTO ids_neg DEFAULT VALUES")
            .unwrap_err()
            .to_string();
        assert!(n_err.contains("minimum"), "unexpected error: {n_err}");

        let ns = db
            .query_sql("INSERT INTO ids_neg_stride DEFAULT VALUES RETURNING id")
            .unwrap();
        assert_eq!(ns.rows[0]["id"], Value::Int(-9_223_372_036_854_775_800));
        assert!(db
            .query_sql("INSERT INTO ids_neg_stride DEFAULT VALUES")
            .is_err());
    }

    // Reopen via WAL replay: exhausted state must persist.
    {
        let mut db = Database::open_with_config(&path, config.clone()).unwrap();
        assert!(db.query_sql("INSERT INTO ids_pos DEFAULT VALUES").is_err());
        assert!(db.query_sql("INSERT INTO ids_neg DEFAULT VALUES").is_err());
        assert!(db
            .query_sql("INSERT INTO ids_neg_stride DEFAULT VALUES")
            .is_err());
        db.checkpoint().unwrap();
    }

    // Reopen after checkpoint: exhausted state must persist across checkpoint.
    {
        let mut db = Database::open_with_config(&path, config).unwrap();
        assert!(db.query_sql("INSERT INTO ids_pos DEFAULT VALUES").is_err());
        assert!(db.query_sql("INSERT INTO ids_neg DEFAULT VALUES").is_err());
        assert!(db
            .query_sql("INSERT INTO ids_neg_stride DEFAULT VALUES")
            .is_err());
        let rows = db.query_sql("SELECT id FROM ids_pos").unwrap();
        assert_eq!(rows.rows.len(), 1);
        assert_eq!(rows.rows[0]["id"], Value::Int(i64::MAX));

        // Logical dump export/import must also preserve exhausted state.
        let dump_dir = dir.path().join("exhausted-dump");
        let restored_dir = dir.path().join("exhausted-restored");
        db.export_logical_dump(&dump_dir).unwrap();
        Database::import_logical_dump(&dump_dir, &restored_dir).unwrap();
        let mut restored = Database::open(&restored_dir).unwrap();
        assert!(restored
            .query_sql("INSERT INTO ids_pos DEFAULT VALUES")
            .is_err());
        assert!(restored
            .query_sql("INSERT INTO ids_neg DEFAULT VALUES")
            .is_err());
    }
}

#[test]
fn identity_exhaustion_preserves_last_value_rollback_and_reopen() {
    let materialized = DatabaseConfig {
        relational_index_mode: RelationalIndexMode::Materialized,
        storage_residency_mode: StorageResidencyMode::Auto,
        ..DatabaseConfig::default()
    };
    run_identity_exhaustion_lifecycle("identity_exhaust_mat", materialized);

    let demand_paged = DatabaseConfig {
        relational_index_mode: RelationalIndexMode::DemandPaged,
        storage_residency_mode: StorageResidencyMode::OutOfCore,
        ..DatabaseConfig::default()
    };
    run_identity_exhaustion_lifecycle("identity_exhaust_ooc", demand_paged);
}
