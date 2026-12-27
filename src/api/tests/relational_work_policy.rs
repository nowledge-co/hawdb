// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

//! Typed `RelationalWorkPolicy` propagation, validation, atomic refusal, and
//! recovery independence (#1332).

use super::*;
use crate::DurabilityPolicy;
use hawdb_storage::relational::{
    RelationalMutationLimits, RelationalWorkPolicy, DEFAULT_MAX_RELATIONAL_MUTATION_BYTES,
    DEFAULT_MAX_RELATIONAL_MUTATION_ROWS, MOBILE_EMBEDDED_MAX_RELATIONAL_MUTATION_BYTES,
    MOBILE_EMBEDDED_MAX_RELATIONAL_MUTATION_ROWS,
};
use std::num::NonZeroUsize;

fn nz(value: usize) -> NonZeroUsize {
    NonZeroUsize::new(value).unwrap()
}

#[test]
fn relational_work_policy_defaults_and_validation() {
    let shared = RelationalWorkPolicy::shared_host();
    assert_eq!(RelationalWorkPolicy::default(), shared);
    assert_eq!(
        shared.max_mutation_rows.get(),
        DEFAULT_MAX_RELATIONAL_MUTATION_ROWS
    );
    assert_eq!(
        shared.max_mutation_payload_bytes.get(),
        DEFAULT_MAX_RELATIONAL_MUTATION_BYTES
    );
    assert_eq!(
        RelationalMutationLimits::default(),
        shared.mutation_limits()
    );

    let mobile = RelationalWorkPolicy::mobile_embedded();
    assert_eq!(
        mobile.max_mutation_rows.get(),
        MOBILE_EMBEDDED_MAX_RELATIONAL_MUTATION_ROWS
    );
    assert_eq!(
        mobile.max_mutation_payload_bytes.get(),
        MOBILE_EMBEDDED_MAX_RELATIONAL_MUTATION_BYTES
    );
    assert_eq!(DatabaseConfig::default().relational_work_policy, shared);
    assert!(shared.validate().is_ok());
    assert!(mobile.validate().is_ok());

    let invalid = RelationalWorkPolicy::new(nz(1), nz((isize::MAX as usize) + 1));
    assert!(matches!(invalid.validate(), Err(HawDBError::Semantic(_))));

    let path = unique_test_dir("relational_work_policy_invalid_open");
    let config = DatabaseConfig {
        relational_work_policy: invalid,
        ..DatabaseConfig::default()
    };
    let error = Database::open_with_durability_and_config(
        &path,
        DurabilityPolicy::SyncOnEveryWrite,
        config,
    )
    .expect_err("invalid policy must fail open before creating storage");
    assert!(matches!(error, HawDBError::Semantic(_)), "{error}");
    assert!(!path.exists(), "invalid config must not create DB dir");
}

#[test]
fn sql_staging_and_foreground_commit_enforce_policy_atomically() {
    let policy = RelationalWorkPolicy::new(nz(2), nz(256));
    let mut db = Database::new_with_config(DatabaseConfig {
        relational_work_policy: policy,
        ..DatabaseConfig::default()
    });
    assert_eq!(
        db.runtime.get().unwrap().store.relational_mutation_limits(),
        policy.mutation_limits()
    );

    db.query_sql("CREATE TABLE items (id BIGINT PRIMARY KEY, body TEXT)")
        .unwrap();
    db.query_sql("INSERT INTO items (id, body) VALUES (1, 'a'), (2, 'b')")
        .unwrap();

    // Exceeding `max_mutation_rows = 2` fails atomically with no partial rows.
    let row_err = db
        .query_sql("INSERT INTO items (id, body) VALUES (3, 'c'), (4, 'd'), (5, 'e')")
        .expect_err("3-row insert exceeds max_mutation_rows=2");
    assert!(
        row_err.to_string().contains("row"),
        "unexpected error: {row_err}"
    );
    let rows = db.query_sql("SELECT id FROM items ORDER BY id").unwrap();
    assert_eq!(rows.rows.len(), 2);

    // Exceeding `max_mutation_payload_bytes = 256` inside an explicit transaction
    // fails during staging without modifying committed rows.
    let mut tx = db.begin_transaction().unwrap();
    let payload_err = tx
        .query_sql(&format!(
            "INSERT INTO items (id, body) VALUES (3, '{}')",
            "x".repeat(512)
        ))
        .expect_err("512-byte row exceeds max_mutation_payload_bytes=256");
    assert!(
        payload_err.to_string().contains("byte") || payload_err.to_string().contains("payload"),
        "unexpected error: {payload_err}"
    );
    drop(tx);
    let rows = db.query_sql("SELECT id FROM items ORDER BY id").unwrap();
    assert_eq!(rows.rows.len(), 2);
}

#[test]
fn tightened_foreground_policy_does_not_block_wal_recovery() {
    let path = unique_test_dir("relational_work_policy_recovery");
    {
        let mut db = Database::open_with_durability_and_config(
            &path,
            DurabilityPolicy::SyncOnEveryWrite,
            DatabaseConfig::default(),
        )
        .unwrap();
        db.query_sql("CREATE TABLE items (id BIGINT PRIMARY KEY, body TEXT)")
            .unwrap();
        // Commit 4 rows in a single WAL record (no checkpoint before drop).
        db.query_sql("INSERT INTO items (id, body) VALUES (1, 'a'), (2, 'b'), (3, 'c'), (4, 'd')")
            .unwrap();
    }

    let tightened = RelationalWorkPolicy::new(nz(1), nz(64));
    let mut db = Database::open_with_durability_and_config(
        &path,
        DurabilityPolicy::SyncOnEveryWrite,
        DatabaseConfig {
            relational_work_policy: tightened,
            ..DatabaseConfig::default()
        },
    )
    .expect("tightened foreground policy must not block WAL recovery");
    assert_eq!(
        db.runtime.get().unwrap().store.relational_mutation_limits(),
        tightened.mutation_limits()
    );

    let recovered = db.query_sql("SELECT id FROM items ORDER BY id").unwrap();
    assert_eq!(recovered.rows.len(), 4);

    // New foreground 2-row write is refused atomically by the tightened policy.
    let err = db
        .query_sql("INSERT INTO items (id, body) VALUES (5, 'e'), (6, 'f')")
        .expect_err("new 2-row insert must be refused under max_mutation_rows=1");
    assert!(err.to_string().contains("row"), "unexpected error: {err}");
    let after = db.query_sql("SELECT id FROM items ORDER BY id").unwrap();
    assert_eq!(after.rows.len(), 4);

    drop(db);
    let _ = std::fs::remove_dir_all(&path);
}
