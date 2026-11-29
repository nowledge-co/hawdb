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

//! Empty-table DDL leaves its schema checkpoint pending (#1942). The
//! automatic owner settles it soon, and embedders can settle it explicitly,
//! so the first row-writing commit does not run it synchronously (#2063).

use super::*;
use crate::{RuntimeCapability, Value};
use hawdb_storage::config::{RelationalIndexMode, StorageResidencyMode};

fn config(background: bool) -> DatabaseConfig {
    let config = DatabaseConfig::default();
    DatabaseConfig {
        storage_residency_mode: StorageResidencyMode::Materialized,
        relational_index_mode: RelationalIndexMode::Materialized,
        // Neither the age nor the pressure trigger fires during these tests.
        automatic_checkpoint_max_age: Duration::from_secs(3600),
        runtime_capabilities: config
            .runtime_capabilities
            .with(RuntimeCapability::BackgroundMaintenance, background),
        ..config
    }
}

fn required(db: &Database) -> bool {
    db.runtime
        .get()
        .unwrap()
        .store
        .relational_row_schema_checkpoint_required()
}

fn checkpoint_epoch(db: &Database) -> Option<u64> {
    db.storage_reclamation_watermark().unwrap().checkpoint_epoch
}

fn count(db: &mut Database, table: &str) -> Value {
    db.query_sql(&format!("SELECT count(*) AS c FROM {table}"))
        .unwrap()
        .rows[0]["c"]
        .clone()
}

/// A database with one checkpointed table and a pending schema checkpoint
/// for the new, empty table `t1`.
fn with_pending_schema_checkpoint(path: &std::path::Path, background: bool) -> Database {
    let mut db = Database::open_with_config(path, config(background)).unwrap();
    db.query_sql("CREATE TABLE t0 (id BIGINT PRIMARY KEY)")
        .unwrap();
    db.query_sql("INSERT INTO t0 (id) VALUES (1), (2)").unwrap();
    db.checkpoint().unwrap();
    assert!(!required(&db));
    db.query_sql("CREATE TABLE t1 (id BIGINT PRIMARY KEY, body TEXT)")
        .unwrap();
    db
}

#[test]
fn background_owner_settles_an_empty_table_schema_checkpoint() {
    let fixture = Fixture::new();
    let mut db = with_pending_schema_checkpoint(&fixture.0, true);
    let checkpoint = checkpoint_epoch(&db);

    // The owner settles it without any age or pressure trigger.
    wait_for(&db, |report| {
        report.completed_checkpoints > 0 && !report.preparing && !report.waiting_for_handoff
    });
    let deadline = Instant::now() + Duration::from_secs(15);
    while required(&db) {
        assert!(Instant::now() < deadline, "the owner left it pending");
        std::thread::sleep(Duration::from_millis(5));
    }
    let settled = checkpoint_epoch(&db);
    assert_ne!(settled, checkpoint);
    let report = db.automatic_checkpoint_report().unwrap().unwrap();
    assert_eq!(report.relational_schema_checkpoint_pending, None);

    // The first row-writing commit then runs no checkpoint of its own.
    db.query_sql("INSERT INTO t1 (id, body) VALUES (1, 'one'), (2, 'two')")
        .unwrap();
    assert!(!required(&db));
    assert_eq!(checkpoint_epoch(&db), settled);
    assert_eq!(count(&mut db, "t1"), Value::Int(2));
    let completed = report.completed_checkpoints;

    // A second empty-table DDL is a new pending occurrence; it is settled too.
    db.query_sql("CREATE TABLE t2 (id BIGINT PRIMARY KEY)")
        .unwrap();
    wait_for(&db, |report| report.completed_checkpoints > completed);
    let deadline = Instant::now() + Duration::from_secs(15);
    while required(&db) {
        assert!(Instant::now() < deadline, "the owner left it pending");
        std::thread::sleep(Duration::from_millis(5));
    }
    let settled = checkpoint_epoch(&db);
    db.query_sql("INSERT INTO t2 (id) VALUES (1)").unwrap();
    assert_eq!(checkpoint_epoch(&db), settled);
    drop(db);

    let mut db = Database::open_with_config(&fixture.0, config(true)).unwrap();
    assert_eq!(count(&mut db, "t1"), Value::Int(2));
    assert_eq!(count(&mut db, "t2"), Value::Int(1));
}

#[test]
fn without_an_owner_the_first_row_write_runs_the_schema_checkpoint() {
    let fixture = Fixture::new();
    let mut db = with_pending_schema_checkpoint(&fixture.0, false);
    assert_eq!(db.automatic_checkpoint_report().unwrap(), None);
    let checkpoint = checkpoint_epoch(&db);
    std::thread::sleep(Duration::from_millis(200));
    assert!(required(&db), "nothing settles it without an owner");
    assert_eq!(checkpoint_epoch(&db), checkpoint);

    db.query_sql("INSERT INTO t1 (id, body) VALUES (1, 'one')")
        .unwrap();
    assert!(!required(&db), "the row-writing commit must settle it");
    assert_ne!(checkpoint_epoch(&db), checkpoint);
    assert_eq!(count(&mut db, "t1"), Value::Int(1));
}

#[test]
fn settle_pending_schema_checkpoints_runs_one_checkpoint_only_when_pending() {
    let fixture = Fixture::new();
    let mut db = Database::open_with_config(&fixture.0, config(false)).unwrap();
    // Fresh database: nothing pending, nothing published.
    let fresh = checkpoint_epoch(&db);
    assert!(!db.settle_pending_schema_checkpoints().unwrap());
    assert_eq!(checkpoint_epoch(&db), fresh);
    drop(db);

    let mut db = with_pending_schema_checkpoint(&fixture.0, false);
    let checkpoint = checkpoint_epoch(&db);
    assert!(required(&db));
    assert!(db.settle_pending_schema_checkpoints().unwrap());
    assert!(!required(&db));
    let settled = checkpoint_epoch(&db);
    assert_ne!(settled, checkpoint);
    // Idempotent: a second call is a no-op.
    assert!(!db.settle_pending_schema_checkpoints().unwrap());
    assert_eq!(checkpoint_epoch(&db), settled);
    // The first row-writing commit pays nothing.
    db.query_sql("INSERT INTO t1 (id, body) VALUES (1, 'one')")
        .unwrap();
    assert_eq!(checkpoint_epoch(&db), settled);

    // An in-memory database never has one pending.
    let mut memory = Database::new_with_config(DatabaseConfig::default());
    memory
        .query_sql("CREATE TABLE m (id BIGINT PRIMARY KEY)")
        .unwrap();
    assert!(!memory.settle_pending_schema_checkpoints().unwrap());
}

#[test]
fn settle_pending_schema_checkpoints_on_read_only_handles() {
    let fixture = Fixture::new();
    let db = with_pending_schema_checkpoint(&fixture.0, false);
    // Close with the schema checkpoint pending in the WAL.
    drop(db);

    // A read-only handle over the pending WAL tail refuses exactly like the
    // explicit checkpoint, with a typed error.
    let read_only = DatabaseConfig {
        read_only: true,
        recovery_mode: crate::RecoveryMode::Strict,
        ..config(false)
    };
    let mut db = Database::open_with_config(&fixture.0, read_only.clone()).unwrap();
    assert!(
        required(&db),
        "read-only recovery replays the pending schema"
    );
    let settle = db.settle_pending_schema_checkpoints().unwrap_err();
    let checkpoint = db.checkpoint().unwrap_err();
    assert_eq!(settle.code(), checkpoint.code(), "{settle} / {checkpoint}");
    assert_eq!(settle.to_string(), checkpoint.to_string());
    drop(db);

    // Once settled, a read-only handle has nothing pending: a no-op.
    let mut db = Database::open_with_config(&fixture.0, config(false)).unwrap();
    db.settle_pending_schema_checkpoints().unwrap();
    assert!(!required(&db));
    drop(db);
    let mut db = Database::open_with_config(&fixture.0, read_only).unwrap();
    assert!(!db.settle_pending_schema_checkpoints().unwrap());
    assert!(db.checkpoint().is_err());
}

#[test]
fn concurrent_database_settles_pending_schema_checkpoints() {
    let fixture = Fixture::new();
    drop(with_pending_schema_checkpoint(&fixture.0, false));
    let db = crate::ConcurrentDatabase::open_with_config(&fixture.0, config(false)).unwrap();
    let pending = |db: &crate::ConcurrentDatabase| {
        db.storage_residency_report()
            .unwrap()
            .relational_rows
            .schema_checkpoint_pending
    };
    // Writable recovery may already have settled the replayed one.
    if pending(&db) {
        assert!(db.settle_pending_schema_checkpoints().unwrap());
    }
    assert!(!db.settle_pending_schema_checkpoints().unwrap());
    db.query_sql("CREATE TABLE t3 (id BIGINT PRIMARY KEY)")
        .unwrap();
    assert!(pending(&db));
    assert!(db.settle_pending_schema_checkpoints().unwrap());
    assert!(!pending(&db));
    assert!(!db.settle_pending_schema_checkpoints().unwrap());
    db.query_sql("INSERT INTO t3 (id) VALUES (1)").unwrap();
    assert!(!pending(&db));
}
