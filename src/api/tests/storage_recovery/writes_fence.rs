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

//! The write fence through the facade (#2217).

use super::*;
use crate::store::RelationalRowPageCompactionConfig;
use crate::{HawDBError, StorageWritesFencedReason};
use hawdb_storage::relational::fail_next_row_page_publication_after_rename;

fn sql_count(db: &mut Database, statement: &str) -> i64 {
    let output = db.query_sql(statement).unwrap();
    match output.rows[0].get("total") {
        Some(Value::Int(value)) => *value,
        value => panic!("expected a count, got {value:?}"),
    }
}

fn assert_fenced(error: HawDBError, operation: &str) {
    assert_eq!(
        error.code(),
        "storage_writes_fenced",
        "{operation}: {error}"
    );
    assert!(!error.is_retryable(), "{operation}: {error}");
    assert!(
        matches!(
            error,
            HawDBError::StorageWritesFenced {
                reason: StorageWritesFencedReason::PublishOutcomeUnknown,
                ..
            }
        ),
        "{operation}: {error:?}"
    );
}

/// After a maintenance publication whose outcome is unknown, the database
/// refuses Cypher and SQL writes and checkpoints with the non-retryable
/// `storage_writes_fenced` code, keeps serving reads, and reopens normally
/// with every acknowledged commit.
#[test]
fn publish_outcome_unknown_fences_writes_and_reopen_recovers() {
    let path = unique_test_dir("writes_fence_facade");
    let mut db = Database::open(&path).unwrap();
    db.query("CREATE (:Memory {id: 1})").unwrap();
    db.query_sql("CREATE TABLE docs (id BIGINT PRIMARY KEY, body TEXT)")
        .unwrap();
    for id in 0..32 {
        db.query_sql(&format!("INSERT INTO docs VALUES ({id}, 'body {id}')"))
            .unwrap();
    }
    db.checkpoint().unwrap();
    for id in 32..40 {
        db.query_sql(&format!("INSERT INTO docs VALUES ({id}, 'body {id}')"))
            .unwrap();
    }
    db.query("CREATE (:Memory {id: 2})").unwrap();
    let epoch = db.commit_epoch().unwrap();

    fail_next_row_page_publication_after_rename();
    let error = db
        .compact_relational_row_pages(RelationalRowPageCompactionConfig::default())
        .unwrap_err();
    assert!(
        matches!(error, HawDBError::PublishOutcomeUnknown { .. }),
        "{error:?}"
    );

    assert_fenced(
        db.query("CREATE (:Memory {id: 3})").unwrap_err(),
        "Cypher CREATE",
    );
    assert_fenced(
        db.query_sql("INSERT INTO docs VALUES (100, 'fenced')")
            .unwrap_err(),
        "SQL INSERT",
    );
    assert_fenced(db.checkpoint().unwrap_err(), "checkpoint");
    // Schema changes take the same gate: no DDL path bypasses the fence.
    assert_fenced(
        db.query_sql("CREATE TABLE fenced_extra (id INTEGER PRIMARY KEY)")
            .unwrap_err(),
        "SQL CREATE TABLE",
    );
    assert_fenced(
        db.query_sql("CREATE INDEX docs_body_fenced ON docs (body)")
            .unwrap_err(),
        "SQL CREATE INDEX",
    );
    assert_fenced(
        db.query("CREATE RANGE INDEX ON :Memory(id)").unwrap_err(),
        "Cypher CREATE RANGE INDEX",
    );
    // The fence is not the integrity poison: reads continue.
    assert!(!db.storage_handle_poisoned().unwrap());
    assert_eq!(db.commit_epoch().unwrap(), epoch);
    assert_eq!(
        count_query(&mut db, "MATCH (m:Memory) RETURN count(m) AS count"),
        2
    );
    assert_eq!(sql_count(&mut db, "SELECT count(*) AS total FROM docs"), 40);
    drop(db);

    let mut db = Database::open(&path).unwrap();
    assert_eq!(db.commit_epoch().unwrap(), epoch);
    assert_eq!(
        count_query(&mut db, "MATCH (m:Memory) RETURN count(m) AS count"),
        2
    );
    assert_eq!(sql_count(&mut db, "SELECT count(*) AS total FROM docs"), 40);
    db.query("CREATE (:Memory {id: 3})").unwrap();
    db.query_sql("INSERT INTO docs VALUES (100, 'after reopen')")
        .unwrap();
    db.checkpoint().unwrap();
    drop(db);
    let mut db = Database::open(&path).unwrap();
    assert_eq!(
        count_query(&mut db, "MATCH (m:Memory) RETURN count(m) AS count"),
        3
    );
    assert_eq!(sql_count(&mut db, "SELECT count(*) AS total FROM docs"), 41);
    drop(db);
    std::fs::remove_dir_all(path).unwrap();
}
