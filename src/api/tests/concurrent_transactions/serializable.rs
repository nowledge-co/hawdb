// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

use super::*;
use crate::{TransactionIsolation, TransactionReadDependencyLimits};

fn options(mode: crate::ConcurrentTransactionMode) -> ConcurrentTransactionOptions {
    let options = match mode {
        crate::ConcurrentTransactionMode::Optimistic => ConcurrentTransactionOptions::optimistic(),
        crate::ConcurrentTransactionMode::Pessimistic => {
            ConcurrentTransactionOptions::pessimistic(Duration::ZERO)
        }
    };
    options.with_isolation(TransactionIsolation::Serializable)
}

fn fixture() -> Database {
    let mut db = Database::new();
    db.query_sql("CREATE TABLE inputs (id BIGINT PRIMARY KEY, team BIGINT, payload BIGINT)")
        .unwrap();
    db.query_sql("CREATE INDEX inputs_team ON inputs (team)")
        .unwrap();
    db.query_sql("CREATE TABLE outputs (id BIGINT PRIMARY KEY, value BIGINT)")
        .unwrap();
    db.query_sql("INSERT INTO inputs (id, team, payload) VALUES (1, 7, 10), (2, 8, 20)")
        .unwrap();
    db.query("CREATE (:Input {key: 'one', value: 10})").unwrap();
    db
}

fn update_input(db: &ConcurrentDatabase, sql: &str, parameters: &[Value]) {
    let mut tx = db
        .begin_transaction(ConcurrentTransactionOptions::optimistic())
        .unwrap();
    tx.query_sql_with_params(sql, parameters).unwrap();
    tx.commit().unwrap();
}

fn stage_output(tx: &mut crate::ConcurrentDatabaseTransaction) {
    tx.query_sql_with_params(
        "INSERT INTO outputs (id, value) VALUES ($1, $2)",
        &[Value::Int(1), Value::Int(99)],
    )
    .unwrap();
}

#[test]
fn dependency_read_transaction_owns_complete_sql_and_cypher_capture() {
    let mut db = fixture();
    let mut tx = db
        .begin_transaction_with_isolation(
            TransactionIsolation::Serializable,
            TransactionReadDependencyLimits::default(),
        )
        .unwrap();
    let epoch = tx.read_dependency_usage().unwrap().source_epoch;
    let rows = tx
        .query_sql_with_params("SELECT payload FROM inputs WHERE id = $1", &[Value::Int(1)])
        .unwrap()
        .rows;
    assert_eq!(rows[0]["payload"], Value::Int(10));
    let sql = tx.read_dependency_usage().unwrap();
    assert_eq!(sql.entries, 2, "schema and one exact relational key");
    assert_eq!(sql.exact_relational_rows, 1);
    tx.query_with_params(
        "MATCH (n:Input) WHERE n.key = $key RETURN n.value",
        &BTreeMap::from([("key".into(), Value::String("one".into()))]),
    )
    .unwrap();
    let graph = tx.read_dependency_usage().unwrap();
    assert_eq!(graph.source_epoch, epoch);
    assert!(graph.entries > sql.entries);
    assert!(!graph.refused);
    tx.query_sql("INSERT INTO outputs (id, value) VALUES (1, 10)")
        .unwrap();
    assert_eq!(
        tx.query_sql("SELECT value FROM outputs WHERE id = 1")
            .unwrap()
            .rows[0]["value"],
        Value::Int(10)
    );
    tx.commit().unwrap();
    assert_eq!(
        db.query_sql("SELECT value FROM outputs")
            .unwrap()
            .rows
            .len(),
        1
    );
}

#[test]
fn serializable_write_skew_matches_a_serial_reference_and_preserves_default_si() {
    for isolation in [
        TransactionIsolation::SnapshotIsolation,
        TransactionIsolation::Serializable,
    ] {
        let mut database = Database::new();
        database
            .query_sql("CREATE TABLE shifts (id BIGINT PRIMARY KEY, active BOOLEAN)")
            .unwrap();
        database
            .query_sql("INSERT INTO shifts (id, active) VALUES (1, true), (2, true)")
            .unwrap();
        let db = ConcurrentDatabase::new(database);
        let config = ConcurrentTransactionOptions::optimistic().with_isolation(isolation);
        let mut first = db.begin_transaction(config).unwrap();
        let mut second = db.begin_transaction(config).unwrap();
        for tx in [&mut first, &mut second] {
            assert_eq!(
                tx.query_sql("SELECT id FROM shifts WHERE active = true")
                    .unwrap()
                    .rows
                    .len(),
                2
            );
        }
        first
            .query_sql_with_params(
                "UPDATE shifts SET active = false WHERE id = $1",
                &[Value::Int(1)],
            )
            .unwrap();
        second
            .query_sql_with_params(
                "UPDATE shifts SET active = false WHERE id = $1",
                &[Value::Int(2)],
            )
            .unwrap();
        first.commit().unwrap();
        let epoch = db.commit_epoch().unwrap();
        let result = second.commit();
        if isolation == TransactionIsolation::Serializable {
            assert!(result.unwrap_err().is_retryable_transaction_conflict());
            assert_eq!(db.commit_epoch().unwrap(), epoch);
            // Either serial order disables one row; the second transaction's
            // read-check fails once it observes only one active row.
            assert_eq!(
                db.query_sql("SELECT id FROM shifts WHERE active = true")
                    .unwrap()
                    .rows
                    .len(),
                1
            );
        } else {
            result.unwrap();
            assert!(db
                .query_sql("SELECT id FROM shifts WHERE active = true")
                .unwrap()
                .rows
                .is_empty());
        }
    }
}

#[test]
fn serializable_empty_prefix_predicate_payload_aba_and_schema_changes_conflict() {
    for (read, parameters, writes) in [
        (
            "SELECT payload FROM inputs WHERE id = $1",
            vec![Value::Int(3)],
            vec!["INSERT INTO inputs (id, team, payload) VALUES (3, 9, 30)"],
        ),
        (
            "SELECT payload FROM inputs WHERE team = $1",
            vec![Value::Int(9)],
            vec!["INSERT INTO inputs (id, team, payload) VALUES (3, 9, 30)"],
        ),
        (
            "SELECT payload FROM inputs WHERE team = $1",
            vec![Value::Int(9)],
            vec!["UPDATE inputs SET team = 9 WHERE id = 1"],
        ),
        (
            "SELECT payload FROM inputs WHERE team = $1",
            vec![Value::Int(7)],
            vec!["UPDATE inputs SET team = 9 WHERE id = 1"],
        ),
        (
            "SELECT payload FROM inputs WHERE id = $1",
            vec![Value::Int(1)],
            vec!["UPDATE inputs SET payload = 11 WHERE id = 1"],
        ),
        (
            "SELECT payload FROM inputs WHERE id = $1",
            vec![Value::Int(1)],
            vec![
                "DELETE FROM inputs WHERE id = 1",
                "INSERT INTO inputs (id, team, payload) VALUES (1, 7, 10)",
            ],
        ),
        (
            "SELECT payload FROM inputs WHERE id = $1",
            vec![Value::Int(1)],
            vec!["CREATE TABLE new_schema (id BIGINT PRIMARY KEY)"],
        ),
    ] {
        let db = ConcurrentDatabase::new(fixture());
        let mut reader = db
            .begin_transaction(options(crate::ConcurrentTransactionMode::Optimistic))
            .unwrap();
        reader.query_sql_with_params(read, &parameters).unwrap();
        stage_output(&mut reader);
        for write in writes {
            update_input(&db, write, &[]);
        }
        let epoch = db.commit_epoch().unwrap();
        assert!(
            reader
                .commit()
                .unwrap_err()
                .is_retryable_transaction_conflict(),
            "{read}"
        );
        assert_eq!(db.commit_epoch().unwrap(), epoch);
        assert!(db
            .query_sql("SELECT id FROM outputs")
            .unwrap()
            .rows
            .is_empty());
    }
}

#[test]
fn serializable_exact_mutations_allow_disjoint_writers() {
    for statement in [
        "UPDATE inputs SET payload = 11 WHERE id = $1",
        "DELETE FROM inputs WHERE id = $1",
    ] {
        let db = ConcurrentDatabase::new(fixture());
        let mut first = db
            .begin_transaction(options(crate::ConcurrentTransactionMode::Optimistic))
            .unwrap();
        first
            .query_sql_with_params(statement, &[Value::Int(1)])
            .unwrap();
        update_input(&db, "UPDATE inputs SET payload = 21 WHERE id = 2", &[]);
        first.commit().unwrap();
        assert_eq!(
            db.query_sql("SELECT payload FROM inputs WHERE id = 2")
                .unwrap()
                .rows[0]["payload"],
            Value::Int(21)
        );
        let rows = db
            .query_sql("SELECT payload FROM inputs WHERE id = 1")
            .unwrap()
            .rows;
        if statement.starts_with("DELETE") {
            assert!(rows.is_empty());
        } else {
            assert_eq!(rows[0]["payload"], Value::Int(11));
        }
    }
}

#[test]
fn serializable_composite_writes_require_the_complete_key() {
    for (predicate, conflict) in [
        ("account = 1 AND tenant = 1", false),
        ("tenant = 1", true),
        ("tenant = 1 AND account = 2", true),
    ] {
        let mut initial = fixture();
        initial.query_sql("CREATE TABLE balances (tenant BIGINT, account BIGINT, amount BIGINT, PRIMARY KEY (tenant, account))").unwrap();
        initial
            .query_sql("INSERT INTO balances VALUES (1, 1, 10), (1, 2, 20)")
            .unwrap();
        let db = ConcurrentDatabase::new(initial);
        let mut first = db
            .begin_transaction(options(crate::ConcurrentTransactionMode::Optimistic))
            .unwrap();
        first
            .query_sql(&format!(
                "UPDATE balances SET amount = 11 WHERE {predicate}"
            ))
            .unwrap();
        update_input(
            &db,
            "UPDATE balances SET amount = 22 WHERE tenant = 1 AND account = 2",
            &[],
        );
        let result = first.commit();
        if conflict {
            assert!(result.unwrap_err().is_retryable_transaction_conflict());
        } else {
            result.unwrap();
        }
        let rows = db
            .query_sql("SELECT amount FROM balances ORDER BY account")
            .unwrap()
            .rows;
        assert_eq!(
            rows[0]["amount"],
            Value::Int(if conflict { 10 } else { 11 })
        );
        assert_eq!(rows[1]["amount"], Value::Int(22));
    }
}

#[test]
fn serializable_mutations_guard_absent_keys_and_predicates() {
    for (predicate, concurrent) in [
        ("id = 9", "INSERT INTO inputs VALUES (9, 7, 10)"),
        (
            "id = 1 AND team = 9",
            "UPDATE inputs SET team = 9 WHERE id = 1",
        ),
        (
            "id = 9 OR team = 9",
            "UPDATE inputs SET team = 9 WHERE id = 2",
        ),
    ] {
        let db = ConcurrentDatabase::new(fixture());
        let mut first = db
            .begin_transaction(options(crate::ConcurrentTransactionMode::Optimistic))
            .unwrap();
        first
            .query_sql(&format!("UPDATE inputs SET payload = 11 WHERE {predicate}"))
            .unwrap();
        stage_output(&mut first);
        update_input(&db, concurrent, &[]);
        assert!(first
            .commit()
            .unwrap_err()
            .is_retryable_transaction_conflict());
        assert!(db
            .query_sql("SELECT value FROM outputs")
            .unwrap()
            .rows
            .is_empty());
    }
}

#[test]
fn serializable_disjoint_exact_and_table_scopes_allow_progress() {
    for read in [
        "SELECT payload FROM inputs WHERE id = 1",
        "SELECT payload FROM inputs WHERE team = 7",
    ] {
        let db = ConcurrentDatabase::new(fixture());
        let mut reader = db
            .begin_transaction(options(crate::ConcurrentTransactionMode::Optimistic))
            .unwrap();
        reader.query_sql(read).unwrap();
        stage_output(&mut reader);
        update_input(&db, "UPDATE inputs SET payload = 21 WHERE id = 2", &[]);
        reader.commit().unwrap();
        assert_eq!(
            db.query_sql("SELECT value FROM outputs").unwrap().rows[0]["value"],
            Value::Int(99)
        );
    }
}

#[test]
fn serializable_earlier_statement_and_join_parent_changes_remain_dependencies() {
    for read in [
        "SELECT payload FROM inputs WHERE id = 1",
        "SELECT c.payload FROM inputs AS c INNER JOIN inputs AS p ON c.id = p.id WHERE c.id = 1",
    ] {
        let db = ConcurrentDatabase::new(fixture());
        let mut tx = db
            .begin_transaction(options(crate::ConcurrentTransactionMode::Optimistic))
            .unwrap();
        tx.query_sql(read).unwrap();
        tx.query_sql("SELECT payload FROM inputs WHERE id = 2")
            .unwrap();
        stage_output(&mut tx);
        update_input(&db, "UPDATE inputs SET payload = 12 WHERE id = 1", &[]);
        assert!(tx.commit().unwrap_err().is_retryable_transaction_conflict());
    }
}

#[test]
fn serializable_mixed_graph_sql_reads_and_empty_graph_plans_conflict() {
    for read in [
        "MATCH (n:Input) WHERE n.key = 'one' RETURN n.value",
        "MATCH (n:Input) WHERE n.key IN [] RETURN n.value",
    ] {
        let db = ConcurrentDatabase::new(fixture());
        let mut tx = db
            .begin_transaction(options(crate::ConcurrentTransactionMode::Optimistic))
            .unwrap();
        tx.query(read).unwrap();
        stage_output(&mut tx);
        db.query("MATCH (n:Input {key: 'one'}) SET n.value = 11")
            .unwrap();
        assert!(tx.commit().unwrap_err().is_retryable_transaction_conflict());
    }
}

#[test]
fn dependency_read_refusal_is_sticky_after_ignored_errors_and_statement_restore() {
    for bad in [
        "SELECT now()",
        "SELECT FROM",
        "INSERT INTO inputs (id, team, payload) VALUES (1, 7, 20)",
    ] {
        let db = ConcurrentDatabase::new(fixture());
        let mut tx = db
            .begin_transaction(options(crate::ConcurrentTransactionMode::Pessimistic))
            .unwrap();
        assert!(tx.query_sql(bad).is_err());
        assert!(tx.read_dependency_usage().unwrap().refused);
        // A rejected INSERT retains its statement locks under the existing
        // pessimistic contract. Read/parse failures own no such locks.
        if !bad.starts_with("INSERT") {
            update_input(&db, "UPDATE inputs SET payload = 12 WHERE id = 2", &[]);
        }
        assert!(matches!(
            tx.query_sql("SELECT id FROM inputs"),
            Err(HawDBError::TransactionReadDependencyRefused { .. })
        ));
        let epoch = db.commit_epoch().unwrap();
        let err = tx.commit().unwrap_err();
        assert!(matches!(
            err,
            HawDBError::TransactionReadDependencyRefused { .. }
        ));
        assert!(!err.is_retryable_transaction_conflict());
        assert_eq!(db.commit_epoch().unwrap(), epoch);
    }
}

#[test]
fn dependency_read_capture_overflow_preserves_old_evidence_and_never_commits() {
    let db = ConcurrentDatabase::new(fixture());
    let mut config = options(crate::ConcurrentTransactionMode::Optimistic);
    config.read_dependency_limits.entries = NonZeroUsize::new(1).unwrap();
    let mut tx = db.begin_transaction(config).unwrap();
    let before = tx.read_dependency_usage().unwrap();
    assert!(matches!(
        tx.query_sql("SELECT id FROM inputs WHERE id = 1"),
        Err(HawDBError::TransactionReadDependencyRefused { .. })
    ));
    let after = tx.read_dependency_usage().unwrap();
    assert_eq!(before.entries, after.entries);
    assert_eq!(before.estimated_bytes, after.estimated_bytes);
    assert!(after.refused);
    assert!(matches!(
        tx.commit(),
        Err(HawDBError::TransactionReadDependencyRefused { .. })
    ));
    config.read_dependency_limits.bytes = NonZeroUsize::new(1).unwrap();
    assert!(matches!(
        db.begin_transaction(config),
        Err(HawDBError::TransactionReadDependencyRefused { .. })
    ));
    assert_eq!(
        db.query_sql("SELECT id FROM outputs").unwrap().rows.len(),
        0
    );
}

#[test]
fn serializable_pessimistic_and_conflict_noop_rebase_cannot_bypass_reads() {
    for mode in [
        crate::ConcurrentTransactionMode::Optimistic,
        crate::ConcurrentTransactionMode::Pessimistic,
    ] {
        let db = ConcurrentDatabase::new(fixture());
        let mut tx = db.begin_transaction(options(mode)).unwrap();
        tx.query_sql("SELECT payload FROM inputs WHERE id = 1")
            .unwrap();
        update_input(&db, "UPDATE inputs SET payload = 12 WHERE id = 1", &[]);
        tx.query_sql("INSERT INTO outputs (id, value) VALUES (1, 99) ON CONFLICT (id) DO NOTHING")
            .unwrap();
        assert!(tx.commit().unwrap_err().is_retryable_transaction_conflict());
        assert!(db
            .query_sql("SELECT id FROM outputs")
            .unwrap()
            .rows
            .is_empty());
    }

    // A SELECT would disqualify optimistic conflict-noop rebase. Keep this
    // transaction mutation-only so the actual rebase eligibility path runs.
    for isolation in [
        TransactionIsolation::SnapshotIsolation,
        TransactionIsolation::Serializable,
    ] {
        let db = ConcurrentDatabase::new(fixture());
        let mut tx = db
            .begin_transaction(ConcurrentTransactionOptions::optimistic().with_isolation(isolation))
            .unwrap();
        tx.query_sql("INSERT INTO outputs (id, value) VALUES (1, 99) ON CONFLICT (id) DO NOTHING")
            .unwrap();
        update_input(&db, "INSERT INTO outputs (id, value) VALUES (2, 88)", &[]);
        match isolation {
            TransactionIsolation::SnapshotIsolation => {
                tx.commit().unwrap();
                assert_eq!(
                    db.query_sql("SELECT id FROM outputs").unwrap().rows.len(),
                    2
                );
            }
            TransactionIsolation::Serializable => {
                let error = tx.commit().unwrap_err();
                assert!(error.is_retryable_transaction_conflict());
                assert!(error.to_string().contains("read dependency"));
                assert_eq!(
                    db.query_sql("SELECT id FROM outputs").unwrap().rows[0]["id"],
                    Value::Int(2)
                );
            }
        }
    }
}

#[test]
fn serializable_conflict_never_appends_wal_and_success_reopens_whole() {
    for (group, durability, mode) in [false, true].into_iter().flat_map(|group| {
        [
            crate::DurabilityPolicy::SyncOnEveryWrite,
            crate::DurabilityPolicy::SyncOnCheckpoint,
        ]
        .into_iter()
        .flat_map(move |durability| {
            [
                crate::ConcurrentTransactionMode::Optimistic,
                crate::ConcurrentTransactionMode::Pessimistic,
            ]
            .into_iter()
            .map(move |mode| (group, durability, mode))
        })
    }) {
        let path = super::super::unique_test_dir("serializable_wal");
        let mut database = Database::open_with_durability(&path, durability).unwrap();
        database
            .query_sql("CREATE TABLE inputs (id BIGINT PRIMARY KEY, payload BIGINT)")
            .unwrap();
        database
            .query_sql("CREATE TABLE outputs (id BIGINT PRIMARY KEY, value BIGINT)")
            .unwrap();
        database
            .query_sql("INSERT INTO inputs (id, payload) VALUES (1, 10)")
            .unwrap();
        let db = if group {
            ConcurrentDatabase::new_with_wal_group_commit(
                database,
                WalGroupCommitConfig::benchmark_candidate(
                    NonZeroUsize::new(2).unwrap(),
                    NonZeroU64::new(1024 * 1024).unwrap(),
                    Duration::from_millis(1),
                )
                .unwrap(),
            )
        } else {
            ConcurrentDatabase::new(database)
        };
        let mut tx = db.begin_transaction(options(mode)).unwrap();
        tx.query_sql("SELECT payload FROM inputs WHERE id = 1")
            .unwrap();
        update_input(&db, "UPDATE inputs SET payload = 12 WHERE id = 1", &[]);
        // A staged pessimistic writer already excludes optimistic publishers.
        // Change the read input before acquiring this writer's output locks.
        stage_output(&mut tx);
        let wal_path = super::super::active_wal_path(&path);
        let before = std::fs::read(&wal_path).unwrap();
        let selector = super::active_runtime_manifest_path(&path);
        let selector_before = std::fs::read(&selector).unwrap();
        let epoch = db.commit_epoch().unwrap();
        assert!(tx.commit().unwrap_err().is_retryable_transaction_conflict());
        assert_eq!(std::fs::read(&wal_path).unwrap(), before);
        assert_eq!(std::fs::read(&selector).unwrap(), selector_before);
        assert_eq!(db.commit_epoch().unwrap(), epoch);
        drop(db);
        let mut reopened = Database::open(&path).unwrap();
        assert_eq!(
            reopened
                .query_sql("SELECT payload FROM inputs WHERE id = 1")
                .unwrap()
                .rows[0]["payload"],
            Value::Int(12)
        );
        assert!(reopened
            .query_sql("SELECT id FROM outputs")
            .unwrap()
            .rows
            .is_empty());
        drop(reopened);
        std::fs::remove_dir_all(path).unwrap();
    }
}

#[test]
fn dependency_read_null_duplicate_and_comparison_results_match_ordinary_execution() {
    let mut database = fixture();
    database
        .query_sql("INSERT INTO inputs (id, team, payload) VALUES (3, 7, 30), (4, NULL, 40)")
        .unwrap();
    for (sql, parameters, rows, prefixes) in [
        (
            "SELECT payload FROM inputs WHERE team = $1 ORDER BY payload",
            vec![Value::Int(7)],
            2,
            1,
        ),
        (
            "SELECT payload FROM inputs WHERE team = $1",
            vec![Value::Null],
            0,
            0,
        ),
        (
            "SELECT payload FROM inputs WHERE team IS NULL",
            vec![],
            1,
            0,
        ),
    ] {
        let expected = database
            .query_sql_with_params(sql, &parameters)
            .unwrap()
            .rows;
        let mut tx = database
            .begin_transaction_with_isolation(
                TransactionIsolation::Serializable,
                TransactionReadDependencyLimits::default(),
            )
            .unwrap();
        let actual = tx.query_sql_with_params(sql, &parameters).unwrap().rows;
        assert_eq!(actual, expected, "{sql}");
        assert_eq!(actual.len(), rows);
        assert_eq!(
            tx.read_dependency_usage()
                .unwrap()
                .relational_index_prefixes,
            prefixes
        );
        tx.rollback();
    }
}

#[test]
fn serializable_read_only_retains_its_snapshot_and_returning_rollback_stays_private() {
    let db = ConcurrentDatabase::new(fixture());
    let mut reader = db
        .begin_transaction(options(crate::ConcurrentTransactionMode::Optimistic))
        .unwrap();
    let before = reader
        .query_sql("SELECT payload FROM inputs WHERE id = 1")
        .unwrap()
        .rows;
    update_input(&db, "UPDATE inputs SET payload = 12 WHERE id = 1", &[]);
    assert_eq!(
        reader
            .query_sql("SELECT payload FROM inputs WHERE id = 1")
            .unwrap()
            .rows,
        before
    );
    reader.rollback();
    let mut writer = db
        .begin_transaction(options(crate::ConcurrentTransactionMode::Optimistic))
        .unwrap();
    let result = writer
        .query_sql_with_result("INSERT INTO outputs (id, value) VALUES (1, 99) RETURNING id, value")
        .unwrap();
    assert_eq!(result.output.rows[0]["value"], Value::Int(99));
    writer.rollback();
    assert!(db
        .query_sql("SELECT id FROM outputs")
        .unwrap()
        .rows
        .is_empty());
    let mut writer = db
        .begin_transaction(options(crate::ConcurrentTransactionMode::Optimistic))
        .unwrap();
    writer
        .query_sql_with_result("INSERT INTO outputs (id, value) VALUES (1, 99) RETURNING id, value")
        .unwrap();
    let committed = writer.commit_with_result().unwrap();
    assert_eq!(committed.output.rows[0]["value"], Value::Int(99));
}

#[test]
fn serializable_cancelled_capture_cannot_escape_and_refunds_host_permit() {
    let db = ConcurrentDatabase::new(fixture());
    let governor = super::admission::governor();
    let context = crate::RuntimeTaskContext::default();
    let mut tx = db
        .begin_admitted_transaction(
            options(crate::ConcurrentTransactionMode::Optimistic),
            governor.try_admit(super::admission::request()).unwrap(),
            context.clone(),
        )
        .unwrap();
    tx.query_sql("SELECT payload FROM inputs WHERE id = 1")
        .unwrap();
    stage_output(&mut tx);
    let epoch = db.commit_epoch().unwrap();
    context.cancellation().cancel();
    assert!(tx.query_sql("SELECT id FROM inputs").is_err());
    assert!(tx.read_dependency_usage().unwrap().refused);
    assert!(tx.commit().is_err());
    assert_eq!(db.commit_epoch().unwrap(), epoch);
    assert_eq!(governor.snapshot().active_foreground_tasks, 0);
    assert_eq!(governor.snapshot().admitted_memory_bytes, 0);
    assert!(db
        .query_sql("SELECT id FROM outputs")
        .unwrap()
        .rows
        .is_empty());
}

#[test]
fn dependency_read_unversioned_and_oversized_inputs_refuse_before_private_mutation() {
    for graph in [true, false] {
        let db = ConcurrentDatabase::new(fixture());
        let mut tx = db
            .begin_transaction(options(crate::ConcurrentTransactionMode::Optimistic))
            .unwrap();
        let before = tx.read_dependency_usage().unwrap();
        let result = if graph {
            tx.query_with_params(
                "MATCH (n:Input) RETURN n.value",
                &BTreeMap::from([("unused".into(), Value::List(vec![Value::Int(1)]))]),
            )
        } else {
            tx.query_sql_with_params(
                "SELECT id FROM inputs WHERE id = $1",
                &[Value::String("x".repeat(65537))],
            )
        };
        assert!(matches!(
            result,
            Err(HawDBError::TransactionReadDependencyRefused { .. })
        ));
        let after = tx.read_dependency_usage().unwrap();
        assert_eq!(before.entries, after.entries);
        assert_eq!(before.estimated_bytes, after.estimated_bytes);
        assert!(after.refused);
        assert!(matches!(
            tx.commit(),
            Err(HawDBError::TransactionReadDependencyRefused { .. })
        ));
    }
}

#[test]
fn dependency_read_incompatible_types_and_volatile_values_never_seal() {
    let mut db = fixture();
    assert!(matches!(
        db.query_sql_with_params(
            "SELECT id FROM inputs WHERE id = $1",
            &[Value::String("1".into())]
        ),
        Err(HawDBError::Semantic(_))
    ));
    let mut tx = db
        .begin_transaction_with_isolation(
            TransactionIsolation::Serializable,
            TransactionReadDependencyLimits::default(),
        )
        .unwrap();
    assert!(tx
        .query_sql_with_params(
            "SELECT id FROM inputs WHERE id = $1",
            &[Value::String("1".into())]
        )
        .is_err());
    assert!(tx.read_dependency_usage().unwrap().refused);
    assert!(matches!(
        tx.commit(),
        Err(HawDBError::TransactionReadDependencyRefused { .. })
    ));
    db.query_sql("CREATE TABLE generated (id UUID PRIMARY KEY DEFAULT uuidv7(), payload BIGINT)")
        .unwrap();
    let mut tx = db
        .begin_transaction_with_isolation(
            TransactionIsolation::Serializable,
            TransactionReadDependencyLimits::default(),
        )
        .unwrap();
    assert!(matches!(
        tx.query_sql("INSERT INTO generated (payload) VALUES (1)"),
        Err(HawDBError::TransactionReadDependencyRefused { .. })
    ));
    assert!(matches!(
        tx.commit(),
        Err(HawDBError::TransactionReadDependencyRefused { .. })
    ));
    let mut tx = db
        .begin_transaction_with_isolation(
            TransactionIsolation::Serializable,
            TransactionReadDependencyLimits::default(),
        )
        .unwrap();
    assert!(matches!(
        tx.query("CREATE (:Volatile {at: CURRENT_TIMESTAMP()})"),
        Err(HawDBError::TransactionReadDependencyRefused { .. })
    ));
    assert!(matches!(
        tx.commit(),
        Err(HawDBError::TransactionReadDependencyRefused { .. })
    ));
    assert!(db
        .query("MATCH (n:Volatile) RETURN n")
        .unwrap()
        .rows
        .is_empty());
}

#[test]
fn dependency_read_mixed_numeric_values_keep_exact_results_and_capture_boundaries() {
    let mut db = fixture();
    db.query_sql("INSERT INTO inputs (id, team, payload) VALUES (9007199254740993, 9, 30)")
        .unwrap();
    for (value, expected) in [
        (Value::Float(1.0), vec![Value::Int(1)]),
        (Value::Float(1.25), vec![]),
        (Value::Float(9_007_199_254_740_992.0), vec![]),
    ] {
        let rows = db
            .query_sql_with_params(
                "SELECT id FROM inputs WHERE id = $1",
                std::slice::from_ref(&value),
            )
            .unwrap()
            .rows;
        assert_eq!(
            rows.iter().map(|row| row["id"].clone()).collect::<Vec<_>>(),
            expected
        );
        let mut tx = db
            .begin_transaction_with_isolation(
                TransactionIsolation::Serializable,
                TransactionReadDependencyLimits::default(),
            )
            .unwrap();
        // Valid numeric execution does not authorize a cross-domain point
        // stamp. The existing capture protocol must continue to fail closed.
        assert!(matches!(
            tx.query_sql_with_params("SELECT id FROM inputs WHERE id = $1", &[value]),
            Err(HawDBError::TransactionReadDependencyRefused { .. })
        ));
        assert!(tx.read_dependency_usage().unwrap().refused);
        assert!(matches!(
            tx.commit(),
            Err(HawDBError::TransactionReadDependencyRefused { .. })
        ));
    }
    let mut tx = db
        .begin_transaction_with_isolation(
            TransactionIsolation::Serializable,
            TransactionReadDependencyLimits::default(),
        )
        .unwrap();
    let rows = tx
        .query_sql_with_params(
            "SELECT id FROM inputs WHERE id = $1",
            &[Value::Decimal("9007199254740993.000".parse().unwrap())],
        )
        .unwrap()
        .rows;
    assert_eq!(rows[0]["id"], Value::Int(9_007_199_254_740_993));
    assert_eq!(tx.read_dependency_usage().unwrap().exact_relational_rows, 1);
    tx.commit().unwrap();
}

#[test]
fn dependency_read_nullable_unique_suffix_uses_complete_domain_and_text_stays_case_sensitive() {
    let mut db = fixture();
    db.query_sql("CREATE TABLE nullable_keys (id BIGINT PRIMARY KEY, a BIGINT NOT NULL, b BIGINT, payload BIGINT)").unwrap();
    db.query_sql("CREATE UNIQUE INDEX nullable_ab ON nullable_keys (a, b)")
        .unwrap();
    db.query_sql(
        "INSERT INTO nullable_keys (id, a, b, payload) VALUES (1, 7, NULL, 10), (2, 7, NULL, 20)",
    )
    .unwrap();
    db.query_sql("CREATE TABLE words (id BIGINT PRIMARY KEY, word TEXT)")
        .unwrap();
    db.query_sql("CREATE INDEX words_word ON words (word)")
        .unwrap();
    db.query_sql("INSERT INTO words (id, word) VALUES (1, 'Case'), (2, 'case')")
        .unwrap();
    for word in ["Case", "case"] {
        let sql = "SELECT id FROM words WHERE word = $1";
        let params = [Value::String(word.into())];
        let expected = db.query_sql_with_params(sql, &params).unwrap().rows;
        let mut tx = db
            .begin_transaction_with_isolation(
                TransactionIsolation::Serializable,
                TransactionReadDependencyLimits::default(),
            )
            .unwrap();
        assert_eq!(
            tx.query_sql_with_params(sql, &params).unwrap().rows,
            expected
        );
        assert_eq!(expected.len(), 1);
        tx.rollback();
    }
    let db = ConcurrentDatabase::new(db);
    let mut tx = db
        .begin_transaction(options(crate::ConcurrentTransactionMode::Optimistic))
        .unwrap();
    assert_eq!(
        tx.query_sql_with_params(
            "SELECT payload FROM nullable_keys WHERE a = $1",
            &[Value::Int(7)]
        )
        .unwrap()
        .rows
        .len(),
        2
    );
    let usage = tx.read_dependency_usage().unwrap();
    assert_eq!(usage.relational_index_prefixes, 0);
    assert_eq!(usage.relational_table_domains, 1);
    stage_output(&mut tx);
    update_input(
        &db,
        "UPDATE nullable_keys SET payload = 21 WHERE id = 2",
        &[],
    );
    assert!(tx.commit().unwrap_err().is_retryable_transaction_conflict());
}

#[test]
fn dependency_read_graph_statement_restore_cannot_erase_failure() {
    let mut database = fixture();
    database
        .query("CREATE CONSTRAINT ON :Input(key) ASSERT UNIQUE")
        .unwrap();
    let db = ConcurrentDatabase::new(database);
    let mut tx = db
        .begin_transaction(options(crate::ConcurrentTransactionMode::Pessimistic))
        .unwrap();
    assert!(tx.query("CREATE (:Input {key: 'one', value: 99})").is_err());
    assert!(tx.read_dependency_usage().unwrap().refused);
    assert!(matches!(
        tx.commit(),
        Err(HawDBError::TransactionReadDependencyRefused { .. })
    ));
    let rows = db.query("MATCH (n:Input) RETURN n.value").unwrap().rows;
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0]["n.value"], Value::Int(10));
}

#[test]
fn serializable_cancellation_after_durable_group_flush_preserves_success() {
    let path = super::super::unique_test_dir("serializable_after_sync_cancel");
    let mut database = Database::open(&path).unwrap();
    database
        .query_sql("CREATE TABLE outputs (id BIGINT PRIMARY KEY, value BIGINT)")
        .unwrap();
    let db = ConcurrentDatabase::new_with_wal_group_commit(
        database,
        WalGroupCommitConfig::benchmark_candidate(
            NonZeroUsize::new(2).unwrap(),
            NonZeroU64::new(1024 * 1024).unwrap(),
            Duration::ZERO,
        )
        .unwrap(),
    );
    let governor = super::admission::governor();
    let context = crate::RuntimeTaskContext::default();
    let mut tx = db
        .begin_admitted_transaction(
            options(crate::ConcurrentTransactionMode::Optimistic),
            governor.try_admit(super::admission::request()).unwrap(),
            context.clone(),
        )
        .unwrap();
    stage_output(&mut tx);
    db.cancel_after_next_group_flush(context.cancellation().clone())
        .unwrap();
    tx.commit().unwrap();
    assert!(context.cancellation().is_cancelled());
    assert_eq!(governor.snapshot().active_foreground_tasks, 0);
    assert_eq!(
        db.query_sql("SELECT value FROM outputs").unwrap().rows[0]["value"],
        Value::Int(99)
    );
    drop(db);
    let mut reopened = Database::open(&path).unwrap();
    assert_eq!(
        reopened
            .query_sql("SELECT value FROM outputs")
            .unwrap()
            .rows[0]["value"],
        Value::Int(99)
    );
    drop(reopened);
    std::fs::remove_dir_all(path).unwrap();
}

#[test]
fn serializable_queued_cancellation_prevents_wal_and_publication() {
    let path = super::super::unique_test_dir("serializable_queued_cancel");
    let mut database = Database::open(&path).unwrap();
    database
        .query_sql("CREATE TABLE outputs (id BIGINT PRIMARY KEY, value BIGINT)")
        .unwrap();
    let db = ConcurrentDatabase::new_with_wal_group_commit(
        database,
        WalGroupCommitConfig::benchmark_candidate(
            NonZeroUsize::new(2).unwrap(),
            NonZeroU64::new(1024 * 1024).unwrap(),
            Duration::ZERO,
        )
        .unwrap(),
    );
    let governor = super::admission::governor();
    let context = crate::RuntimeTaskContext::default();
    let mut tx = db
        .begin_admitted_transaction(
            options(crate::ConcurrentTransactionMode::Optimistic),
            governor.try_admit(super::admission::request()).unwrap(),
            context.clone(),
        )
        .unwrap();
    stage_output(&mut tx);
    let wal_path = super::super::active_wal_path(&path);
    let wal = std::fs::read(&wal_path).unwrap();
    let epoch = db.commit_epoch().unwrap();
    let gate = Arc::new((Mutex::new(false), Condvar::new()));
    db.set_group_commit_enqueue_gate(Arc::clone(&gate)).unwrap();
    let worker = std::thread::spawn(move || tx.commit());
    super::crash_recovery::wait_submitted(&db, 1);
    context.cancellation().cancel();
    release_autocommit_reads(&gate);
    assert!(worker
        .join()
        .unwrap()
        .unwrap_err()
        .to_string()
        .contains("cancelled"));
    assert_eq!(governor.snapshot().active_foreground_tasks, 0);
    assert_eq!(std::fs::read(wal_path).unwrap(), wal);
    assert_eq!(db.commit_epoch().unwrap(), epoch);
    assert!(db
        .query_sql("SELECT id FROM outputs")
        .unwrap()
        .rows
        .is_empty());
    drop(db);
    std::fs::remove_dir_all(path).unwrap();
}

#[test]
#[cfg(feature = "test-support")]
fn serializable_group_sync_failure_poisons_access_and_reopens_complete_transactions() {
    assert_group_sync_failure(None);
}

#[cfg(all(unix, feature = "test-support"))]
#[test]
fn disk_capacity_group_sync_failure_preserves_each_members_cause_and_recovery() {
    // ENOSPC is shared by supported Unix hosts; EDQUOT differs on Darwin.
    let quota = if cfg!(target_os = "macos") { 69 } else { 122 };
    for os_code in [28, quota] {
        assert_group_sync_failure(Some(os_code));
    }
}

#[cfg(feature = "test-support")]
fn assert_group_sync_failure(os_code: Option<i32>) {
    let path = super::super::unique_test_dir("serializable_sync_failure");
    let mut database = Database::open(&path).unwrap();
    for table in ["first", "second"] {
        database
            .query_sql(&format!(
                "CREATE TABLE {table} (id BIGINT PRIMARY KEY, value BIGINT, mirror BIGINT)"
            ))
            .unwrap();
        database
            .query_sql(&format!(
                "INSERT INTO {table} (id, value, mirror) VALUES (1, 0, 0)"
            ))
            .unwrap();
    }
    let db = ConcurrentDatabase::new_with_wal_group_commit(
        database,
        WalGroupCommitConfig::benchmark_candidate(
            NonZeroUsize::new(2).unwrap(),
            NonZeroU64::new(1024 * 1024).unwrap(),
            Duration::ZERO,
        )
        .unwrap(),
    );
    let transactions = ["first", "second"].map(|table| {
        let mut tx = db
            .begin_transaction(options(crate::ConcurrentTransactionMode::Optimistic))
            .unwrap();
        tx.query_sql(&format!("SELECT value FROM {table} WHERE id = 1"))
            .unwrap();
        tx.query_sql(&format!(
            "UPDATE {table} SET value = 1, mirror = 1 WHERE id = 1"
        ))
        .unwrap();
        tx
    });
    let gate = Arc::new((Mutex::new(false), Condvar::new()));
    db.set_group_commit_enqueue_gate(Arc::clone(&gate)).unwrap();
    let handles = transactions
        .into_iter()
        .enumerate()
        .map(|(index, tx)| {
            let worker = std::thread::spawn(move || {
                crate::store::set_wal_group_sync_failpoint(os_code.is_none());
                crate::store::set_wal_group_sync_os_error(os_code);
                let result = tx.commit();
                crate::store::set_wal_group_sync_failpoint(false);
                crate::store::set_wal_group_sync_os_error(None);
                result
            });
            super::crash_recovery::wait_submitted(&db, index as u64 + 1);
            worker
        })
        .collect::<Vec<_>>();
    release_autocommit_reads(&gate);
    for worker in handles {
        let error = worker.join().unwrap().unwrap_err();
        assert!(error
            .to_string()
            .contains("WAL group durability barrier failed"));
        assert!(error.to_string().contains("close and reopen"));
        assert!(error.requires_storage_reopen());
        if let Some(os_code) = os_code {
            use crate::error::{DiskCapacityErrorKind, DiskCapacityRecovery};
            assert_eq!(error.sqlstate(), Some("53100"));
            let HawDBError::DiskCapacity(cause) = error else {
                panic!("expected native capacity cause: {error:?}");
            };
            assert_eq!(cause.os_code, Some(os_code));
            assert_eq!(cause.recovery, DiskCapacityRecovery::ReopenRequired);
            assert_eq!(cause.operation, "wal_group_sync");
            assert_eq!(
                cause.kind,
                if os_code == 28 {
                    DiskCapacityErrorKind::StorageFull
                } else {
                    DiskCapacityErrorKind::QuotaExceeded
                }
            );
        } else {
            assert!(matches!(error, HawDBError::StorageIntegrity(_)));
        }
    }
    let snapshot = db.wal_group_commit_snapshot().unwrap();
    assert_eq!(
        snapshot.group_count, 1,
        "both callers shared the failed barrier"
    );
    assert_eq!(snapshot.completed_commits, 0);
    assert_eq!(snapshot.shared_sync_count, 0);
    let poison = db.query_sql("SELECT id FROM first").unwrap_err();
    assert!(poison.to_string().contains("close and reopen"));
    drop(db);
    let mut reopened = Database::open(&path).unwrap();
    let mut recovered = Vec::new();
    for table in ["first", "second"] {
        let rows = reopened
            .query_sql(&format!("SELECT value, mirror FROM {table}"))
            .unwrap()
            .rows;
        assert_eq!(
            rows[0]["value"], rows[0]["mirror"],
            "no partial row transaction"
        );
        recovered.push(rows[0]["value"].clone());
    }
    assert!(
        matches!(
            recovered.as_slice(),
            [Value::Int(0), Value::Int(0)]
                | [Value::Int(1), Value::Int(0)]
                | [Value::Int(1), Value::Int(1)]
        ),
        "only the known queue prefix may recover: {recovered:?}"
    );
    drop(reopened);
    std::fs::remove_dir_all(path).unwrap();
}

fn interleavings() -> Vec<Vec<usize>> {
    fn visit(steps: [usize; 2], schedule: &mut Vec<usize>, result: &mut Vec<Vec<usize>>) {
        if steps == [3, 3] {
            result.push(schedule.clone());
            return;
        }
        for actor in 0..2 {
            if steps[actor] == 3 {
                continue;
            }
            let mut next = steps;
            next[actor] += 1;
            schedule.push(actor);
            visit(next, schedule, result);
            schedule.pop();
        }
    }
    let mut result = Vec::new();
    visit([0, 0], &mut Vec::new(), &mut result);
    result
}

#[test]
fn serializable_all_twenty_read_write_commit_interleavings_match_serial_reference() {
    for schedule in interleavings() {
        let make = || {
            let mut db = Database::new();
            db.query_sql("CREATE TABLE shifts (id BIGINT PRIMARY KEY, active BOOLEAN)")
                .unwrap();
            db.query_sql("INSERT INTO shifts (id, active) VALUES (1, true), (2, true)")
                .unwrap();
            db
        };
        let db = ConcurrentDatabase::new(make());
        let mut transactions = [
            Some(
                db.begin_transaction(options(crate::ConcurrentTransactionMode::Optimistic))
                    .unwrap(),
            ),
            Some(
                db.begin_transaction(options(crate::ConcurrentTransactionMode::Optimistic))
                    .unwrap(),
            ),
        ];
        let mut steps = [0; 2];
        let mut committed = Vec::new();
        for actor in &schedule {
            match steps[*actor] {
                0 => assert_eq!(
                    transactions[*actor]
                        .as_mut()
                        .unwrap()
                        .query_sql("SELECT id FROM shifts WHERE active = true")
                        .unwrap()
                        .rows
                        .len(),
                    2
                ),
                1 => {
                    transactions[*actor]
                        .as_mut()
                        .unwrap()
                        .query_sql_with_params(
                            "UPDATE shifts SET active = false WHERE id = $1",
                            &[Value::Int(*actor as i64 + 1)],
                        )
                        .unwrap();
                }
                _ => match transactions[*actor].take().unwrap().commit() {
                    Ok(_) => committed.push(*actor),
                    Err(error) => assert!(
                        error.is_retryable_transaction_conflict(),
                        "{schedule:?}: {error}"
                    ),
                },
            }
            steps[*actor] += 1;
        }
        assert_eq!(committed.len(), 1, "{schedule:?}");
        let mut reference = make();
        for actor in committed {
            let rows = reference
                .query_sql("SELECT id FROM shifts WHERE active = true")
                .unwrap()
                .rows;
            if rows.len() > 1 {
                reference
                    .query_sql_with_params(
                        "UPDATE shifts SET active = false WHERE id = $1",
                        &[Value::Int(actor as i64 + 1)],
                    )
                    .unwrap();
            }
        }
        assert_eq!(
            db.query_sql("SELECT id, active FROM shifts ORDER BY id")
                .unwrap()
                .rows,
            reference
                .query_sql("SELECT id, active FROM shifts ORDER BY id")
                .unwrap()
                .rows,
            "{schedule:?}"
        );
    }
}

#[test]
#[cfg(not(target_arch = "wasm32"))]
fn serializable_same_workload_latency_abort_and_memory_measurement() {
    use std::time::Instant;
    const CHILD: &str = "HAWDB_TEST_ISOLATION_MEASUREMENT";
    if std::env::var_os(CHILD).is_none() {
        for isolation in ["si", "serializable"] {
            let output = std::process::Command::new(std::env::current_exe().unwrap())
                .args(["--exact", "api::tests::concurrent_transactions::serializable::serializable_same_workload_latency_abort_and_memory_measurement", "--nocapture", "--test-threads=1"])
                .env(CHILD, isolation)
                .output()
                .unwrap();
            assert!(
                output.status.success(),
                "{}",
                String::from_utf8_lossy(&output.stderr)
            );
            eprint!("{}", String::from_utf8_lossy(&output.stderr));
        }
        return;
    }
    let isolation = if std::env::var(CHILD).unwrap() == "si" {
        TransactionIsolation::SnapshotIsolation
    } else {
        TransactionIsolation::Serializable
    };
    {
        let db = ConcurrentDatabase::new(fixture());
        let before = hawdb_qos::ProcessMemorySnapshot::capture().unwrap();
        let mut commit_micros = Vec::new();
        let mut aborts = 0;
        let mut maximum_entries = 0;
        let mut maximum_payload = 0;
        let mut retained_rss = before.resident_bytes;
        for round in 0..32 {
            let mut transactions = Vec::new();
            for writer in 1..=2 {
                let mut tx = db
                    .begin_transaction(
                        ConcurrentTransactionOptions::optimistic().with_isolation(isolation),
                    )
                    .unwrap();
                for key in 0..64 {
                    tx.query_sql_with_params(
                        "SELECT payload FROM inputs WHERE id = $1",
                        &[Value::Int(key)],
                    )
                    .unwrap();
                }
                tx.query_sql_with_params(
                    "UPDATE inputs SET payload = $1 WHERE id = $2",
                    &[Value::Int(round), Value::Int(writer)],
                )
                .unwrap();
                if let Some(usage) = tx.read_dependency_usage() {
                    maximum_entries = maximum_entries.max(usage.entries);
                    maximum_payload = maximum_payload.max(usage.estimated_bytes);
                }
                transactions.push(tx);
            }
            retained_rss = retained_rss.max(
                hawdb_qos::ProcessMemorySnapshot::capture()
                    .unwrap()
                    .resident_bytes,
            );
            for tx in transactions {
                let start = Instant::now();
                let result = tx.commit();
                commit_micros.push(start.elapsed().as_micros());
                if let Err(error) = result {
                    assert!(error.is_retryable_transaction_conflict());
                    aborts += 1;
                }
            }
        }
        commit_micros.sort_unstable();
        assert_eq!(
            aborts,
            if isolation == TransactionIsolation::Serializable {
                32
            } else {
                0
            }
        );
        let after = hawdb_qos::ProcessMemorySnapshot::capture().unwrap();
        eprintln!("serializable_measurement isolation={isolation:?} attempts=64 rounds=32 point_reads_per_attempt=64 p50_commit_us={} p99_commit_us={} aborts={aborts} max_validation_entries={maximum_entries} max_estimated_capture_bytes={maximum_payload} rss_before={} rss_with_captures_max={retained_rss} rss_after={} process_peak_rss={}", commit_micros[32], commit_micros[63], before.resident_bytes, after.resident_bytes, after.peak_resident_bytes);
    }
}

#[test]
#[cfg(not(target_arch = "wasm32"))]
fn serializable_process_crashes_recover_complete_schema_data_prefix() {
    const CHILD_PATH: &str = "HAWDB_TEST_SERIALIZABLE_CRASH_PATH";
    const CHILD_GROUP: &str = "HAWDB_TEST_SERIALIZABLE_CRASH_GROUP";
    const CHILD_RELAXED: &str = "HAWDB_TEST_SERIALIZABLE_CRASH_RELAXED";
    const SELF: &str = "api::tests::concurrent_transactions::serializable::serializable_process_crashes_recover_complete_schema_data_prefix";
    if let Some(path) = std::env::var_os(CHILD_PATH) {
        let path = std::path::PathBuf::from(path);
        let relaxed = std::env::var(CHILD_RELAXED).unwrap() == "true";
        let durability = if relaxed {
            crate::DurabilityPolicy::SyncOnCheckpoint
        } else {
            crate::DurabilityPolicy::SyncOnEveryWrite
        };
        let database = Database::open_with_durability(&path, durability).unwrap();
        let db = if std::env::var(CHILD_GROUP).unwrap() == "true" {
            ConcurrentDatabase::new_with_wal_group_commit(
                database,
                WalGroupCommitConfig::benchmark_candidate(
                    NonZeroUsize::new(2).unwrap(),
                    NonZeroU64::new(1024 * 1024).unwrap(),
                    Duration::ZERO,
                )
                .unwrap(),
            )
        } else {
            ConcurrentDatabase::new(database)
        };
        let mut tx = db
            .begin_transaction(options(crate::ConcurrentTransactionMode::Optimistic))
            .unwrap();
        tx.query_sql("SELECT id FROM baseline WHERE id = 1")
            .unwrap();
        tx.query_sql("CREATE TABLE born (id BIGINT PRIMARY KEY, value BIGINT)")
            .unwrap();
        tx.query_sql("INSERT INTO born (id, value) VALUES (1, 73)")
            .unwrap();
        tx.query("CREATE (:SerialBorn {value: 73})").unwrap();
        tx.commit().unwrap();
        let evidence = std::fs::File::create(path.join("acknowledged")).unwrap();
        evidence.sync_all().unwrap();
        db.checkpoint().unwrap();
        panic!("configured process crash point was not reached");
    }
    for group in [false, true] {
        for relaxed in [false, true] {
            for (stage, minimum, maximum) in [
                ("before_wal_append", 0, 0),
                ("after_wal_append", 0, 1),
                ("after_wal_sync", 1, 1),
                ("during_checkpoint_publication", 1, 1),
            ] {
                // Relaxed commits need not execute the per-write sync hook.
                // Their explicit checkpoint still qualifies the stronger barrier.
                if relaxed && stage == "after_wal_sync" {
                    continue;
                }
                let path = super::super::unique_test_dir("serializable_process_crash");
                let baseline_epoch = {
                    let mut database = Database::open(&path).unwrap();
                    database
                        .query_sql("CREATE TABLE baseline (id BIGINT PRIMARY KEY)")
                        .unwrap();
                    database
                        .query_sql("INSERT INTO baseline (id) VALUES (1)")
                        .unwrap();
                    database.checkpoint().unwrap();
                    database.commit_epoch().unwrap()
                };
                let log = std::fs::File::create(path.join("child.log")).unwrap();
                let mut child = std::process::Command::new(std::env::current_exe().unwrap())
                    .args(["--exact", SELF, "--nocapture"])
                    .env(CHILD_PATH, &path)
                    .env(CHILD_GROUP, group.to_string())
                    .env(CHILD_RELAXED, relaxed.to_string())
                    .env("HAWDB_TEST_PROCESS_CRASH_POINT", stage)
                    .stdout(log.try_clone().unwrap())
                    .stderr(log)
                    .spawn()
                    .unwrap();
                let deadline = std::time::Instant::now() + Duration::from_secs(60);
                let status = loop {
                    if let Some(status) = child.try_wait().unwrap() {
                        break status;
                    }
                    if std::time::Instant::now() >= deadline {
                        child.kill().unwrap();
                        child.wait().unwrap();
                        panic!("process crash child timed out: {}", path.display());
                    }
                    std::thread::sleep(Duration::from_millis(10));
                };
                assert_eq!(
                    status.code(),
                    Some(86),
                    "{stage}/{group}/{relaxed}: {}",
                    std::fs::read_to_string(path.join("child.log")).unwrap()
                );
                let mut reopened = Database::open(&path).unwrap();
                let committed = reopened.commit_epoch().unwrap() - baseline_epoch;
                assert!(
                    (minimum..=maximum).contains(&committed),
                    "{stage}: {committed}"
                );
                let born = reopened.query_sql("SELECT value FROM born WHERE id = 1");
                let graph = reopened
                    .query("MATCH (n:SerialBorn) RETURN n.value AS value")
                    .unwrap()
                    .rows;
                if committed == 0 {
                    assert!(born.is_err(), "uncommitted schema must not survive alone");
                    assert!(graph.is_empty());
                } else {
                    assert_eq!(born.unwrap().rows[0]["value"], Value::Int(73));
                    assert_eq!(graph[0]["value"], Value::Int(73));
                }
                if path.join("acknowledged").exists() {
                    assert_eq!(committed, 1);
                }
                drop(reopened);
                std::fs::remove_dir_all(path).unwrap();
            }
        }
    }
}

#[test]
fn serializable_separate_join_parent_changes_and_absence_are_complete() {
    for (initial, change) in [
        (true, "UPDATE parents SET payload = 11 WHERE id = 1"),
        (true, "UPDATE parents SET visible = false WHERE id = 1"),
        (true, "DELETE FROM parents WHERE id = 1"),
        (
            false,
            "INSERT INTO parents (id, visible, payload) VALUES (1, true, 10)",
        ),
    ] {
        let mut database = fixture();
        database
            .query_sql(
                "CREATE TABLE parents (id BIGINT PRIMARY KEY, visible BOOLEAN, payload BIGINT)",
            )
            .unwrap();
        if initial {
            database
                .query_sql("INSERT INTO parents (id, visible, payload) VALUES (1, true, 10)")
                .unwrap();
        }
        let query = "SELECT p.payload FROM inputs AS c INNER JOIN parents AS p ON c.id = p.id WHERE c.id = $1 AND p.visible = true";
        let expected = database
            .query_sql_with_params(query, &[Value::Int(1)])
            .unwrap();
        let db = ConcurrentDatabase::new(database);
        let mut tx = db
            .begin_transaction(options(crate::ConcurrentTransactionMode::Optimistic))
            .unwrap();
        assert_eq!(
            tx.query_sql_with_params(query, &[Value::Int(1)])
                .unwrap()
                .rows,
            expected.rows
        );
        assert_eq!(
            tx.read_dependency_usage().unwrap().relational_table_domains,
            2
        );
        stage_output(&mut tx);
        update_input(&db, change, &[]);
        assert!(tx.commit().unwrap_err().is_retryable_transaction_conflict());
        assert!(db
            .query_sql("SELECT id FROM outputs")
            .unwrap()
            .rows
            .is_empty());
    }
}

#[test]
fn serializable_graph_aggregate_and_adjacency_changes_invalidate_inputs() {
    for query in [
        "MATCH (n:Input) RETURN count(n) AS total",
        "MATCH (n:Input)-[:LINK]->(m:Target) WHERE id(n) = $root RETURN m.value",
    ] {
        let mut database = fixture();
        database.query("CREATE (:Target {value: 1})").unwrap();
        database
            .query("MATCH (n:Input), (m:Target) CREATE (n)-[:LINK]->(m)")
            .unwrap();
        let root = database
            .query("MATCH (n:Input) RETURN id(n) AS id")
            .unwrap()
            .rows[0]["id"]
            .clone();
        let parameters = BTreeMap::from([("root".into(), root)]);
        let expected = database.query_with_params(query, &parameters).unwrap();
        let db = ConcurrentDatabase::new(database);
        let mut tx = db
            .begin_transaction(options(crate::ConcurrentTransactionMode::Optimistic))
            .unwrap();
        assert_eq!(
            tx.query_with_params(query, &parameters).unwrap().rows,
            expected.rows
        );
        stage_output(&mut tx);
        if query.contains("count") {
            db.query("CREATE (:Input {key: 'two', value: 20})").unwrap();
        } else {
            db.query("MATCH (n:Input)-[r:LINK]->(m:Target) DELETE r")
                .unwrap();
        }
        assert!(tx.commit().unwrap_err().is_retryable_transaction_conflict());
    }
}

#[test]
fn serializable_graph_label_scope_allows_unrelated_canonical_writer() {
    let mut database = fixture();
    database.query("CREATE (:Other {value: 1})").unwrap();
    let db = ConcurrentDatabase::new(database);
    let mut tx = db
        .begin_transaction(options(crate::ConcurrentTransactionMode::Optimistic))
        .unwrap();
    tx.query("MATCH (n:Input) RETURN n.value").unwrap();
    assert!(!tx.read_dependency_usage().unwrap().whole_database_barrier);
    stage_output(&mut tx);
    let mut other = db
        .begin_transaction(ConcurrentTransactionOptions::optimistic())
        .unwrap();
    other.query("MATCH (n:Other) SET n.value = 2").unwrap();
    other.commit().unwrap();
    tx.commit().unwrap();
}

#[test]
fn dependency_read_borrowed_cancellation_and_late_parse_error_are_sticky() {
    for cancel in [false, true] {
        let mut database = fixture();
        let context = crate::RuntimeTaskContext::default();
        let mut tx = database
            .begin_transaction_with_isolation_and_context(
                TransactionIsolation::Serializable,
                TransactionReadDependencyLimits::default(),
                &context,
            )
            .unwrap();
        tx.query_sql("INSERT INTO outputs (id, value) VALUES (1, 99)")
            .unwrap();
        if cancel {
            context.cancellation().cancel();
        }
        assert!(tx
            .query_sql(if cancel {
                "SELECT id FROM inputs"
            } else {
                "SELECT FROM"
            })
            .is_err());
        assert!(tx.read_dependency_usage().unwrap().refused);
        assert!(matches!(
            tx.commit().unwrap_err(),
            HawDBError::TransactionReadDependencyRefused { .. }
        ));
        assert!(database
            .query_sql("SELECT id FROM outputs")
            .unwrap()
            .rows
            .is_empty());
    }
}

#[test]
fn dependency_read_sql_aggregate_and_variable_traversal_are_explicitly_refused() {
    let db = ConcurrentDatabase::new(fixture());
    let mut tx = db
        .begin_transaction(options(crate::ConcurrentTransactionMode::Optimistic))
        .unwrap();
    assert!(matches!(
        tx.query_sql("SELECT count(*) FROM inputs"),
        Err(HawDBError::TransactionReadDependencyRefused { .. })
    ));
    assert!(tx.read_dependency_usage().unwrap().refused);
    let mut tx = db
        .begin_transaction(options(crate::ConcurrentTransactionMode::Optimistic))
        .unwrap();
    assert!(tx
        .query("MATCH (n:Input)-[:LINK*1..3]->(m) RETURN m")
        .is_err());
    assert!(tx.read_dependency_usage().unwrap().refused);
    assert!(matches!(
        tx.commit(),
        Err(HawDBError::TransactionReadDependencyRefused { .. })
    ));
}

#[test]
fn dependency_read_parameterized_results_match_profiled_ordinary_access() {
    let mut database = fixture();
    database
        .query_sql("CREATE TABLE fractions (id BIGINT PRIMARY KEY, value DOUBLE PRECISION)")
        .unwrap();
    database
        .query_sql("INSERT INTO fractions (id, value) VALUES (1, 1.5)")
        .unwrap();
    for (query, parameters, exact, prefix) in [
        (
            "SELECT payload FROM inputs WHERE id = $1",
            vec![Value::Int(1)],
            1,
            0,
        ),
        (
            "SELECT payload FROM inputs WHERE team = $1",
            vec![Value::Int(7)],
            0,
            1,
        ),
        (
            "SELECT id FROM inputs WHERE payload > $1 ORDER BY id LIMIT 1",
            vec![Value::Int(0)],
            0,
            0,
        ),
        (
            "SELECT id FROM fractions WHERE value = $1",
            vec![Value::Float(1.5)],
            0,
            0,
        ),
    ] {
        let profiled = database
            .begin_read_transaction()
            .unwrap()
            .query_sql_with_params_options_profiled(
                query,
                &parameters,
                crate::QueryStreamOptions::default(),
            )
            .unwrap();
        assert!(!profiled.profile.operator_cardinality_profiles.is_empty());
        let mut tx = database
            .begin_transaction_with_isolation(
                TransactionIsolation::Serializable,
                TransactionReadDependencyLimits::default(),
            )
            .unwrap();
        assert_eq!(
            tx.query_sql_with_params(query, &parameters).unwrap().rows,
            profiled.output.rows
        );
        let usage = tx.read_dependency_usage().unwrap();
        assert_eq!(usage.exact_relational_rows, exact);
        assert_eq!(usage.relational_index_prefixes, prefix);
        assert_eq!(
            usage.relational_table_domains,
            usize::from(exact + prefix == 0)
        );
        eprintln!("transaction_capture_access query={query:?} ordinary_operator={:?} exact={exact} prefix={prefix} domains={}", profiled.profile.operator_cardinality_profiles[0].operator, usage.relational_table_domains);
        tx.commit().unwrap();
    }
}

#[test]
fn serializable_borrowed_cancel_before_commit_discards_private_writes() {
    let mut database = fixture();
    let context = crate::RuntimeTaskContext::default();
    let mut tx = database
        .begin_transaction_with_isolation_and_context(
            TransactionIsolation::Serializable,
            TransactionReadDependencyLimits::default(),
            &context,
        )
        .unwrap();
    tx.query_sql("INSERT INTO outputs (id, value) VALUES (1, 99)")
        .unwrap();
    context.cancellation().cancel();
    assert!(tx.commit().is_err());
    assert!(database
        .query_sql("SELECT id FROM outputs")
        .unwrap()
        .rows
        .is_empty());
}

fn district_reader(
    read: &str,
    warehouse: i64,
) -> (ConcurrentDatabase, crate::ConcurrentDatabaseTransaction) {
    let mut db = fixture();
    db.query_sql("CREATE TABLE district (w BIGINT, d BIGINT, amount BIGINT, PRIMARY KEY(w,d))")
        .unwrap();
    db.query_sql("INSERT INTO district VALUES (1,1,10),(1,2,20),(2,1,30)")
        .unwrap();
    let db = ConcurrentDatabase::new(db);
    let mut reader = db
        .begin_transaction(options(crate::ConcurrentTransactionMode::Optimistic))
        .unwrap();
    reader
        .query_sql_with_params(read, &[Value::Int(warehouse)])
        .unwrap();
    let usage = reader.read_dependency_usage().unwrap();
    assert_eq!(usage.relational_index_prefixes, 1, "{read}");
    assert_eq!(usage.relational_table_domains, 0);
    stage_output(&mut reader);
    (db, reader)
}

#[test]
fn serializable_primary_prefix_distinguishes_rows_and_membership() {
    let keys = "SELECT d FROM district WHERE w=$1 ORDER BY d";
    let payload = "SELECT amount FROM district WHERE w=$1";
    for (read, write, conflicts) in [
        (
            keys,
            "UPDATE district SET amount=11 WHERE w=1 AND d=1",
            false,
        ),
        (keys, "INSERT INTO district VALUES (2,2,40)", false),
        (
            payload,
            "UPDATE district SET amount=11 WHERE w=2 AND d=1",
            false,
        ),
        (
            payload,
            "UPDATE district SET amount=11 WHERE w=1 AND d=1",
            true,
        ),
        (
            "SELECT d FROM district WHERE w=$1 AND amount=10",
            "UPDATE district SET amount=11 WHERE w=1 AND d=1",
            true,
        ),
        (
            "SELECT d FROM district WHERE w=$1 ORDER BY amount",
            "UPDATE district SET amount=99 WHERE w=1 AND d=1",
            true,
        ),
        (
            "SELECT * FROM district WHERE w=$1",
            "UPDATE district SET amount=11 WHERE w=1 AND d=1",
            true,
        ),
        (keys, "INSERT INTO district VALUES (1,3,40)", true),
        (keys, "DELETE FROM district WHERE w=1 AND d=1", true),
        (keys, "UPDATE district SET w=3 WHERE w=1 AND d=1", true),
        (keys, "UPDATE district SET d=3 WHERE w=1 AND d=1", true),
        (keys, "UPDATE district SET w=1,d=3 WHERE w=2 AND d=1", true),
    ] {
        let (db, reader) = district_reader(read, 1);
        update_input(&db, write, &[]);
        let result = reader.commit();
        if conflicts {
            assert!(
                result.unwrap_err().is_retryable_transaction_conflict(),
                "{read}: {write}"
            );
        } else {
            result.unwrap();
        }
    }
}

#[test]
fn serializable_primary_prefix_guards_absence_and_aba() {
    for read in [
        "SELECT d FROM district WHERE w=$1 ORDER BY d",
        "SELECT amount FROM district WHERE w=$1",
    ] {
        let (db, reader) = district_reader(read, 3);
        update_input(&db, "INSERT INTO district VALUES (3,1,10)", &[]);
        update_input(&db, "DELETE FROM district WHERE w=3 AND d=1", &[]);
        assert!(reader
            .commit()
            .unwrap_err()
            .is_retryable_transaction_conflict());
    }
}

#[test]
fn serializable_primary_prefix_requires_a_necessary_leading_equality() {
    for read in [
        "SELECT d FROM district WHERE w=1 OR w=2",
        "SELECT w FROM district WHERE d=1",
    ] {
        let mut db = fixture();
        db.query_sql("CREATE TABLE district (w BIGINT, d BIGINT, amount BIGINT, PRIMARY KEY(w,d))")
            .unwrap();
        let db = ConcurrentDatabase::new(db);
        let mut reader = db
            .begin_transaction(options(crate::ConcurrentTransactionMode::Optimistic))
            .unwrap();
        reader.query_sql_with_params(read, &[]).unwrap();
        assert_eq!(
            reader
                .read_dependency_usage()
                .unwrap()
                .relational_table_domains,
            1
        );
        stage_output(&mut reader);
        update_input(&db, "INSERT INTO district VALUES (2,1,30)", &[]);
        assert!(reader
            .commit()
            .unwrap_err()
            .is_retryable_transaction_conflict());
    }
}

#[test]
fn serializable_primary_prefix_keeps_every_constrained_component() {
    for (district, conflicts) in [(1, true), (2, false)] {
        let mut db = fixture();
        db.query_sql(
            "CREATE TABLE lines (w BIGINT, d BIGINT, n BIGINT, amount BIGINT, PRIMARY KEY(w,d,n))",
        )
        .unwrap();
        db.query_sql("INSERT INTO lines VALUES (1,1,1,10),(1,2,1,20)")
            .unwrap();
        let db = ConcurrentDatabase::new(db);
        let mut reader = db
            .begin_transaction(options(crate::ConcurrentTransactionMode::Optimistic))
            .unwrap();
        for read in [
            "SELECT n FROM lines WHERE d=$1 AND w=1 ORDER BY n",
            "SELECT amount FROM lines WHERE w=1 AND d=$1",
        ] {
            reader
                .query_sql_with_params(read, &[Value::Int(1)])
                .unwrap();
        }
        assert_eq!(
            reader
                .read_dependency_usage()
                .unwrap()
                .relational_index_prefixes,
            2
        );
        stage_output(&mut reader);
        update_input(
            &db,
            "UPDATE lines SET amount=42 WHERE w=1 AND d=$1 AND n=1",
            &[Value::Int(district)],
        );
        let result = reader.commit();
        if conflicts {
            assert!(result.unwrap_err().is_retryable_transaction_conflict());
        } else {
            result.unwrap();
        }
    }
}

fn order_writer(
    sql: &str,
    params: &[Value],
) -> (ConcurrentDatabase, crate::ConcurrentDatabaseTransaction) {
    let mut db = fixture();
    db.query_sql("CREATE TABLE lines (w BIGINT, d BIGINT, o BIGINT, n BIGINT, amount BIGINT, PRIMARY KEY(w,d,o,n))").unwrap();
    db.query_sql("INSERT INTO lines VALUES (1,2,3,1,10),(1,2,4,1,20)")
        .unwrap();
    let db = ConcurrentDatabase::new(db);
    let mut tx = db
        .begin_transaction(options(crate::ConcurrentTransactionMode::Optimistic))
        .unwrap();
    tx.query_sql_with_params(sql, params).unwrap();
    (db, tx)
}

#[test]
fn serializable_prefix_mutations_protect_matching_rows_and_gaps() {
    let sql = "UPDATE lines SET amount=11 WHERE d=$2 AND o=$3 AND w=$1 AND amount=10";
    for (order, concurrent, conflict) in [
        (3, "INSERT INTO lines VALUES (1,2,4,2,30)", false),
        (
            3,
            "UPDATE lines SET amount=22 WHERE w=1 AND d=2 AND o=4 AND n=1",
            false,
        ),
        (3, "INSERT INTO lines VALUES (1,2,3,2,10)", true),
        (3, "UPDATE lines SET amount=22 WHERE o=3", true),
        (3, "UPDATE lines SET o=3, n=2 WHERE o=4", true),
        (5, "INSERT INTO lines VALUES (1,2,5,1,10)", true),
        (4, "UPDATE lines SET amount=10 WHERE o=4", true),
    ] {
        let (db, mut tx) = order_writer(sql, &[Value::Int(1), Value::Int(2), Value::Int(order)]);
        let usage = tx.read_dependency_usage().unwrap();
        assert_eq!(usage.relational_index_prefixes, 1);
        assert_eq!(usage.relational_table_domains, 0);
        stage_output(&mut tx);
        update_input(&db, concurrent, &[]);
        let result = tx.commit();
        if conflict {
            assert!(
                result.unwrap_err().is_retryable_transaction_conflict(),
                "{sql}: {concurrent}"
            );
        } else {
            result.unwrap();
            let rows = db
                .query_sql("SELECT amount FROM lines WHERE o=3")
                .unwrap()
                .rows;
            assert_eq!(rows[0]["amount"], Value::Int(11));
        }
        assert_eq!(
            db.query_sql("SELECT value FROM outputs")
                .unwrap()
                .rows
                .is_empty(),
            conflict
        );
    }
}

#[test]
fn serializable_composite_insert_guards_only_its_absent_key() {
    for sql in [
        "INSERT INTO lines VALUES (1,2,$1,2,30)",
        "INSERT INTO lines (amount,n,o,d,w) VALUES (30,2,$1,2,1)",
    ] {
        for (concurrent, conflict) in [
            ("INSERT INTO lines VALUES (1,2,3,3,40)", false),
            ("INSERT INTO lines VALUES (1,2,3,2,40)", true),
        ] {
            let (db, tx) = order_writer(sql, &[Value::Int(3)]);
            let usage = tx.read_dependency_usage().unwrap();
            assert_eq!(usage.exact_relational_rows, 1);
            assert_eq!(usage.relational_table_domains, 0);
            update_input(&db, concurrent, &[]);
            let result = tx.commit();
            if conflict {
                assert!(result.unwrap_err().is_retryable_transaction_conflict());
            } else {
                result.unwrap();
            }
            let rows = db
                .query_sql("SELECT amount FROM lines WHERE o=3 AND n=2")
                .unwrap()
                .rows;
            assert_eq!(
                rows[0]["amount"],
                Value::Int(if conflict { 40 } else { 30 })
            );
        }
    }
}

#[test]
fn serializable_unbounded_composite_mutations_keep_table_scope() {
    for sql in [
        "UPDATE lines SET o=9 WHERE w=1 AND o=3",
        "UPDATE lines SET amount=12 WHERE d=2",
        "DELETE FROM lines WHERE w=2 OR o=9",
        "INSERT INTO lines VALUES (1,2,5,1,10),(1,2,6,1,20)",
    ] {
        let (_, tx) = order_writer(sql, &[]);
        assert_eq!(
            tx.read_dependency_usage().unwrap().relational_table_domains,
            1,
            "{sql}"
        );
    }
}

// Use ordinary snapshot isolation so serializable read validation cannot
// mask a missing write intent or a skipped history check.
#[test]
fn optimistic_prefix_updates_validate_tombstones_and_publish_row_intents() {
    let mut initial = fixture();
    initial
        .query_sql("CREATE TABLE parts (p BIGINT, n BIGINT, amount BIGINT, PRIMARY KEY(p,n))")
        .unwrap();
    initial
        .query_sql("INSERT INTO parts VALUES (1,1,0),(1,2,0),(2,1,0)")
        .unwrap();
    let db = ConcurrentDatabase::new(initial);
    let start = || {
        db.begin_transaction(ConcurrentTransactionOptions::optimistic())
            .unwrap()
    };
    let prefix = "UPDATE parts SET amount=1 WHERE p=1";
    let mut first = start();
    let mut stale = start();
    first.query_sql(prefix).unwrap();
    stale
        .query_sql("UPDATE parts SET amount=2 WHERE p=1 AND n=2")
        .unwrap();
    update_input(&db, "UPDATE parts SET amount=3 WHERE p=2 AND n=1", &[]);
    first.commit().unwrap();
    assert!(stale
        .commit()
        .unwrap_err()
        .is_retryable_transaction_conflict());
    for n in [i64::MIN, i64::MAX] {
        let mut tx = start();
        tx.query_sql(prefix).unwrap();
        update_input(&db, "INSERT INTO parts VALUES (1,$1,0)", &[Value::Int(n)]);
        update_input(
            &db,
            "DELETE FROM parts WHERE p=1 AND n=$1",
            &[Value::Int(n)],
        );
        assert!(tx.commit().unwrap_err().is_retryable_transaction_conflict());
    }
    let mut tx = start();
    tx.query_sql(prefix).unwrap();
    update_input(&db, "DELETE FROM parts WHERE p=1 AND n=1", &[]);
    assert!(tx.commit().unwrap_err().is_retryable_transaction_conflict());
}

#[test]
fn optimistic_prefix_update_budget_never_admits_a_partial_range() {
    let mut initial = fixture();
    initial
        .query_sql("CREATE TABLE parts (p BIGINT, n BIGINT, amount BIGINT, PRIMARY KEY(p,n))")
        .unwrap();
    for batch in 0..11 {
        let rows = (0..100)
            .map(|n| format!("(1,{},0)", batch * 100 + n))
            .collect::<Vec<_>>()
            .join(",");
        initial
            .query_sql(&format!("INSERT INTO parts VALUES {rows}"))
            .unwrap();
    }
    let db = ConcurrentDatabase::new(initial);
    let mut tx = db
        .begin_transaction(ConcurrentTransactionOptions::optimistic())
        .unwrap();
    tx.query_sql("UPDATE parts SET amount=1 WHERE p=1").unwrap();
    update_input(&db, "INSERT INTO parts VALUES (2,1,0)", &[]);
    assert!(tx.commit().unwrap_err().is_retryable_transaction_conflict());
    assert_eq!(
        db.query_sql("SELECT amount FROM parts WHERE p=1 AND n=1099")
            .unwrap()
            .rows[0]["amount"],
        Value::Int(0)
    );
}

#[test]
fn serializable_composite_insert_distinguishes_unique_constraints() {
    for (index, exact) in [
        ("CREATE INDEX by_amount ON parts(amount)", true),
        ("CREATE UNIQUE INDEX by_amount ON parts(amount)", false),
    ] {
        let mut initial = fixture();
        initial
            .query_sql("CREATE TABLE parts (p BIGINT, n BIGINT, amount BIGINT, PRIMARY KEY(p,n))")
            .unwrap();
        initial.query_sql(index).unwrap();
        let db = ConcurrentDatabase::new(initial);
        let mut tx = db
            .begin_transaction(options(crate::ConcurrentTransactionMode::Optimistic))
            .unwrap();
        tx.query_sql("INSERT INTO parts VALUES (1,1,10)").unwrap();
        let usage = tx.read_dependency_usage().unwrap();
        assert_eq!(usage.exact_relational_rows, usize::from(exact));
        assert_eq!(usage.relational_table_domains, usize::from(!exact));
        update_input(&db, "INSERT INTO parts VALUES (2,1,20)", &[]);
        let result = tx.commit();
        if exact {
            result.unwrap();
        } else {
            assert!(result.unwrap_err().is_retryable_transaction_conflict());
        }
    }
}

const OLDEST: &str = "SELECT o FROM pending_orders WHERE w=$1 AND d=$2 ORDER BY o LIMIT 1";

fn pending_orders() -> ConcurrentDatabase {
    let mut db = fixture();
    db.query_sql("CREATE TABLE pending_orders (w BIGINT, d BIGINT, o BIGINT, amount BIGINT, PRIMARY KEY(w,d,o))").unwrap();
    db.query_sql("INSERT INTO pending_orders VALUES (1,1,10,100),(1,1,20,200),(1,3,30,300)")
        .unwrap();
    ConcurrentDatabase::new(db)
}

#[test]
fn serializable_first_key_protects_an_inclusive_gap() {
    for (district, write, conflict) in [
        (1, "INSERT INTO pending_orders VALUES (1,1,11,0)", false),
        (1, "INSERT INTO pending_orders VALUES (1,1,9,0)", true),
        (
            1,
            "DELETE FROM pending_orders WHERE w=1 AND d=1 AND o=20",
            false,
        ),
        (
            1,
            "DELETE FROM pending_orders WHERE w=1 AND d=1 AND o=10",
            true,
        ),
        (
            1,
            "UPDATE pending_orders SET amount=1 WHERE w=1 AND d=1 AND o=10",
            false,
        ),
        (1, "INSERT INTO pending_orders VALUES (1,2,1,0)", false),
        (2, "INSERT INTO pending_orders VALUES (1,2,99,0)", true),
        (2, "INSERT INTO pending_orders VALUES (1,3,1,0)", false),
    ] {
        let db = pending_orders();
        let mut tx = db
            .begin_transaction(options(crate::ConcurrentTransactionMode::Optimistic))
            .unwrap();
        let rows = tx
            .query_sql_with_params(OLDEST, &[Value::Int(1), Value::Int(district)])
            .unwrap()
            .rows;
        if district == 1 {
            assert_eq!(rows[0]["o"], Value::Int(10));
        } else {
            assert!(rows.is_empty());
        }
        assert_eq!(
            tx.read_dependency_usage()
                .unwrap()
                .relational_index_prefixes,
            1
        );
        stage_output(&mut tx);
        update_input(&db, write, &[]);
        let result = tx.commit();
        if conflict {
            assert!(
                result.unwrap_err().is_retryable_transaction_conflict(),
                "{write}"
            );
        } else {
            result.unwrap();
        }
        assert_eq!(
            db.query_sql("SELECT value FROM outputs")
                .unwrap()
                .rows
                .is_empty(),
            conflict
        );
    }
}

#[test]
fn serializable_first_key_uses_private_rows_and_retains_prior_reads() {
    let db = pending_orders();
    let mut tx = db
        .begin_transaction(options(crate::ConcurrentTransactionMode::Optimistic))
        .unwrap();
    let params = [Value::Int(1), Value::Int(1)];
    assert_eq!(
        tx.query_sql_with_params(OLDEST, &params).unwrap().rows[0]["o"],
        Value::Int(10)
    );
    tx.query_sql("DELETE FROM pending_orders WHERE w=1 AND d=1 AND o=10")
        .unwrap();
    assert_eq!(
        tx.query_sql_with_params(OLDEST, &params).unwrap().rows[0]["o"],
        Value::Int(20)
    );
    assert_eq!(
        tx.read_dependency_usage()
            .unwrap()
            .relational_index_prefixes,
        2
    );
    update_input(&db, "INSERT INTO pending_orders VALUES (1,1,15,0)", &[]);
    assert!(tx.commit().unwrap_err().is_retryable_transaction_conflict());
    assert_eq!(
        db.query_sql_with_params(OLDEST, &params).unwrap().rows[0]["o"],
        Value::Int(10)
    );
}

#[test]
fn serializable_first_key_rejects_gap_aba_and_keeps_broader_shapes() {
    let db = pending_orders();
    let mut tx = db
        .begin_transaction(options(crate::ConcurrentTransactionMode::Optimistic))
        .unwrap();
    tx.query_sql_with_params(OLDEST, &[Value::Int(1), Value::Int(1)])
        .unwrap();
    stage_output(&mut tx);
    update_input(
        &db,
        "INSERT INTO pending_orders VALUES (1,1,$1,0)",
        &[Value::Int(i64::MIN)],
    );
    update_input(
        &db,
        "DELETE FROM pending_orders WHERE w=1 AND d=1 AND o=$1",
        &[Value::Int(i64::MIN)],
    );
    assert!(tx.commit().unwrap_err().is_retryable_transaction_conflict());

    for query in [
        "SELECT o FROM pending_orders WHERE w=1 AND d=1 ORDER BY o DESC LIMIT 1",
        "SELECT o FROM pending_orders WHERE w=1 AND d=1 ORDER BY o LIMIT 2",
        "SELECT o FROM pending_orders WHERE w=1 AND d=1 ORDER BY o LIMIT 1 OFFSET 1",
        "SELECT o FROM pending_orders WHERE w=1 AND d=1 AND amount=0 ORDER BY o LIMIT 1",
        "SELECT o FROM pending_orders WHERE w=1 AND d=1 AND o>10 ORDER BY o LIMIT 1",
        "SELECT o FROM pending_orders WHERE w=1 ORDER BY o LIMIT 1",
        "SELECT o FROM pending_orders WHERE w=1 AND d=1 ORDER BY amount LIMIT 1",
        "SELECT amount FROM pending_orders WHERE w=1 AND d=1 ORDER BY o LIMIT 1",
    ] {
        let db = pending_orders();
        let mut tx = db
            .begin_transaction(options(crate::ConcurrentTransactionMode::Optimistic))
            .unwrap();
        tx.query_sql(query).unwrap();
        stage_output(&mut tx);
        update_input(&db, "INSERT INTO pending_orders VALUES (1,1,15,0)", &[]);
        assert!(
            tx.commit().unwrap_err().is_retryable_transaction_conflict(),
            "{query}"
        );
    }
}

#[test]
fn serializable_point_projection_keeps_only_independent_fields_disjoint() {
    for (sql, writes, conflict) in [
        (
            "SELECT payload FROM inputs WHERE id = 1",
            vec!["UPDATE inputs SET team = 9 WHERE id = 1"],
            false,
        ),
        (
            "SELECT payload FROM inputs WHERE id = 1",
            vec![
                "UPDATE inputs SET payload = 11 WHERE id = 1",
                "UPDATE inputs SET payload = 10 WHERE id = 1",
            ],
            true,
        ),
        (
            "SELECT payload FROM inputs WHERE id = 1",
            vec!["UPDATE inputs SET payload = NULL WHERE id = 1"],
            true,
        ),
        (
            "SELECT payload FROM inputs WHERE id = 1",
            vec!["UPDATE inputs SET team = 9, payload = 11 WHERE id = 1"],
            true,
        ),
        (
            "SELECT payload FROM inputs WHERE id = 1 AND team = 7",
            vec!["UPDATE inputs SET team = 9 WHERE id = 1"],
            true,
        ),
        (
            "SELECT payload FROM inputs WHERE id = 1 ORDER BY team",
            vec!["UPDATE inputs SET team = 9 WHERE id = 1"],
            true,
        ),
        (
            "SELECT team, payload FROM inputs WHERE id = 1",
            vec!["UPDATE inputs SET team = 9 WHERE id = 1"],
            true,
        ),
    ] {
        let db = ConcurrentDatabase::new(fixture());
        let mut tx = db
            .begin_transaction(options(crate::ConcurrentTransactionMode::Optimistic))
            .unwrap();
        tx.query_sql(sql).unwrap();
        stage_output(&mut tx);
        for write in writes {
            update_input(&db, write, &[]);
        }
        let result = tx.commit();
        if conflict {
            assert!(
                result.unwrap_err().is_retryable_transaction_conflict(),
                "{sql}"
            );
        } else {
            result.unwrap();
        }
    }
}

#[test]
fn serializable_point_projection_preserves_other_reads_and_row_writes() {
    for second in [
        "SELECT team FROM inputs WHERE id = 1",
        "UPDATE inputs SET payload = 12 WHERE id = 1",
    ] {
        let db = ConcurrentDatabase::new(fixture());
        let mut tx = db
            .begin_transaction(options(crate::ConcurrentTransactionMode::Optimistic))
            .unwrap();
        tx.query_sql_with_params("SELECT payload FROM inputs WHERE id = $1", &[Value::Int(1)])
            .unwrap();
        tx.query_sql(second).unwrap();
        stage_output(&mut tx);
        update_input(&db, "UPDATE inputs SET team = 9 WHERE id = 1", &[]);
        assert!(
            tx.commit().unwrap_err().is_retryable_transaction_conflict(),
            "{second}"
        );
    }
}

#[test]
fn serializable_single_key_insert_tracks_absence_for_stable_scalar_types() {
    for (ty, first, other) in [
        ("BIGINT", Value::Int(i64::MIN), Value::Int(i64::MAX)),
        ("BOOLEAN", Value::Bool(false), Value::Bool(true)),
        (
            "TEXT",
            Value::String("north".into()),
            Value::String("north-east".into()),
        ),
        ("BYTEA", Value::Binary(vec![0]), Value::Binary(vec![0, 1])),
        (
            "UUID",
            Value::Uuid(hawdb_core::Uuid::from_u128(1)),
            Value::Uuid(hawdb_core::Uuid::from_u128(2)),
        ),
    ] {
        for same in [false, true] {
            let mut initial = Database::new();
            initial
                .query_sql(&format!(
                    "CREATE TABLE ledger (id {ty} PRIMARY KEY, amount BIGINT)"
                ))
                .unwrap();
            let db = ConcurrentDatabase::new(initial);
            let mut tx = db
                .begin_transaction(options(crate::ConcurrentTransactionMode::Optimistic))
                .unwrap();
            tx.query_sql_with_params(
                "INSERT INTO ledger (amount,id) VALUES (10,$1)",
                std::slice::from_ref(&first),
            )
            .unwrap();
            let usage = tx.read_dependency_usage().unwrap();
            assert_eq!(
                (usage.exact_relational_rows, usage.relational_table_domains),
                (1, 0),
                "{ty}"
            );
            let key = if same { &first } else { &other };
            update_input(
                &db,
                "INSERT INTO ledger VALUES ($1,20)",
                std::slice::from_ref(key),
            );
            let result = tx.commit();
            if same {
                assert!(
                    result.unwrap_err().is_retryable_transaction_conflict(),
                    "{ty}"
                );
            } else {
                result.unwrap();
            }
            let rows = db
                .query_sql("SELECT amount FROM ledger ORDER BY amount")
                .unwrap()
                .rows;
            assert_eq!(rows.len(), if same { 1 } else { 2 });
            assert_eq!(rows[0]["amount"], Value::Int(if same { 20 } else { 10 }));
        }
    }
}

#[test]
fn serializable_mixed_key_inserts_keep_all_points_and_detect_aba() {
    let mut initial = Database::new();
    initial
        .query_sql("CREATE TABLE entries (tenant TEXT, seq BIGINT, PRIMARY KEY(tenant,seq))")
        .unwrap();
    let db = ConcurrentDatabase::new(initial);
    let mut tx = db
        .begin_transaction(options(crate::ConcurrentTransactionMode::Optimistic))
        .unwrap();
    tx.query_sql("INSERT INTO entries VALUES ('a',1)").unwrap();
    tx.query_sql("INSERT INTO entries VALUES ('b',1)").unwrap();
    assert_eq!(tx.read_dependency_usage().unwrap().exact_relational_rows, 2);
    update_input(&db, "INSERT INTO entries VALUES ('a',1)", &[]);
    update_input(&db, "DELETE FROM entries WHERE tenant='a' AND seq=1", &[]);
    assert!(tx.commit().unwrap_err().is_retryable_transaction_conflict());
    assert!(db
        .query_sql("SELECT seq FROM entries")
        .unwrap()
        .rows
        .is_empty());
}

#[test]
fn oversized_insert_key_keeps_table_dependency() {
    let mut initial = Database::new();
    initial
        .query_sql("CREATE TABLE ledger (id TEXT PRIMARY KEY)")
        .unwrap();
    let db = ConcurrentDatabase::new(initial);
    let mut tx = db
        .begin_transaction(options(crate::ConcurrentTransactionMode::Optimistic))
        .unwrap();
    tx.query_sql_with_params(
        "INSERT INTO ledger VALUES ($1)",
        &[Value::String("x".repeat(4096))],
    )
    .unwrap();
    assert_eq!(
        tx.read_dependency_usage().unwrap().relational_table_domains,
        1
    );
    update_input(&db, "INSERT INTO ledger VALUES ('other')", &[]);
    assert!(tx.commit().unwrap_err().is_retryable_transaction_conflict());
}

#[test]
fn serializable_single_column_pk_insert_guards_only_its_absent_key() {
    let mut db = Database::new();
    db.query_sql("CREATE TABLE history (h_id BIGINT PRIMARY KEY, amount BIGINT)")
        .unwrap();
    let db = ConcurrentDatabase::new(db);
    let opts = options(crate::ConcurrentTransactionMode::Optimistic);

    // Disjoint single-column PK inserts must not conflict on the table domain.
    let mut tx_a = db.begin_transaction(opts).unwrap();
    let mut tx_b = db.begin_transaction(opts).unwrap();
    tx_a.query_sql_with_params(
        "INSERT INTO history VALUES ($1, $2)",
        &[Value::Int(1), Value::Int(100)],
    )
    .unwrap();
    tx_b.query_sql_with_params(
        "INSERT INTO history VALUES ($1, $2)",
        &[Value::Int(2), Value::Int(200)],
    )
    .unwrap();
    tx_a.commit().unwrap();
    tx_b.commit().unwrap();

    // Concurrent inserts targeting the same single-column PK must conflict.
    let mut tx_c = db.begin_transaction(opts).unwrap();
    let mut tx_d = db.begin_transaction(opts).unwrap();
    tx_c.query_sql_with_params(
        "INSERT INTO history VALUES ($1, $2)",
        &[Value::Int(3), Value::Int(300)],
    )
    .unwrap();
    tx_d.query_sql_with_params(
        "INSERT INTO history VALUES ($1, $2)",
        &[Value::Int(3), Value::Int(400)],
    )
    .unwrap();
    tx_c.commit().unwrap();
    assert!(tx_d
        .commit()
        .unwrap_err()
        .is_retryable_transaction_conflict());
}

#[test]
fn serializable_read_only_commit_fast_path_validates_same_and_advanced_epochs() {
    let db = ConcurrentDatabase::new(fixture());
    let opts = options(crate::ConcurrentTransactionMode::Optimistic);

    // Same-epoch read-only Serializable commit succeeds without WAL write.
    let mut same_epoch = db.begin_transaction(opts).unwrap();
    let rows = same_epoch
        .query_sql_with_params("SELECT payload FROM inputs WHERE id = $1", &[Value::Int(1)])
        .unwrap();
    assert_eq!(rows.rows[0]["payload"], Value::Int(10));
    same_epoch.commit().unwrap();

    // Advanced-epoch read-only Serializable commit succeeds after a disjoint write.
    let mut disjoint = db.begin_transaction(opts).unwrap();
    disjoint
        .query_sql_with_params("SELECT payload FROM inputs WHERE id = $1", &[Value::Int(1)])
        .unwrap();
    update_input(&db, "UPDATE inputs SET payload = 99 WHERE id = 2", &[]);
    disjoint.commit().unwrap();

    // Advanced-epoch read-only Serializable commit still conflicts on a read key write.
    let mut conflicting = db.begin_transaction(opts).unwrap();
    conflicting
        .query_sql_with_params("SELECT payload FROM inputs WHERE id = $1", &[Value::Int(1)])
        .unwrap();
    update_input(&db, "UPDATE inputs SET payload = 77 WHERE id = 1", &[]);
    assert!(conflicting
        .commit()
        .unwrap_err()
        .is_retryable_transaction_conflict());

    // Idempotent graph DDL that retains commit rows without WAL ops must not
    // take the read-only commit shortcut and drop its output rows.
    let ddl_db = ConcurrentDatabase::new(Database::new());
    ddl_db.query("CREATE (:Entity {id: 'a'})").unwrap();
    let created = ddl_db
        .query("CREATE PROPERTY ON NODE TABLE Entity(p) TYPE ANY")
        .unwrap();
    assert_eq!(created.rows.len(), 1);
    assert_eq!(created.rows[0]["created"], Value::Bool(true));
    let idempotent = ddl_db
        .query("CREATE PROPERTY ON NODE TABLE Entity(p) TYPE ANY")
        .unwrap();
    assert_eq!(idempotent.rows.len(), 1);
    assert_eq!(
        idempotent.rows[0]["property_id"],
        created.rows[0]["property_id"]
    );
    assert_eq!(idempotent.rows[0]["created"], Value::Bool(false));
}

#[test]
fn concurrent_sql_transaction_caches_query_identity_and_syntax_admission() {
    let db = ConcurrentDatabase::new(fixture());
    let opts = options(crate::ConcurrentTransactionMode::Optimistic);

    let sql = "SELECT payload FROM inputs WHERE id = $1";
    for id in [1i64, 2] {
        let mut tx = db.begin_transaction(opts).unwrap();
        tx.query_sql_with_params(sql, &[Value::Int(id)]).unwrap();
        tx.commit().unwrap();
    }

    // Cached syntax admission must still enforce per-call parameter limits.
    let mut tx = db.begin_transaction(opts).unwrap();
    let oversized = Value::String("x".repeat(70_000));
    let err = tx.query_sql_with_params(sql, &[oversized]).unwrap_err();
    assert!(matches!(
        err,
        HawDBError::TransactionReadDependencyRefused { .. }
    ));
    tx.rollback();

    let summary = db
        .query_sql("SELECT query_language, execution_count FROM system.statement_summary")
        .unwrap();
    let sql_executions: i64 = summary
        .rows
        .iter()
        .filter(|row| row["query_language"] == Value::String("sql".into()))
        .filter_map(|row| match row["execution_count"] {
            Value::Int(count) => Some(count),
            _ => None,
        })
        .sum();
    assert!(sql_executions >= 2);
}
