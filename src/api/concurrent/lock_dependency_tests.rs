// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

use super::*;

fn options() -> ConcurrentTransactionOptions {
    ConcurrentTransactionOptions::pessimistic(Duration::from_secs(5))
}

fn fixture() -> ConcurrentDatabase {
    let database = ConcurrentDatabase::new(Database::new());
    database
        .query_sql("CREATE TABLE warehouses (id BIGINT PRIMARY KEY, value BIGINT)")
        .unwrap();
    database
        .query_sql("INSERT INTO warehouses (id, value) VALUES (1, 10), (2, 20), (3, 30)")
        .unwrap();
    database
}

fn read(transaction: &mut ConcurrentDatabaseTransaction, id: i64) -> i64 {
    let output = transaction
        .query_sql_with_params(
            "SELECT value FROM warehouses WHERE id = $1",
            &[Value::Int(id)],
        )
        .unwrap();
    let Value::Int(value) = output.rows[0]["value"] else {
        panic!("expected integer")
    };
    value
}

fn retry(error: HawDBError) {
    assert!(
        matches!(error, HawDBError::TransactionRetryRequired(ref error)
        if matches!(error.reason, TransactionRetryReason::SnapshotChanged { .. })),
        "{error}"
    );
}

#[test]
fn disjoint_commits_allow_new_locks_without_refreshing_any_snapshot_rows() {
    let database = fixture();
    let mut first = database.begin_transaction(options()).unwrap();
    let original_epoch = first.base_commit_epoch;
    assert_eq!(read(&mut first, 2), 20);
    first
        .query_sql("UPDATE warehouses SET value = 11 WHERE id = 1")
        .unwrap();
    let mut second = database.begin_transaction(options()).unwrap();
    second
        .query_sql("UPDATE warehouses SET value = 21 WHERE id = 2")
        .unwrap();
    second.commit().unwrap();
    // This key was not covered by first's earlier lock. The other warehouse's
    // commit must not invalidate it, or refresh the previously observed row.
    first
        .query_sql("UPDATE warehouses SET value = 31 WHERE id = 3")
        .unwrap();
    assert_eq!(first.base_commit_epoch, original_epoch);
    assert_eq!(read(&mut first, 1), 11);
    assert_eq!(read(&mut first, 2), 20);
    assert_eq!(read(&mut first, 3), 31);
    first.commit().unwrap();
    let mut final_read = database.begin_transaction(options()).unwrap();
    assert_eq!(
        (
            read(&mut final_read, 1),
            read(&mut final_read, 2),
            read(&mut final_read, 3)
        ),
        (11, 21, 31)
    );
}

#[test]
fn changed_and_aba_keys_still_require_retry_and_release_prior_locks() {
    for sql in [
        vec!["UPDATE warehouses SET value = 22 WHERE id = 2"],
        vec!["DELETE FROM warehouses WHERE id = 2"],
        vec![
            "DELETE FROM warehouses WHERE id = 2",
            "INSERT INTO warehouses (id, value) VALUES (2, 20)",
        ],
    ] {
        let database = fixture();
        let mut stale = database.begin_transaction(options()).unwrap();
        stale
            .query_sql("UPDATE warehouses SET value = 11 WHERE id = 1")
            .unwrap();
        for statement in sql {
            let mut writer = database.begin_transaction(options()).unwrap();
            writer.query_sql(statement).unwrap();
            writer.commit().unwrap();
        }
        retry(
            stale
                .query_sql("UPDATE warehouses SET value = 23 WHERE id = 2")
                .unwrap_err(),
        );
        assert!(stale.lock_dependencies.is_none());
        retry(stale.commit().unwrap_err());
        let mut successor = database.begin_transaction(options()).unwrap();
        assert_eq!(read(&mut successor, 1), 10);
        successor
            .query_sql("UPDATE warehouses SET value = 12 WHERE id = 1")
            .unwrap();
        successor.commit().unwrap();
    }
}

#[test]
fn empty_ranges_detect_insertions_but_ignore_disjoint_changes() {
    for id in [4, 14] {
        let database = fixture();
        let mut stale = database.begin_transaction(options()).unwrap();
        assert_eq!(read(&mut stale, 1), 10);
        let mut writer = database.begin_transaction(options()).unwrap();
        writer
            .query_sql_with_params(
                "INSERT INTO warehouses (id, value) VALUES ($1, 40)",
                &[Value::Int(id)],
            )
            .unwrap();
        writer.commit().unwrap();
        let result =
            stale.query_sql("SELECT id FROM warehouses WHERE id >= 4 AND id < 10 FOR UPDATE");
        if id == 4 {
            retry(result.unwrap_err());
        } else {
            assert!(result.unwrap().rows.is_empty());
            stale.commit().unwrap();
        }
    }
}

#[test]
fn lock_wait_validation_observes_commit_or_rollback_after_the_waiter_queues() {
    for commit in [false, true] {
        let database = fixture();
        let mut stale = database.begin_transaction(options()).unwrap();
        assert_eq!(read(&mut stale, 1), 10);
        let mut writer = database.begin_transaction(options()).unwrap();
        writer
            .query_sql("UPDATE warehouses SET value = 21 WHERE id = 2")
            .unwrap();
        let waiter_id = stale.transaction_id;
        let handle = std::thread::spawn(move || {
            let result = stale.query_sql("UPDATE warehouses SET value = 22 WHERE id = 2");
            if result.is_ok() {
                stale.commit()?;
            }
            result
        });
        let deadline = Instant::now() + Duration::from_secs(3);
        while !database.inner.locks.is_waiting(waiter_id) {
            assert!(Instant::now() < deadline, "waiter did not enter lock queue");
            std::thread::sleep(Duration::from_millis(1));
        }
        if commit {
            writer.commit().unwrap();
        } else {
            writer.rollback();
        }
        let result = handle.join().unwrap();
        if commit {
            retry(result.unwrap_err());
        } else {
            result.unwrap();
        }
    }
}

#[test]
fn schema_changes_keep_the_conservative_retry_fence() {
    let database = fixture();
    let mut stale = database.begin_transaction(options()).unwrap();
    assert_eq!(read(&mut stale, 1), 10);
    database
        .query_sql("ALTER TABLE warehouses ADD COLUMN extra BIGINT")
        .unwrap();
    retry(
        stale
            .query_sql("UPDATE warehouses SET value = 11 WHERE id = 1")
            .unwrap_err(),
    );
}

#[test]
fn empty_unproven_predicate_write_keeps_the_database_barrier() {
    let database = ConcurrentDatabase::new(Database::new());
    database
        .query_sql("CREATE TABLE warehouses (id BIGINT PRIMARY KEY, value BIGINT)")
        .unwrap();
    let mut stale = database.begin_transaction(options()).unwrap();
    assert!(stale
        .query_sql("SELECT id FROM warehouses")
        .unwrap()
        .rows
        .is_empty());
    let mut writer = database.begin_transaction(options()).unwrap();
    writer
        .query_sql("UPDATE warehouses SET value = 0 WHERE value >= 16")
        .unwrap();
    writer.commit().unwrap();
    retry(
        stale
            .query_sql("UPDATE warehouses SET value = 0 WHERE id = 2")
            .unwrap_err(),
    );
}

#[test]
fn initial_statement_can_refresh_before_any_snapshot_observation() {
    let database = fixture();
    let mut first = database.begin_transaction(options()).unwrap();
    let old_epoch = first.base_commit_epoch;
    database
        .query_sql("UPDATE warehouses SET value = 21 WHERE id = 2")
        .unwrap();
    first
        .query_sql("SELECT value FROM warehouses WHERE id = 2 FOR SHARE")
        .unwrap();
    assert!(first.base_commit_epoch > old_epoch);
    assert_eq!(
        first.lock_dependencies.as_ref().unwrap().source_epoch(),
        first.base_commit_epoch
    );
    assert_eq!(read(&mut first, 2), 21);
}

#[test]
fn dependency_history_survives_checkpoint_and_incremental_writes_recover() {
    for mode in [
        crate::StorageResidencyMode::Materialized,
        crate::StorageResidencyMode::OutOfCore,
    ] {
        let path = std::env::temp_dir().join(format!(
            "hawdb-lock-dependencies-{}-{mode:?}",
            std::process::id()
        ));
        let config = DatabaseConfig {
            storage_residency_mode: mode,
            ..DatabaseConfig::default()
        };
        let mut setup = Database::open_with_config(&path, config.clone()).unwrap();
        setup
            .query_sql("CREATE TABLE warehouses (id BIGINT PRIMARY KEY, value BIGINT)")
            .unwrap();
        setup
            .query_sql("INSERT INTO warehouses (id, value) VALUES (1, 10), (2, 20)")
            .unwrap();
        setup.checkpoint().unwrap();
        drop(setup);
        let database = Database::open_with_config(&path, config.clone())
            .unwrap()
            .into_concurrent();
        let original_epoch = database.commit_epoch().unwrap();
        let old_read = database.begin_read_transaction().unwrap();
        let mut first = database.begin_transaction(options()).unwrap();
        assert_eq!(read(&mut first, 2), 20);
        let mut second = database.begin_transaction(options()).unwrap();
        second
            .query_sql("UPDATE warehouses SET value = 21 WHERE id = 2")
            .unwrap();
        second.commit().unwrap();
        database.checkpoint().unwrap();
        first
            .query_sql("UPDATE warehouses SET value = 11 WHERE id = 1")
            .unwrap();
        assert_eq!(read(&mut first, 2), 20);
        first.commit().unwrap();
        assert_eq!(database.commit_epoch().unwrap(), original_epoch + 2);
        assert_eq!(
            old_read
                .query_sql("SELECT value FROM warehouses WHERE id = 1")
                .unwrap()
                .rows[0]["value"],
            Value::Int(10)
        );
        drop(old_read);
        drop(database);
        for checkpoint in [true, false] {
            let mut reopened = Database::open_with_config(&path, config.clone()).unwrap();
            let rows = reopened
                .query_sql("SELECT value FROM warehouses ORDER BY id")
                .unwrap()
                .rows;
            assert_eq!(
                rows.iter()
                    .map(|row| row["value"].clone())
                    .collect::<Vec<_>>(),
                vec![Value::Int(11), Value::Int(21)]
            );
            if checkpoint {
                reopened.checkpoint().unwrap();
            }
        }
        std::fs::remove_dir_all(path).unwrap();
    }
}

fn serializable() -> ConcurrentTransactionOptions {
    options().with_isolation(crate::TransactionIsolation::Serializable)
}

#[test]
fn initial_current_read_increments_from_the_lock_holders_committed_version() {
    for commit in [false, true] {
        let db = fixture();
        let mut owner = db.begin_transaction(serializable()).unwrap();
        owner
            .query_sql("UPDATE warehouses SET value=40 WHERE id=1")
            .unwrap();
        let mut waiter = db
            .begin_transaction_with_current_read(serializable())
            .unwrap();
        let id = waiter.transaction_id();
        let epoch = waiter.base_commit_epoch();
        let handle = std::thread::spawn(move || {
            waiter
                .prepare_sql("UPDATE warehouses SET value=value+$1 WHERE id=$2")
                .unwrap()
                .execute(&[Value::Int(2), Value::Int(1)])
                .unwrap();
            assert_eq!(waiter.base_commit_epoch() > epoch, commit);
            let usage = waiter.read_dependency_usage().unwrap();
            assert_eq!(usage.source_epoch, waiter.base_commit_epoch());
            assert_eq!(usage.exact_relational_rows, 1);
            assert_eq!(read(&mut waiter, 1), if commit { 42 } else { 12 });
            waiter.commit().unwrap();
        });
        let deadline = Instant::now() + Duration::from_secs(3);
        while !db.inner.locks.is_waiting(id) {
            assert!(Instant::now() < deadline, "writer never queued");
            std::thread::sleep(Duration::from_millis(1));
        }
        if commit {
            owner.commit().unwrap();
        } else {
            owner.rollback();
        }
        handle.join().unwrap();
        let mut check = db.begin_transaction(options()).unwrap();
        assert_eq!(read(&mut check, 1), if commit { 42 } else { 12 });
    }
}

#[test]
fn initial_current_read_requires_opt_in_and_preserves_observed_results() {
    let db = fixture();
    assert!(db
        .begin_transaction_with_current_read(ConcurrentTransactionOptions::optimistic())
        .is_err());
    for (opt_in, prior_read) in [(false, false), (true, true), (true, false)] {
        let mut tx = if opt_in {
            db.begin_transaction_with_current_read(serializable())
        } else {
            db.begin_transaction(serializable())
        }
        .unwrap();
        let old_epoch = tx.base_commit_epoch();
        let old = if prior_read {
            Some(read(&mut tx, 1))
        } else {
            None
        };
        db.query_sql("UPDATE warehouses SET value=value+1 WHERE id=1")
            .unwrap();
        let locked = tx
            .query_sql("SELECT value FROM warehouses WHERE id=1 FOR UPDATE")
            .unwrap();
        let mut current = db.begin_transaction(options()).unwrap();
        let latest = read(&mut current, 1);
        current.rollback();
        if opt_in && !prior_read {
            assert!(tx.base_commit_epoch() > old_epoch);
            assert_eq!(locked.rows[0]["value"], Value::Int(latest));
            tx.commit().unwrap();
        } else {
            assert_eq!(tx.base_commit_epoch(), old_epoch);
            assert_eq!(
                locked.rows[0]["value"],
                Value::Int(old.unwrap_or(latest - 1))
            );
            tx.query_sql("UPDATE warehouses SET value=99 WHERE id=2")
                .unwrap();
            assert!(tx.commit().unwrap_err().is_retryable_transaction_conflict());
        }
    }
}

#[test]
fn current_read_retains_capture_limits_and_graph_publish_guard() {
    let db = fixture();
    let mut limited = serializable();
    limited.read_dependency_limits.entries = std::num::NonZeroUsize::new(1).unwrap();
    let mut tx = db.begin_transaction_with_current_read(limited).unwrap();
    db.query_sql("UPDATE warehouses SET value=11 WHERE id=1")
        .unwrap();
    assert!(matches!(
        tx.query_sql("UPDATE warehouses SET value=12 WHERE id=1"),
        Err(HawDBError::TransactionReadDependencyRefused { .. })
    ));
    assert!(tx.read_dependency_usage().unwrap().refused);
    assert!(tx.commit().is_err());
    let mut guarded = db
        .begin_transaction_with_current_read(serializable())
        .unwrap();
    let expected = guarded.graph_change_commit_epoch().unwrap();
    db.query("CREATE (:Marker {id: 1})").unwrap();
    guarded
        .query_sql("UPDATE warehouses SET value=13 WHERE id=1")
        .unwrap();
    assert_eq!(guarded.graph_change_commit_epoch().unwrap(), expected);
    assert!(guarded.commit().unwrap_err().is_graph_change_conflict());
    let mut check = db.begin_transaction(options()).unwrap();
    assert_eq!(read(&mut check, 1), 11);
}

#[test]
fn pinned_serializable_sql_acquires_additional_locks_without_the_sequencer() {
    let db = fixture();
    db.enable_concurrency_metrics();
    let mut tx = db
        .begin_transaction_with_current_read(serializable())
        .unwrap();
    tx.query_sql("UPDATE warehouses SET value=11 WHERE id=1")
        .unwrap();
    let before = db.concurrency_metrics().sequencer_wait.count;
    tx.query_sql("UPDATE warehouses SET value=22 WHERE id=2")
        .unwrap();
    tx.query_sql("SELECT value FROM warehouses WHERE id=3 FOR SHARE")
        .unwrap();
    assert_eq!(db.concurrency_metrics().sequencer_wait.count, before);
    assert_eq!(read(&mut tx, 1), 11);
    tx.commit().unwrap();
}

#[test]
fn validated_current_read_waits_then_preserves_all_prior_reads_until_commit() {
    let db = fixture();
    let mut tx = db
        .begin_transaction_with_validated_current_read(serializable())
        .unwrap();
    assert_eq!(read(&mut tx, 1), 10);
    let base = tx.base_commit_epoch();
    let mut owner = db.begin_transaction(options()).unwrap();
    owner
        .query_sql("UPDATE warehouses SET value=40 WHERE id=2")
        .unwrap();
    let id = tx.transaction_id();
    let waiter = std::thread::spawn(move || {
        tx.prepare_sql("UPDATE warehouses SET value=value+$1 WHERE id=$2")
            .unwrap()
            .execute(&[Value::Int(2), Value::Int(2)])
            .unwrap();
        tx
    });
    let deadline = Instant::now() + Duration::from_secs(3);
    while !db.inner.locks.is_waiting(id) {
        assert!(Instant::now() < deadline, "writer never queued");
        std::thread::sleep(Duration::from_millis(1));
    }
    owner.commit().unwrap();
    let mut tx = waiter.join().unwrap();
    let usage = tx.read_dependency_usage().unwrap();
    assert!(usage.source_epoch > base);
    assert_eq!(usage.source_epoch, tx.base_commit_epoch());
    assert_eq!(usage.exact_relational_rows, 2);
    assert_eq!(read(&mut tx, 2), 42);
    let mut other = db.begin_transaction(options()).unwrap();
    other
        .query_sql("UPDATE warehouses SET value=11 WHERE id=1")
        .unwrap();
    other.commit().unwrap();
    assert!(tx.commit().unwrap_err().is_retryable_transaction_conflict());
    let mut check = db.begin_transaction(options()).unwrap();
    assert_eq!(read(&mut check, 2), 40);
}

#[test]
fn validated_current_read_rejects_aba_and_releases_the_new_lock() {
    let db = fixture();
    let mut tx = db
        .begin_transaction_with_validated_current_read(serializable())
        .unwrap();
    assert_eq!(read(&mut tx, 1), 10);
    assert_eq!(read(&mut tx, 3), 30);
    for value in [11, 10] {
        db.query_sql_with_params(
            "UPDATE warehouses SET value=$1 WHERE id=1",
            &[Value::Int(value)],
        )
        .unwrap();
    }
    let err = tx
        .query_sql("UPDATE warehouses SET value=99 WHERE id=2")
        .unwrap_err();
    assert!(err.is_retryable_transaction_conflict(), "{err}");
    let mut next = db
        .begin_transaction(ConcurrentTransactionOptions::pessimistic(Duration::ZERO))
        .unwrap();
    next.query_sql("UPDATE warehouses SET value=value+1 WHERE id=2")
        .unwrap();
    next.commit().unwrap();
    assert!(tx.commit().is_err());
}

#[test]
fn validated_current_read_pins_at_first_lock_and_keeps_dependency_budget() {
    let db = fixture();
    assert!(db
        .begin_transaction_with_validated_current_read(options())
        .is_err());
    assert!(db
        .begin_transaction_with_validated_current_read(
            ConcurrentTransactionOptions::optimistic()
                .with_isolation(crate::TransactionIsolation::Serializable)
        )
        .is_err());
    let mut limited = serializable();
    limited.read_dependency_limits.entries = std::num::NonZeroUsize::new(2).unwrap();
    let mut tx = db
        .begin_transaction_with_validated_current_read(limited)
        .unwrap();
    assert_eq!(read(&mut tx, 1), 10);
    db.query_sql("UPDATE warehouses SET value=41 WHERE id=2")
        .unwrap();
    assert!(matches!(
        tx.query_sql("UPDATE warehouses SET value=42 WHERE id=2"),
        Err(HawDBError::TransactionReadDependencyRefused { .. })
    ));
    assert!(tx.read_dependency_usage().unwrap().refused);
    assert!(tx.commit().is_err());

    let mut tx = db
        .begin_transaction_with_validated_current_read(serializable())
        .unwrap();
    assert_eq!(read(&mut tx, 1), 10);
    db.query_sql("UPDATE warehouses SET value=44 WHERE id=2")
        .unwrap();
    let result = tx
        .query_sql("SELECT value FROM warehouses WHERE id=2 FOR UPDATE")
        .unwrap();
    assert_eq!(result.rows[0]["value"], Value::Int(44));
    let pinned = tx.base_commit_epoch();
    tx.query_sql("UPDATE warehouses SET value=45 WHERE id=2")
        .unwrap();
    let mut other = db.begin_transaction(options()).unwrap();
    other
        .query_sql("UPDATE warehouses SET value=33 WHERE id=3")
        .unwrap();
    other.commit().unwrap();
    tx.query_sql("UPDATE warehouses SET value=value+1 WHERE id=3")
        .unwrap();
    assert_eq!(tx.base_commit_epoch(), pinned);
    assert_eq!(read(&mut tx, 2), 45);
    assert!(tx.commit().unwrap_err().is_retryable_transaction_conflict());
}

#[test]
fn validated_current_read_preserves_absence_and_commits_independent_updates() {
    for fill_gap in [false, true] {
        let db = fixture();
        let mut tx = db
            .begin_transaction_with_validated_current_read(serializable())
            .unwrap();
        assert!(tx
            .query_sql("SELECT value FROM warehouses WHERE id=4")
            .unwrap()
            .rows
            .is_empty());
        assert_eq!(read(&mut tx, 1), 10);
        if fill_gap {
            db.query_sql("INSERT INTO warehouses VALUES (4,40)")
                .unwrap();
        }
        db.query_sql("UPDATE warehouses SET value=41 WHERE id=2")
            .unwrap();
        let update = tx.query_sql("UPDATE warehouses SET value=value+1 WHERE id=2");
        if fill_gap {
            assert!(update.unwrap_err().is_retryable_transaction_conflict());
        } else {
            update.unwrap();
            assert_eq!(read(&mut tx, 1), 10);
            tx.commit().unwrap();
        }
        let mut check = db.begin_transaction(options()).unwrap();
        assert_eq!(read(&mut check, 2), if fill_gap { 41 } else { 42 });
    }
}
