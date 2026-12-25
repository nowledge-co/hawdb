// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

use super::*;
use crate::embedded_store::{EmbeddedGraph, EmbeddedStore, EmbeddedStoreHandle, GraphMode};
use crate::{Database, DatabaseConfig, Value};
use hawdb_core::{
    RuntimeCancellationReason, RuntimeCancellationToken, RuntimeTaskContext,
    StorageWritesFencedReason, WalRecoveryOperation, WAL_FILE_FORMAT,
};
use hawdb_qos::{
    IoConcurrencyBudget, RuntimeGovernor, RuntimeGovernorConfig, RuntimeMemorySnapshot,
    RuntimeResourceBudget, RuntimeResourceSnapshot, RuntimeWorkKind, RuntimeWorkPriority,
    RuntimeWorkRequest,
};
use std::num::NonZeroUsize;
use std::path::PathBuf;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};

static NEXT_DIR: AtomicUsize = AtomicUsize::new(0);

fn unique_test_dir(name: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!(
        "hawdb_owned_tx_{name}_{}_{}",
        std::process::id(),
        NEXT_DIR.fetch_add(1, Ordering::Relaxed)
    ));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

fn one_cpu_governor() -> RuntimeGovernor {
    RuntimeGovernor::new(
        RuntimeGovernorConfig {
            memory_budget_bytes: Some(2 << 30),
            result_budget_bytes: 128 << 20,
            background_task_limit: NonZeroUsize::new(1),
            ..RuntimeGovernorConfig::shared_host()
        },
        RuntimeResourceSnapshot::from_parts(
            RuntimeResourceBudget::from_limits(NonZeroUsize::new(1).unwrap(), None, None),
            RuntimeMemorySnapshot::from_limits(Some(8 << 30), Some(6 << 30), None, None, None),
        ),
        IoConcurrencyBudget::new(2, 1),
    )
}

fn in_memory_handle(governor: Option<&RuntimeGovernor>) -> EmbeddedStoreHandle {
    let database = Database::new();
    let graph = match governor {
        Some(governor) => EmbeddedGraph::from_database_with_runtime_governor(
            database,
            GraphMode::WritableCutover,
            governor.clone(),
        ),
        None => EmbeddedGraph::from_database(database, GraphMode::WritableCutover),
    };
    EmbeddedStoreHandle::new(EmbeddedStore::new(graph, None)).unwrap()
}

fn persistent_handle(dir: &std::path::Path) -> EmbeddedStoreHandle {
    let database = Database::open_with_config(dir, DatabaseConfig::default()).unwrap();
    let graph = EmbeddedGraph::from_database(database, GraphMode::WritableCutover);
    EmbeddedStoreHandle::new(EmbeddedStore::new(graph, None)).unwrap()
}

fn count_notes(handle: &EmbeddedStoreHandle) -> i64 {
    match handle
        .with_read_transaction(4096, |tx| {
            Ok(tx.query("MATCH (n:Note) RETURN count(n) AS c")?.rows[0]["c"].clone())
        })
        .unwrap()
    {
        Value::Int(count) => count,
        other => panic!("expected Int count, got {other:?}"),
    }
}

#[test]
fn owned_transaction_is_send_and_static() {
    fn assert_send_static<T: Send + 'static>() {}
    assert_send_static::<EmbeddedOwnedTransaction>();
    assert_send_static::<EmbeddedOwnedTransactionCommitError>();
}

#[test]
fn in_memory_commit_rollback_query_fail_and_drop_release_governor() {
    let governor = one_cpu_governor();
    let handle = in_memory_handle(Some(&governor));

    // Commit persists.
    let mut tx = handle.begin_owned_transaction().unwrap();
    tx.query("CREATE (:Note {id: 'n1', body: 'committed'})")
        .unwrap();
    tx.commit().unwrap();
    assert_eq!(count_notes(&handle), 1);
    assert_eq!(governor.snapshot().admitted_memory_bytes, 0);

    // Explicit rollback discards staged writes.
    let mut tx = handle.begin_owned_transaction().unwrap();
    tx.query("CREATE (:Note {id: 'n2', body: 'rolled_back'})")
        .unwrap();
    tx.rollback();
    assert_eq!(count_notes(&handle), 1);
    assert_eq!(governor.snapshot().admitted_memory_bytes, 0);

    // Failed query followed by drop rolls back cleanly.
    {
        let mut tx = handle.begin_owned_transaction().unwrap();
        tx.query("CREATE (:Note {id: 'n3', body: 'partial'})")
            .unwrap();
        assert!(tx.query("INVALID CYPHER SYNTAX").is_err());
    }
    assert_eq!(count_notes(&handle), 1);
    assert_eq!(governor.snapshot().admitted_memory_bytes, 0);

    // Unended drop rolls back staged writes without poisoning the handle.
    {
        let mut tx = handle.begin_owned_transaction().unwrap();
        tx.query("CREATE (:Note {id: 'n4', body: 'dropped'})")
            .unwrap();
    }
    assert_eq!(count_notes(&handle), 1);
    assert_eq!(governor.snapshot().admitted_memory_bytes, 0);

    // Subsequent transaction still succeeds.
    let mut tx = handle.begin_owned_transaction().unwrap();
    tx.query("CREATE (:Note {id: 'n5', body: 'after_drop'})")
        .unwrap();
    let result = tx.commit_with_result().unwrap();
    assert!(!result.output.rows.is_empty());
    assert_eq!(count_notes(&handle), 2);
}

#[test]
fn persistent_commit_rollback_and_drop_survive_reopen() {
    let dir = unique_test_dir("persistent_roundtrip");
    {
        let handle = persistent_handle(&dir);
        let mut tx = handle.begin_owned_transaction().unwrap();
        tx.query("CREATE (:Note {id: 'p1', v: 1})").unwrap();
        tx.commit().unwrap();

        let mut tx = handle.begin_owned_transaction().unwrap();
        tx.query("CREATE (:Note {id: 'p2', v: 2})").unwrap();
        tx.rollback();

        {
            let mut tx = handle.begin_owned_transaction().unwrap();
            tx.query("CREATE (:Note {id: 'p3', v: 3})").unwrap();
        }
        assert_eq!(count_notes(&handle), 1);
    }

    let reopened = persistent_handle(&dir);
    assert_eq!(count_notes(&reopened), 1);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn admission_refusal_and_cancellation_fail_before_commit_without_poisoning() {
    let governor = one_cpu_governor();
    let handle = in_memory_handle(Some(&governor));

    // Saturate the single CPU slot.
    let held = governor
        .try_admit(RuntimeWorkRequest::new(
            RuntimeWorkPriority::Foreground,
            RuntimeWorkKind::Mutation,
        ))
        .unwrap();
    let err = handle.begin_owned_transaction().unwrap_err();
    assert!(
        matches!(err, HawDBError::RuntimeAdmissionRefused(_)),
        "expected admission refusal, got: {err:?}"
    );
    drop(held);

    // Pre-cancelled context is rejected before acquiring admission.
    let token = RuntimeCancellationToken::new();
    token.cancel();
    let cancelled = RuntimeTaskContext::new(token.clone(), None);
    let err = handle
        .begin_owned_transaction_context(&cancelled)
        .unwrap_err();
    assert_eq!(
        err,
        HawDBError::RuntimeTaskStopped(RuntimeCancellationReason::Cancelled)
    );
    assert_eq!(governor.snapshot().admitted_memory_bytes, 0);

    // Cancellation after begin refuses pre-commit with outcome_unknown == false.
    let live_token = RuntimeCancellationToken::new();
    let live_ctx = RuntimeTaskContext::new(live_token.clone(), None);
    let mut tx = handle.begin_owned_transaction_context(&live_ctx).unwrap();
    tx.query("CREATE (:Note {id: 'c1'})").unwrap();
    live_token.cancel();
    let commit_err = tx.commit().unwrap_err();
    assert!(
        !commit_err.is_outcome_unknown(),
        "pre-commit cancellation must report outcome_unknown=false: {commit_err:?}"
    );
    assert_eq!(
        commit_err.into_error(),
        HawDBError::RuntimeTaskStopped(RuntimeCancellationReason::Cancelled)
    );
    assert_eq!(count_notes(&handle), 0);
    assert_eq!(governor.snapshot().admitted_memory_bytes, 0);

    // Expired deadline behaves identically.
    let deadline_ctx = RuntimeTaskContext::new(
        RuntimeCancellationToken::new(),
        Some(Instant::now() + Duration::from_millis(20)),
    );
    let mut tx = handle
        .begin_owned_transaction_context(&deadline_ctx)
        .unwrap();
    tx.query("CREATE (:Note {id: 'd1'})").unwrap();
    std::thread::sleep(Duration::from_millis(40));
    let commit_err = tx.commit().unwrap_err();
    assert!(!commit_err.is_outcome_unknown());
    assert_eq!(
        commit_err.into_error(),
        HawDBError::RuntimeTaskStopped(RuntimeCancellationReason::DeadlineExceeded)
    );
    assert_eq!(count_notes(&handle), 0);
}

#[test]
fn owner_lease_allows_commit_after_all_handle_clones_drop() {
    let dir = unique_test_dir("shutdown_race");
    let handle = persistent_handle(&dir);
    let mut tx = handle.begin_owned_transaction().unwrap();
    // Drop the last EmbeddedStoreHandle clone while the transaction is still open.
    drop(handle);

    tx.query("CREATE (:Note {id: 'after_handle_drop'})")
        .unwrap();
    tx.commit().unwrap();

    let reopened = persistent_handle(&dir);
    assert_eq!(count_notes(&reopened), 1);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn panic_while_holding_owned_transaction_poisons_read_publication() {
    let handle = in_memory_handle(None);
    let panicked_handle = handle.clone();
    let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        let mut tx = panicked_handle.begin_owned_transaction().unwrap();
        tx.query("CREATE (:Note {id: 'panic_tx'})").unwrap();
        panic!("simulated caller panic");
    }));
    assert!(result.is_err());

    assert!(handle.read_publication_failed.load(Ordering::Acquire));
    let read_err = handle
        .with_read_transaction(4096, |tx| tx.query("MATCH (n:Note) RETURN n"))
        .unwrap_err();
    assert!(
        matches!(
            read_err,
            HawDBError::StorageIntegrity(_) | HawDBError::Execution(_)
        ),
        "expected poisoned canonical read, got: {read_err:?}"
    );
    assert!(
        read_err.to_string().contains("poisoned"),
        "expected poisoned message, got: {read_err}"
    );
}

#[test]
fn ack_loss_reports_unknown_outcome_and_persists_across_reopen() {
    let dir = unique_test_dir("ack_loss");
    {
        let handle = persistent_handle(&dir);
        let mut tx = handle.begin_owned_transaction().unwrap();
        tx.query("CREATE (:Note {id: 'durable_before_ack_loss'})")
            .unwrap();
        tx.lose_commit_ack_for_test();
        let err = tx.commit().unwrap_err();
        assert!(
            err.is_outcome_unknown(),
            "lost ack must report outcome_unknown=true: {err:?}"
        );
        assert!(err.to_string().contains("unknown"));
    }

    // Reopening confirms the commit became durable despite the lost ack.
    let reopened = persistent_handle(&dir);
    assert_eq!(count_notes(&reopened), 1);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn commit_error_classification_distinguishes_pre_commit_from_unknown_outcome() {
    for pre_commit in [
        HawDBError::RuntimeTaskStopped(RuntimeCancellationReason::Cancelled),
        HawDBError::Semantic("bad query".into()),
        HawDBError::ReadOnly { operation: "write" },
        HawDBError::TransactionConflict {
            read_epoch: 1,
            committed_epoch: 2,
            key: "k".into(),
        },
    ] {
        assert!(
            !EmbeddedOwnedTransactionCommitError::error_implies_unknown_outcome(&pre_commit),
            "expected pre-commit classification for {pre_commit:?}"
        );
    }

    for unknown in [
        HawDBError::PublishOutcomeUnknown {
            destination: PathBuf::from("dest"),
            message: "sync failed".into(),
        },
        HawDBError::WalRecoveryIo {
            operation: WalRecoveryOperation::SynchronizeRepairedWal,
            kind: std::io::ErrorKind::Other,
            os_code: None,
            message: "io".into(),
        },
        HawDBError::StorageWritesFenced {
            reason: StorageWritesFencedReason::PublishOutcomeUnknown,
            message: "fenced".into(),
        },
        HawDBError::StorageIntegrity("poisoned".into()),
        HawDBError::Storage(format!("{WAL_FILE_FORMAT} io error")),
    ] {
        assert!(
            EmbeddedOwnedTransactionCommitError::error_implies_unknown_outcome(&unknown),
            "expected unknown-outcome classification for {unknown:?}"
        );
    }
}

#[test]
fn durable_boundary_and_mid_wal_io_errors_report_unknown_outcome() {
    use crate::api::is_outcome_unknown_after_boundary;
    use hawdb_core::error::{
        DiskCapacityError, DiskCapacityErrorKind, DiskCapacityRecovery, FileDescriptorError,
        StoragePermissionReason,
    };

    let mid_wal_io_errors = [
        HawDBError::DiskCapacity(DiskCapacityError {
            kind: DiskCapacityErrorKind::StorageFull,
            recovery: DiskCapacityRecovery::ReopenRequired,
            operation: "wal_append".into(),
            os_code: None,
            message: "no space".into(),
        }),
        HawDBError::FileDescriptors(FileDescriptorError::BudgetExceeded {
            requested: 1,
            available: 0,
            limit: 1,
        }),
        HawDBError::StoragePermissionDenied {
            reason: StoragePermissionReason::PermissionDenied,
            path: None,
            message: "eacces".into(),
        },
    ];
    for error in &mid_wal_io_errors {
        assert!(
            !is_outcome_unknown_after_boundary(false, false, error),
            "before entering commit boundary, {error:?} must report false"
        );
        assert!(
            is_outcome_unknown_after_boundary(false, true, error),
            "after entering commit boundary (mid-WAL), {error:?} must report outcome_unknown=true"
        );
        assert!(
            is_outcome_unknown_after_boundary(true, true, error),
            "after durable commit, {error:?} must report outcome_unknown=true"
        );
    }

    // Even errors that are strictly pre-append refusals before durability
    // become outcome_unknown=true once HeadroomCommit::Committed has returned
    // (e.g. post-commit relational row checkpoint or returning projection failure).
    for post_durable in [
        HawDBError::RuntimeTaskStopped(RuntimeCancellationReason::Cancelled),
        HawDBError::Semantic("post-commit projection error".into()),
        HawDBError::TransactionConflict {
            read_epoch: 1,
            committed_epoch: 2,
            key: "k".into(),
        },
        HawDBError::ReadOnly {
            operation: "post_commit_checkpoint",
        },
    ] {
        assert!(
            !is_outcome_unknown_after_boundary(false, true, &post_durable),
            "pre-durable refusal must remain false before HeadroomCommit::Committed: {post_durable:?}"
        );
        assert!(
            is_outcome_unknown_after_boundary(true, true, &post_durable),
            "post-durable failure must unconditionally report outcome_unknown=true: {post_durable:?}"
        );
    }
}
