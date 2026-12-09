// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

//! Verifies that `EmbeddedStoreHandle::checkpoint_context` and
//! `settle_pending_schema_checkpoints_context` release the store write lock
//! during off-lock checkpoint preparation while preserving concurrent read and
//! write progress, clean retryable conflict fencing, durability, and schema
//! checkpoint serialization (#2203).

use super::*;
use crate::RuntimeCapability;
use std::sync::{mpsc, Arc, Barrier};
use std::time::Duration;

struct HookResetGuard(EmbeddedStoreHandle);

impl Drop for HookResetGuard {
    fn drop(&mut self) {
        self.0.set_off_lock_checkpoint_after_prepare_hook(None);
    }
}

fn checkpoint_artifact_names(graph_path: &std::path::Path) -> Vec<String> {
    let mut names: Vec<String> = std::fs::read_dir(graph_path)
        .unwrap()
        .filter_map(|entry| entry.ok())
        .filter_map(|entry| entry.file_name().into_string().ok())
        .filter(|name| name.starts_with("checkpoint.") || name.contains(".tmp"))
        .collect();
    names.sort();
    names
}

fn open_persistent_handle(graph_path: &std::path::Path) -> EmbeddedStoreHandle {
    let mut options = EmbeddedStoreOpenOptions::graph_only(graph_path, GraphMode::WritableCutover);
    let config = crate::DatabaseConfig::default();
    options.database_config = Some(crate::DatabaseConfig {
        storage_residency_mode: crate::StorageResidencyMode::Materialized,
        runtime_capabilities: config
            .runtime_capabilities
            .with(RuntimeCapability::BackgroundMaintenance, false),
        ..config
    });
    EmbeddedStoreHandle::open_with_options(options).unwrap().0
}

fn seed_items(handle: &EmbeddedStoreHandle, batches: usize, per_batch: usize) {
    for batch in 0..batches {
        let mut cypher = String::from("CREATE ");
        for j in 0..per_batch {
            if j > 0 {
                cypher.push_str(", ");
            }
            let id = batch * per_batch + j;
            cypher.push_str(&format!(
                "(:Item {{id: {id}, body: 'payload-{id:05}-xxxxxxxxxxxxxxxx'}})"
            ));
        }
        handle.query_with_report(&cypher).unwrap();
    }
}

#[test]
fn explicit_checkpoint_allows_concurrent_reads_and_advances_epoch() {
    let root = unique_embedded_store_test_dir("handle_off_lock_checkpoint_reads");
    let graph_path = root.join("graph");
    let handle = open_persistent_handle(&graph_path);
    let _reset = HookResetGuard(handle.clone());
    seed_items(&handle, 20, 50);

    let before_epoch = handle
        .read_store()
        .unwrap()
        .graph
        .database()
        .storage_reclamation_watermark()
        .unwrap()
        .checkpoint_epoch;

    // Hold checkpoint deterministically after off-lock source capture and
    // preparation, before reacquiring the store lock for publication. Under an
    // exclusive-lock implementation this would block reads until timeout.
    let (entered_tx, entered_rx) = mpsc::channel();
    let (release_tx, release_rx) = mpsc::channel();
    handle.set_off_lock_checkpoint_after_prepare_hook(Some(Box::new(move || {
        let _ = entered_tx.send(());
        let _ = release_rx.recv_timeout(Duration::from_secs(10));
    })));

    let cp_handle = handle.clone();
    let cp_thread = std::thread::spawn(move || cp_handle.checkpoint());

    entered_rx
        .recv_timeout(Duration::from_secs(10))
        .expect("checkpoint must enter off-lock preparation window");

    // Both Cypher queries and direct `read_store()` must complete while
    // checkpoint preparation is held off-lock.
    let out = handle
        .query_with_report("MATCH (n:Item) WHERE n.id = 42 RETURN n.id")
        .unwrap();
    assert_eq!(out.output.rows.len(), 1);
    {
        let _guard = handle.read_store().unwrap();
    }

    release_tx.send(()).unwrap();
    cp_thread.join().unwrap().unwrap();

    let after_epoch = handle
        .read_store()
        .unwrap()
        .graph
        .database()
        .storage_reclamation_watermark()
        .unwrap()
        .checkpoint_epoch;
    assert_ne!(after_epoch, before_epoch);

    drop(_reset);
    drop(handle);
    let reopened = open_persistent_handle(&graph_path);
    let base_count = reopened
        .query_with_report("MATCH (n:Item) RETURN count(n)")
        .unwrap();
    assert_eq!(base_count.output.rows[0].value(0), Some(&Value::Int(1000)));
    drop(reopened);
    let _ = std::fs::remove_dir_all(&root);
}

#[test]
fn explicit_checkpoint_allows_concurrent_writes_without_deadlock_and_retries_cleanly() {
    let root = unique_embedded_store_test_dir("handle_off_lock_checkpoint_writes");
    let graph_path = root.join("graph");
    let handle = open_persistent_handle(&graph_path);
    let _reset = HookResetGuard(handle.clone());
    seed_items(&handle, 20, 50);

    let before_epoch = handle
        .read_store()
        .unwrap()
        .graph
        .database()
        .storage_reclamation_watermark()
        .unwrap()
        .checkpoint_epoch;
    let before_artifacts = checkpoint_artifact_names(&graph_path);

    // Deterministically hold checkpoint preparation after source capture and
    // artifact preparation, before publication. Under an exclusive-lock
    // implementation, both the read and write below would block until release.
    let (entered_tx, entered_rx) = mpsc::channel();
    let (release_tx, release_rx) = mpsc::channel();
    handle.set_off_lock_checkpoint_after_prepare_hook(Some(Box::new(move || {
        let _ = entered_tx.send(());
        let _ = release_rx.recv_timeout(Duration::from_secs(10));
    })));

    let cp_handle = handle.clone();
    let cp_thread = std::thread::spawn(move || cp_handle.checkpoint());

    entered_rx
        .recv_timeout(Duration::from_secs(10))
        .expect("checkpoint must enter off-lock preparation window");

    // While checkpoint preparation is held off-lock, both a read and committed
    // writes must complete without waiting for checkpoint publication.
    let read_out = handle
        .query_with_report("MATCH (n:Item) WHERE n.id = 42 RETURN n.id")
        .unwrap();
    assert_eq!(read_out.output.rows.len(), 1);

    let before_commit_epoch = handle
        .read_store()
        .unwrap()
        .graph
        .database()
        .commit_epoch()
        .unwrap();
    for step in 0..4_i64 {
        let id = 10_000 + step;
        handle
            .query_with_report(&format!("CREATE (:ConcurrentItem {{id: {id}}})"))
            .unwrap();
    }
    let after_commit_epoch = handle
        .read_store()
        .unwrap()
        .graph
        .database()
        .commit_epoch()
        .unwrap();
    assert!(
        after_commit_epoch > before_commit_epoch,
        "writes must commit during held off-lock preparation"
    );

    // Release the held checkpoint: publication must see the advanced commit
    // epoch, reject the stale checkpoint as a retryable conflict, and clean up
    // its prepared artifacts without advancing checkpoint_epoch.
    release_tx.send(()).unwrap();
    let stale_err = cp_thread
        .join()
        .unwrap()
        .expect_err("stale off-lock checkpoint must be rejected after concurrent commit");
    assert!(
        stale_err.is_retryable_transaction_conflict(),
        "stale off-lock checkpoint must return a public retryable conflict: {stale_err}"
    );
    assert!(
        matches!(
            stale_err,
            crate::HawDBError::TransactionConflict {
                read_epoch,
                committed_epoch,
                ..
            } if read_epoch == before_commit_epoch && committed_epoch == after_commit_epoch
        ),
        "unexpected stale-checkpoint error variant or epochs: {stale_err:?}"
    );
    let epoch_after_reject = handle
        .read_store()
        .unwrap()
        .graph
        .database()
        .storage_reclamation_watermark()
        .unwrap()
        .checkpoint_epoch;
    assert_eq!(
        epoch_after_reject, before_epoch,
        "rejected stale checkpoint must not advance checkpoint_epoch"
    );
    let artifacts_after_reject = checkpoint_artifact_names(&graph_path);
    assert_eq!(
        artifacts_after_reject, before_artifacts,
        "rejected stale checkpoint must clean up prepared artifacts"
    );

    // Retrying checkpoint after the stale rejection must succeed cleanly and
    // persist both baseline and concurrently committed items across reopen.
    handle.checkpoint().unwrap();
    let final_epoch = handle
        .read_store()
        .unwrap()
        .graph
        .database()
        .storage_reclamation_watermark()
        .unwrap()
        .checkpoint_epoch;
    assert_ne!(final_epoch, before_epoch);

    drop(_reset);
    drop(handle);
    let reopened = open_persistent_handle(&graph_path);
    let base_count = reopened
        .query_with_report("MATCH (n:Item) RETURN count(n)")
        .unwrap();
    assert_eq!(base_count.output.rows[0].value(0), Some(&Value::Int(1000)));
    let concurrent_count = reopened
        .query_with_report("MATCH (n:ConcurrentItem) RETURN count(n)")
        .unwrap();
    assert_eq!(
        concurrent_count.output.rows[0].value(0),
        Some(&Value::Int(4))
    );

    drop(reopened);
    let _ = std::fs::remove_dir_all(&root);
}

#[test]
fn concurrent_settle_pending_schema_checkpoints_serializes_and_settles_once() {
    let root = unique_embedded_store_test_dir("handle_off_lock_settle_concurrent");
    let graph_path = root.join("graph");
    let handle = open_persistent_handle(&graph_path);
    handle.checkpoint().unwrap();

    handle
        .write_store()
        .unwrap()
        .graph_mut()
        .database_mut()
        .query_sql("CREATE TABLE offlock_settle_t (id BIGINT PRIMARY KEY)")
        .unwrap();
    assert!(handle
        .read_store()
        .unwrap()
        .graph
        .database()
        .relational_row_schema_checkpoint_required()
        .unwrap());

    let barrier = Arc::new(Barrier::new(2));
    let h1 = handle.clone();
    let b1 = Arc::clone(&barrier);
    let t1 = std::thread::spawn(move || {
        b1.wait();
        h1.settle_pending_schema_checkpoints().unwrap()
    });
    let h2 = handle.clone();
    let b2 = Arc::clone(&barrier);
    let t2 = std::thread::spawn(move || {
        b2.wait();
        h2.settle_pending_schema_checkpoints().unwrap()
    });

    let r1 = t1.join().unwrap();
    let r2 = t2.join().unwrap();
    // Exactly one serialized settle should publish the pending schema checkpoint.
    assert_eq!(usize::from(r1) + usize::from(r2), 1);
    assert!(!handle
        .read_store()
        .unwrap()
        .graph
        .database()
        .relational_row_schema_checkpoint_required()
        .unwrap());

    drop(handle);
    let _ = std::fs::remove_dir_all(&root);
}

#[test]
fn after_prepare_hook_is_scoped_to_handle_and_ignores_unrelated_checkpoints() {
    let target_root = unique_embedded_store_test_dir("handle_off_lock_hook_scope_target");
    let unrelated_root = unique_embedded_store_test_dir("handle_off_lock_hook_scope_unrelated");
    let target = open_persistent_handle(&target_root.join("graph"));
    let unrelated = open_persistent_handle(&unrelated_root.join("graph"));
    let _reset = HookResetGuard(target.clone());
    seed_items(&target, 2, 10);
    seed_items(&unrelated, 2, 10);

    let unrelated_before_epoch = unrelated
        .read_store()
        .unwrap()
        .graph
        .database()
        .storage_reclamation_watermark()
        .unwrap()
        .checkpoint_epoch;

    // Install a blocking after-prepare hook scoped strictly to `target`.
    let (entered_tx, entered_rx) = mpsc::channel();
    let (release_tx, release_rx) = mpsc::channel();
    target.set_off_lock_checkpoint_after_prepare_hook(Some(Box::new(move || {
        let _ = entered_tx.send(());
        let _ = release_rx.recv_timeout(Duration::from_secs(10));
    })));

    // An unrelated handle checkpointing concurrently must neither block on nor
    // consume `target`'s hook.
    let unrelated_clone = unrelated.clone();
    let unrelated_thread = std::thread::spawn(move || unrelated_clone.checkpoint());
    unrelated_thread.join().unwrap().unwrap();
    assert!(
        matches!(entered_rx.try_recv(), Err(mpsc::TryRecvError::Empty)),
        "unrelated handle must not consume target's after-prepare hook"
    );
    let unrelated_after_epoch = unrelated
        .read_store()
        .unwrap()
        .graph
        .database()
        .storage_reclamation_watermark()
        .unwrap()
        .checkpoint_epoch;
    assert_ne!(unrelated_after_epoch, unrelated_before_epoch);

    // `target`'s own checkpoint (via a clone) still fires and blocks on its hook.
    let target_clone = target.clone();
    let target_thread = std::thread::spawn(move || target_clone.checkpoint());
    entered_rx
        .recv_timeout(Duration::from_secs(10))
        .expect("target handle must still observe its own after-prepare hook");
    release_tx.send(()).unwrap();
    target_thread.join().unwrap().unwrap();

    drop(_reset);
    drop(target);
    drop(unrelated);
    let _ = std::fs::remove_dir_all(&target_root);
    let _ = std::fs::remove_dir_all(&unrelated_root);
}
