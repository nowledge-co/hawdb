// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

//! Verifies that `EmbeddedStoreHandle::checkpoint_context` and
//! `settle_pending_schema_checkpoints_context` release the store write lock
//! during off-lock checkpoint preparation while preserving concurrent read and
//! write progress, clean retryable conflict fencing, durability, and schema
//! checkpoint serialization (#2203).

use super::*;
use crate::RuntimeCapability;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Barrier};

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

fn is_retryable_checkpoint_conflict(error: &crate::HawDBError) -> bool {
    error.is_retryable_transaction_conflict()
        || error
            .to_string()
            .contains("checkpoint source changed before publication")
}

#[test]
fn explicit_checkpoint_allows_concurrent_reads_and_advances_epoch() {
    let root = unique_embedded_store_test_dir("handle_off_lock_checkpoint_reads");
    let graph_path = root.join("graph");
    let handle = open_persistent_handle(&graph_path);
    seed_items(&handle, 20, 50);

    let before_epoch = handle
        .read_store()
        .unwrap()
        .graph
        .database()
        .storage_reclamation_watermark()
        .unwrap()
        .checkpoint_epoch;

    let done = Arc::new(AtomicBool::new(false));
    let reads_completed = Arc::new(AtomicUsize::new(0));
    let barrier = Arc::new(Barrier::new(2));

    let cp_handle = handle.clone();
    let cp_done = Arc::clone(&done);
    let cp_barrier = Arc::clone(&barrier);
    let cp_thread = std::thread::spawn(move || {
        cp_barrier.wait();
        cp_handle.checkpoint().unwrap();
        cp_done.store(true, Ordering::Release);
    });

    let rd_handle = handle.clone();
    let rd_done = Arc::clone(&done);
    let rd_count = Arc::clone(&reads_completed);
    let rd_barrier = Arc::clone(&barrier);
    let rd_thread = std::thread::spawn(move || {
        rd_barrier.wait();
        while !rd_done.load(Ordering::Acquire) {
            let out = rd_handle
                .query_with_report("MATCH (n:Item) WHERE n.id = 42 RETURN n.id")
                .unwrap();
            assert_eq!(out.output.rows.len(), 1);
            // Also verify direct read_store() is unblocked during off-lock prepare.
            let _guard = rd_handle.read_store().unwrap();
            rd_count.fetch_add(1, Ordering::Relaxed);
        }
    });

    cp_thread.join().unwrap();
    rd_thread.join().unwrap();
    assert!(reads_completed.load(Ordering::Relaxed) >= 1);

    let after_epoch = handle
        .read_store()
        .unwrap()
        .graph
        .database()
        .storage_reclamation_watermark()
        .unwrap()
        .checkpoint_epoch;
    assert_ne!(after_epoch, before_epoch);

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
    seed_items(&handle, 20, 50);

    let done = Arc::new(AtomicBool::new(false));
    let reads_completed = Arc::new(AtomicUsize::new(0));
    let writes_completed = Arc::new(AtomicUsize::new(0));
    let barrier = Arc::new(Barrier::new(3));

    let cp_handle = handle.clone();
    let cp_done = Arc::clone(&done);
    let cp_barrier = Arc::clone(&barrier);
    let cp_thread = std::thread::spawn(move || {
        cp_barrier.wait();
        // Match ConcurrentDatabase::checkpoint() optimistic off-lock semantics:
        // if a concurrent writer commits during off-lock prepare, retry cleanly.
        for attempt in 0..32 {
            match cp_handle.checkpoint() {
                Ok(()) => break,
                Err(error) if attempt + 1 < 32 && is_retryable_checkpoint_conflict(&error) => {
                    std::thread::sleep(std::time::Duration::from_millis(1));
                }
                Err(error) => panic!("unexpected checkpoint failure: {error}"),
            }
        }
        cp_done.store(true, Ordering::Release);
    });

    let rd_handle = handle.clone();
    let rd_done = Arc::clone(&done);
    let rd_count = Arc::clone(&reads_completed);
    let rd_barrier = Arc::clone(&barrier);
    let rd_thread = std::thread::spawn(move || {
        rd_barrier.wait();
        while !rd_done.load(Ordering::Acquire) {
            let out = rd_handle
                .query_with_report("MATCH (n:Item) WHERE n.id = 42 RETURN n.id")
                .unwrap();
            assert_eq!(out.output.rows.len(), 1);
            rd_count.fetch_add(1, Ordering::Relaxed);
        }
    });

    let wr_handle = handle.clone();
    let wr_done = Arc::clone(&done);
    let wr_count = Arc::clone(&writes_completed);
    let wr_barrier = Arc::clone(&barrier);
    let wr_thread = std::thread::spawn(move || {
        wr_barrier.wait();
        for step in 0..32_i64 {
            if wr_done.load(Ordering::Acquire) && step >= 4 {
                break;
            }
            let id = 10_000 + step;
            wr_handle
                .query_with_report(&format!("CREATE (:ConcurrentItem {{id: {id}}})"))
                .unwrap();
            wr_count.fetch_add(1, Ordering::Relaxed);
        }
    });

    cp_thread.join().unwrap();
    rd_thread.join().unwrap();
    wr_thread.join().unwrap();

    let written = writes_completed.load(Ordering::Relaxed);
    assert!(written >= 4);
    assert!(reads_completed.load(Ordering::Relaxed) >= 1);

    handle.checkpoint().unwrap();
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
        Some(&Value::Int(written as i64))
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
