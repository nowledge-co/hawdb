// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

//! `EmbeddedStoreHandle::settle_pending_schema_checkpoints` publishes a
//! pending empty-table schema checkpoint through the admitted maintenance
//! path, so a host can keep it off its request path (#2063).

use super::*;
use crate::{
    RuntimeCancellationReason, RuntimeCancellationToken, RuntimeCapability, RuntimeTaskContext,
};

fn open_without_owner(graph_path: &std::path::Path) -> EmbeddedStoreHandle {
    let mut options = EmbeddedStoreOpenOptions::graph_only(graph_path, GraphMode::WritableCutover);
    let config = crate::DatabaseConfig::default();
    // Without the automatic owner nothing settles it but the call itself or
    // the first row-writing commit.
    options.database_config = Some(crate::DatabaseConfig {
        storage_residency_mode: crate::StorageResidencyMode::Materialized,
        runtime_capabilities: config
            .runtime_capabilities
            .with(RuntimeCapability::BackgroundMaintenance, false),
        ..config
    });
    EmbeddedStoreHandle::open_with_options(options).unwrap().0
}

fn sql(handle: &EmbeddedStoreHandle, statement: &str) {
    handle
        .write_store()
        .unwrap()
        .graph_mut()
        .database_mut()
        .query_sql(statement)
        .unwrap();
}

fn pending(handle: &EmbeddedStoreHandle) -> bool {
    handle
        .read_store()
        .unwrap()
        .graph
        .database()
        .relational_row_schema_checkpoint_required()
        .unwrap()
}

fn checkpoint_epoch(handle: &EmbeddedStoreHandle) -> Option<u64> {
    handle
        .read_store()
        .unwrap()
        .graph
        .database()
        .storage_reclamation_watermark()
        .unwrap()
        .checkpoint_epoch
}

#[test]
fn handle_settles_a_pending_schema_checkpoint_once() {
    let root = unique_embedded_store_test_dir("handle_settle_schema_checkpoint");
    let handle = open_without_owner(&root.join("graph"));
    handle.checkpoint().unwrap();
    // Nothing pending: a no-op that publishes nothing.
    let fresh = checkpoint_epoch(&handle);
    assert!(!handle.settle_pending_schema_checkpoints().unwrap());
    assert_eq!(checkpoint_epoch(&handle), fresh);

    sql(&handle, "CREATE TABLE settle_t (id BIGINT PRIMARY KEY)");
    assert!(pending(&handle));
    assert_eq!(checkpoint_epoch(&handle), fresh);

    // A stopped task is refused before admission and leaves it pending.
    let token = RuntimeCancellationToken::new();
    token.cancel();
    let stopped = RuntimeTaskContext::without_deadline(token);
    match handle.settle_pending_schema_checkpoints_context(&stopped) {
        Err(HawDBError::RuntimeTaskStopped(RuntimeCancellationReason::Cancelled)) => {}
        other => panic!("expected a typed cancellation, got {other:?}"),
    }
    assert!(pending(&handle));

    assert!(handle.settle_pending_schema_checkpoints().unwrap());
    assert!(!pending(&handle));
    let settled = checkpoint_epoch(&handle);
    assert_ne!(settled, fresh);
    assert!(!handle
        .settle_pending_schema_checkpoints_context(&RuntimeTaskContext::default())
        .unwrap());
    assert_eq!(checkpoint_epoch(&handle), settled);

    // The first row-writing commit then runs no checkpoint.
    sql(&handle, "INSERT INTO settle_t (id) VALUES (1)");
    assert_eq!(checkpoint_epoch(&handle), settled);
    assert_eq!(
        handle
            .runtime_governor_snapshot()
            .unwrap()
            .admitted_memory_bytes,
        0
    );
}

/// With the automatic owner running, the call waits for an owner attempt
/// already settling it instead of competing for admission, and leaves
/// nothing pending either way.
#[test]
fn handle_settle_coordinates_with_the_automatic_owner() {
    let root = unique_embedded_store_test_dir("handle_settle_schema_checkpoint_owner");
    let mut options =
        EmbeddedStoreOpenOptions::graph_only(root.join("graph"), GraphMode::WritableCutover);
    options.database_config = Some(crate::DatabaseConfig {
        storage_residency_mode: crate::StorageResidencyMode::Materialized,
        automatic_checkpoint_max_age: Duration::from_secs(3600),
        ..crate::DatabaseConfig::default()
    });
    let handle = EmbeddedStoreHandle::open_with_options(options).unwrap().0;
    for table in 0..8 {
        sql(
            &handle,
            &format!("CREATE TABLE owner_t{table} (id BIGINT PRIMARY KEY)"),
        );
        handle.settle_pending_schema_checkpoints().unwrap();
        assert!(!pending(&handle), "table {table}");
        let settled = checkpoint_epoch(&handle);
        sql(
            &handle,
            &format!("INSERT INTO owner_t{table} (id) VALUES (1)"),
        );
        assert_eq!(checkpoint_epoch(&handle), settled, "table {table}");
    }
}
