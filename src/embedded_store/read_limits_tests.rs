// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

//! `EmbeddedStoreHandle::read_limits` reports the effective configured read
//! ceilings, so a host can clamp its own read admission instead of copying
//! engine defaults (#1699).

use super::*;
use crate::{Database, DEFAULT_MAX_READ_RESULT_PAYLOAD_BYTES};

fn handle(config: DatabaseConfig) -> EmbeddedStoreHandle {
    let mut database = Database::new_with_config(config);
    database.query("CREATE (:Memory {id: 'seed'})").unwrap();
    let graph = EmbeddedGraph::from_database(database, GraphMode::WritableCutover);
    EmbeddedStoreHandle::new(EmbeddedStore::new(graph, None)).unwrap()
}

#[test]
fn default_handle_reports_the_engine_defaults() {
    let limits = handle(DatabaseConfig::default()).read_limits().unwrap();

    assert_eq!(
        limits.max_read_result_payload_bytes,
        Some(DEFAULT_MAX_READ_RESULT_PAYLOAD_BYTES)
    );
    assert_eq!(limits.max_read_result_rows, None);
    assert_eq!(limits.max_read_intermediate_rows, None);
}

#[test]
fn handle_reports_configured_ceilings_and_intermediate_inheritance() {
    let configured = DatabaseConfig {
        max_read_result_rows: Some(1024),
        max_read_intermediate_rows: None,
        max_read_result_payload_bytes: Some(1 << 20),
        ..DatabaseConfig::default()
    };
    let limits = handle(configured).read_limits().unwrap();

    assert_eq!(limits.max_read_result_payload_bytes, Some(1 << 20));
    assert_eq!(limits.max_read_result_rows, Some(1024));
    // An unset intermediate ceiling inherits the result-row ceiling.
    assert_eq!(limits.max_read_intermediate_rows, Some(1024));

    let configured = DatabaseConfig {
        max_read_result_rows: Some(1024),
        max_read_intermediate_rows: Some(4096),
        ..DatabaseConfig::default()
    };
    assert_eq!(
        handle(configured)
            .read_limits()
            .unwrap()
            .max_read_intermediate_rows,
        Some(4096)
    );

    // `Some(0)` means no ceiling for both row limits.
    let configured = DatabaseConfig {
        max_read_result_rows: Some(0),
        max_read_intermediate_rows: Some(0),
        ..DatabaseConfig::default()
    };
    let limits = handle(configured).read_limits().unwrap();

    assert_eq!(limits.max_read_result_rows, None);
    assert_eq!(limits.max_read_intermediate_rows, None);
}

#[test]
fn a_read_clamped_to_the_reported_limits_is_admitted() {
    let configured = DatabaseConfig {
        max_read_result_rows: Some(8),
        max_read_result_payload_bytes: Some(64 * 1024),
        ..DatabaseConfig::default()
    };
    let handle = handle(configured);
    let limits = handle.read_limits().unwrap();
    let admitted = EmbeddedReadSnapshotBudget {
        max_rows: limits.max_read_result_rows.unwrap(),
        max_payload_bytes: limits.max_read_result_payload_bytes.unwrap(),
    };

    handle
        .with_bounded_read_snapshot(admitted, |snapshot| {
            assert_eq!(
                snapshot.read_limits(),
                EmbeddedReadLimits {
                    max_read_result_payload_bytes: Some(admitted.max_payload_bytes),
                    max_read_result_rows: Some(admitted.max_rows),
                    max_read_intermediate_rows: Some(admitted.max_rows),
                }
            );
            let output =
                snapshot.query_cypher("MATCH (m:Memory) RETURN m.id AS id", &BTreeMap::new(), 1)?;
            assert_eq!(output.rows.len(), 1);
            Ok(())
        })
        .unwrap();

    // One row or byte above the reported ceiling is refused before it runs.
    let over_rows = EmbeddedReadSnapshotBudget {
        max_rows: admitted.max_rows + 1,
        ..admitted
    };
    assert!(handle
        .with_bounded_read_snapshot(over_rows, |_| Ok(()))
        .is_err());
    let over_payload = EmbeddedReadSnapshotBudget {
        max_payload_bytes: admitted.max_payload_bytes + 1,
        ..admitted
    };
    assert!(handle
        .with_bounded_read_snapshot(over_payload, |_| Ok(()))
        .is_err());
}
