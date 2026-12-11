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

    // `Some(0)` on intermediate rows disables only that ceiling instead of
    // inheriting `max_read_result_rows`.
    let configured = DatabaseConfig {
        max_read_result_rows: Some(1024),
        max_read_intermediate_rows: Some(0),
        ..DatabaseConfig::default()
    };
    let limits = handle(configured).read_limits().unwrap();

    assert_eq!(limits.max_read_result_rows, Some(1024));
    assert_eq!(limits.max_read_intermediate_rows, None);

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
fn unconfigured_payload_limit_is_reported_as_none_and_refuses_typed_reads() {
    let configured = DatabaseConfig {
        max_read_result_payload_bytes: None,
        ..DatabaseConfig::default()
    };
    let handle = handle(configured);
    let limits = handle.read_limits().unwrap();

    assert_eq!(limits.max_read_result_payload_bytes, None);

    let budget = EmbeddedReadSnapshotBudget {
        max_rows: 4,
        max_payload_bytes: 4096,
    };
    for result in [
        handle.with_bounded_read_snapshot(budget, |_| -> Result<()> {
            unreachable!("typed read without payload ceiling must be refused before execution")
        }),
        handle.with_bounded_graph_read_snapshot(budget, |_| -> Result<()> {
            unreachable!(
                "graph typed read without payload ceiling must be refused before execution"
            )
        }),
    ] {
        let err = result.unwrap_err();
        assert!(
            matches!(&err, HawDBError::Execution(msg) if msg.contains("max_read_result_payload_bytes")),
            "expected execution error naming max_read_result_payload_bytes, got {err:?}"
        );
    }
}

#[test]
fn snapshot_reports_its_own_budget_and_database_intermediate_ceiling() {
    let configured = DatabaseConfig {
        max_read_result_rows: Some(8),
        max_read_intermediate_rows: Some(32),
        max_read_result_payload_bytes: Some(64 * 1024),
        ..DatabaseConfig::default()
    };
    let handle = handle(configured);
    let handle_limits = handle.read_limits().unwrap();
    assert_eq!(
        handle_limits,
        EmbeddedReadLimits {
            max_read_result_payload_bytes: Some(64 * 1024),
            max_read_result_rows: Some(8),
            max_read_intermediate_rows: Some(32),
        }
    );

    let narrower = EmbeddedReadSnapshotBudget {
        max_rows: 4,
        max_payload_bytes: 16 * 1024,
    };
    let expected_snapshot_limits = EmbeddedReadLimits {
        max_read_result_payload_bytes: Some(narrower.max_payload_bytes),
        max_read_result_rows: Some(narrower.max_rows),
        max_read_intermediate_rows: Some(32),
    };

    handle
        .with_bounded_read_snapshot(narrower, |snapshot| {
            assert_eq!(snapshot.read_limits(), expected_snapshot_limits);
            Ok(())
        })
        .unwrap();
    handle
        .with_bounded_graph_read_snapshot(narrower, |snapshot| {
            assert_eq!(snapshot.read_limits(), expected_snapshot_limits);
            Ok(())
        })
        .unwrap();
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
    let expected_snapshot_limits = EmbeddedReadLimits {
        max_read_result_payload_bytes: Some(admitted.max_payload_bytes),
        max_read_result_rows: Some(admitted.max_rows),
        max_read_intermediate_rows: Some(admitted.max_rows),
    };

    let check_snapshot = |snapshot: &mut EmbeddedReadSnapshot<'_>| -> Result<()> {
        assert_eq!(snapshot.read_limits(), expected_snapshot_limits);
        let output =
            snapshot.query_cypher("MATCH (m:Memory) RETURN m.id AS id", &BTreeMap::new(), 1)?;
        assert_eq!(output.rows.len(), 1);
        Ok(())
    };
    handle
        .with_bounded_read_snapshot(admitted, check_snapshot)
        .unwrap();
    handle
        .with_bounded_graph_read_snapshot(admitted, check_snapshot)
        .unwrap();

    // One row or byte above the reported ceiling is refused before it runs on
    // both projection-pinned and graph-only bounded snapshots.
    let over_rows = EmbeddedReadSnapshotBudget {
        max_rows: admitted.max_rows + 1,
        ..admitted
    };
    for result in [
        handle.with_bounded_read_snapshot(over_rows, |_| -> Result<()> {
            unreachable!("over-row snapshot must be refused before execution")
        }),
        handle.with_bounded_graph_read_snapshot(over_rows, |_| -> Result<()> {
            unreachable!("over-row graph snapshot must be refused before execution")
        }),
    ] {
        let err = result.unwrap_err();
        assert!(
            matches!(&err, HawDBError::Execution(msg) if msg.contains("row budget") && msg.contains("exceeds configured limit")),
            "expected row-limit admission error, got {err:?}"
        );
    }

    let over_payload = EmbeddedReadSnapshotBudget {
        max_payload_bytes: admitted.max_payload_bytes + 1,
        ..admitted
    };
    for result in [
        handle.with_bounded_read_snapshot(over_payload, |_| -> Result<()> {
            unreachable!("over-payload snapshot must be refused before execution")
        }),
        handle.with_bounded_graph_read_snapshot(over_payload, |_| -> Result<()> {
            unreachable!("over-payload graph snapshot must be refused before execution")
        }),
    ] {
        let err = result.unwrap_err();
        assert!(
            matches!(&err, HawDBError::Execution(msg) if msg.contains("payload budget") && msg.contains("exceeds configured limit")),
            "expected payload-limit admission error, got {err:?}"
        );
    }
}
