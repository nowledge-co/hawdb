// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

//! A store opened under a small memory limit fits its per-request memory into
//! the governor's capacity instead of refusing every typed read with the
//! non-retryable `memory_saturated` (#2003).

use super::*;
use hawdb_qos::{RuntimeMemorySnapshot, RuntimeResourceBudget, RuntimeResourceSnapshot};
use std::num::NonZeroUsize;

const MIB: u64 = 1024 * 1024;
/// The result limit Nowledge Mem configures.
const RESULT_LIMIT: usize = 64 * 1024 * 1024;

fn governor(limit: u64, available: u64) -> RuntimeGovernor {
    let governor = RuntimeGovernor::new(
        RuntimeGovernorConfig {
            result_budget_bytes: RESULT_LIMIT as u64,
            ..RuntimeGovernorConfig::shared_host()
        },
        RuntimeResourceSnapshot::from_parts(
            RuntimeResourceBudget::from_limits(NonZeroUsize::new(4).unwrap(), None, None),
            RuntimeMemorySnapshot::from_limits(Some(limit), Some(available), None, None, None),
        ),
        IoConcurrencyBudget::new(4, 1),
    );
    governor.pin_resources();
    governor
}

fn config() -> DatabaseConfig {
    DatabaseConfig {
        max_read_result_rows: Some(1024),
        max_read_result_payload_bytes: Some(RESULT_LIMIT),
        ..DatabaseConfig::default()
    }
}

struct Root(PathBuf);

impl Root {
    fn new(name: &str) -> Self {
        static NEXT: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
        let path = std::env::temp_dir().join(format!(
            "hawdb_capacity_fit_{name}_{}_{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        let _ = std::fs::remove_dir_all(&path);
        std::fs::create_dir_all(&path).unwrap();
        Self(path)
    }
}

impl Drop for Root {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn count_memories(handle: &EmbeddedStoreHandle) -> Result<i64> {
    handle.with_bounded_read_snapshot(
        EmbeddedReadSnapshotBudget {
            max_rows: 4,
            max_payload_bytes: 4096,
        },
        |snapshot| {
            let output = snapshot.query_cypher(
                "MATCH (m:Memory) RETURN count(m) AS memories",
                &BTreeMap::new(),
                1,
            )?;
            match output.rows.first().and_then(|row| row.value(0)) {
                Some(Value::Int(count)) => Ok(*count),
                other => panic!("unexpected count row {other:?}"),
            }
        },
    )
}

#[test]
fn config_that_fits_the_capacity_is_unchanged() {
    let mut fitted = config();
    let before = fitted.clone();
    assert!(!fit_config_to_memory_capacity(&mut fitted, 2048 * MIB));
    assert_eq!(
        fitted.execution_memory.query_memory_bytes,
        before.execution_memory.query_memory_bytes
    );
    assert_eq!(
        fitted.max_read_result_payload_bytes,
        before.max_read_result_payload_bytes
    );
}

#[test]
fn config_above_the_capacity_is_fitted_with_a_floor() {
    let mut fitted = config();
    assert!(fit_config_to_memory_capacity(&mut fitted, 128 * MIB));
    let query = fitted.execution_memory.query_memory_bytes.get() as u64;
    let result = fitted.max_read_result_payload_bytes.unwrap() as u64;
    assert!(query + result <= 64 * MIB, "{query} + {result}");
    assert_eq!(result, 16 * MIB, "a quarter of half the capacity");
    assert_eq!(query, 48 * MIB);

    let mut tiny = config();
    assert!(fit_config_to_memory_capacity(&mut tiny, 0));
    assert_eq!(tiny.execution_memory.query_memory_bytes.get() as u64, MIB);
    assert_eq!(tiny.max_read_result_payload_bytes, Some(MIB as usize));
}

#[test]
fn small_memory_limit_admits_typed_reads_after_open() {
    let root = Root::new("open");
    // A 512 MiB cgroup: capacity is a quarter of the limit (128 MiB), below
    // the 320 MiB a default typed read reserves.
    let governor = governor(512 * MIB, 400 * MIB);
    assert_eq!(governor.snapshot().limits.memory_capacity_bytes, 128 * MIB);
    let options =
        EmbeddedStoreOpenOptions::graph_only(root.0.join("graph"), GraphMode::WritableCutover)
            .with_database_config(config());
    let (handle, _) =
        EmbeddedStoreHandle::open_with_options_and_runtime_governor(options, governor.clone())
            .unwrap();
    assert_eq!(count_memories(&handle).unwrap(), 0);
    assert!(governor.snapshot().admissions >= 1);
    // Nothing ever asked for more than the capacity.
    assert_eq!(governor.snapshot().admitted_memory_bytes, 0);
}

#[test]
fn request_above_the_capacity_is_shrunk_at_admission_not_refused() {
    // The host builds the store itself (no open-time fit), so the typed
    // read still asks for the default 256 MiB + 64 MiB against a 128 MiB
    // capacity. Admission shrinks it to half the capacity.
    let governor = governor(512 * MIB, 400 * MIB);
    let database = Database::new_with_config(config());
    let graph = EmbeddedGraph::from_database_with_runtime_governor(
        database,
        GraphMode::WritableCutover,
        governor.clone(),
    );
    let handle = EmbeddedStoreHandle::new(EmbeddedStore::new(graph, None)).unwrap();
    let admitted = handle
        .with_bounded_read_snapshot(
            EmbeddedReadSnapshotBudget {
                max_rows: 4,
                max_payload_bytes: 4096,
            },
            |_| Ok(governor.snapshot().admitted_memory_bytes),
        )
        .unwrap();
    assert_eq!(admitted, 64 * MIB, "reservation is half the capacity");
    assert_eq!(governor.snapshot().admitted_memory_bytes, 0);
}

#[test]
fn busy_governor_refuses_a_shrunk_request_retryably() {
    let governor = governor(512 * MIB, 400 * MIB);
    let database = Database::new_with_config(config());
    let graph = EmbeddedGraph::from_database_with_runtime_governor(
        database,
        GraphMode::WritableCutover,
        governor.clone(),
    );
    let handle = EmbeddedStoreHandle::new(EmbeddedStore::new(graph, None)).unwrap();
    let held = governor
        .try_admit(RuntimeWorkRequest::foreground_query(64 * MIB, 0))
        .unwrap();
    let error = handle
        .with_bounded_read_snapshot(
            EmbeddedReadSnapshotBudget {
                max_rows: 4,
                max_payload_bytes: 4096,
            },
            |_| Ok(()),
        )
        .unwrap_err();
    let HawDBError::RuntimeAdmissionRefused(refusal) = error else {
        panic!("expected an admission refusal, got {error:?}");
    };
    assert_eq!(refusal.code, "memory_saturated", "{refusal:?}");
    assert!(
        refusal.retryable,
        "a busy governor must refuse retryably: {refusal:?}"
    );
    drop(held);
}

#[test]
fn cgroup_300m_admits_typed_read_tx_and_search_modes_with_clamped_executor_budget() {
    use crate::search::{SearchProjectionKind, SearchProjectionRow};
    use crate::SearchIndex;

    // 300 MiB cgroup: capacity is 75 MiB, well below the default 320 MiB
    // (256 MiB query + 64 MiB result) reservation.
    let governor = governor(300 * MIB, 200 * MIB);
    let capacity = governor.snapshot().limits.memory_capacity_bytes;
    assert_eq!(capacity, 75 * MIB);
    let expected_room = capacity / 2;
    let expected_result = expected_room / 4;
    let expected_query = expected_room - expected_result;

    let mut database = Database::new_with_config(config());
    database
        .query("CREATE (:Memory {id: 'm1', title: 'alpha beta'})")
        .unwrap();
    let graph = EmbeddedGraph::from_database_with_runtime_governor(
        database,
        GraphMode::WritableCutover,
        governor.clone(),
    );
    let mut index = SearchIndex::in_memory();
    index
        .upsert_projection_row(SearchProjectionRow {
            kind: SearchProjectionKind::Memory,
            external_id: "m1".into(),
            title: "alpha beta".into(),
            body: "hybrid search fixture".into(),
            embedding: Some(vec![1.0, 0.0, 0.0]),
            source_id: None,
            metadata: BTreeMap::new(),
        })
        .unwrap();
    let handle = EmbeddedStoreHandle::new(EmbeddedStore::new(
        graph,
        Some(SearchProjection::from_index(index)),
    ))
    .unwrap();

    // Typed read shrinks both permit reservation and executor budgets.
    handle
        .with_bounded_read_snapshot(
            EmbeddedReadSnapshotBudget {
                max_rows: 4,
                max_payload_bytes: 4096,
            },
            |snapshot| {
                assert_eq!(governor.snapshot().admitted_memory_bytes, expected_room);
                let task = snapshot.task_context();
                let enforced_query = hawdb_executor::memory::enforced_query_memory_budget(
                    &config().execution_memory,
                    Some(task),
                )
                .unwrap();
                let (enforced_result, result_option) =
                    hawdb_executor::memory::enforced_result_memory_budget_with_option(
                        &config().execution_memory,
                        Some(task),
                    )
                    .unwrap();
                assert_eq!(enforced_query.get() as u64, expected_query);
                assert_eq!(enforced_result.get() as u64, expected_result);
                assert_eq!(
                    result_option,
                    hawdb_core::ResourceBudgetOption::RuntimeTaskContextMemoryReservationResultBytes
                );
                let output = snapshot.query_cypher(
                    "MATCH (m:Memory) RETURN count(m) AS memories",
                    &BTreeMap::new(),
                    1,
                )?;
                assert_eq!(output.rows.len(), 1);
                Ok(())
            },
        )
        .unwrap();
    assert_eq!(governor.snapshot().admitted_memory_bytes, 0);

    // Typed transaction succeeds under the 300 MiB cgroup.
    handle
        .with_transaction(|tx| {
            tx.query("CREATE (:Memory {id: 'm2', title: 'gamma'})")?;
            Ok(())
        })
        .unwrap();
    assert_eq!(count_memories(&handle).unwrap(), 2);

    // Text (FTS), vector, and hybrid search modes all admit and succeed.
    assert!(
        handle
            .search_candidates(&SearchCandidateRequest::text("alpha", 5))
            .unwrap()
            .into_bounded()
            .result
            .total_hits
            > 0
    );
    assert!(
        handle
            .search_candidates(&SearchCandidateRequest::vector(vec![1.0, 0.0, 0.0], 5))
            .unwrap()
            .into_bounded()
            .result
            .total_hits
            > 0
    );
    assert!(
        handle
            .search_candidates(&SearchCandidateRequest::hybrid(
                "alpha",
                vec![1.0, 0.0, 0.0],
                5,
            ))
            .unwrap()
            .into_bounded()
            .result
            .total_hits
            > 0
    );

    // A concurrent second request when busy is refused retryably.
    let held = governor
        .try_admit(RuntimeWorkRequest::foreground_query(expected_room, 0))
        .unwrap();
    let error = handle
        .with_bounded_read_snapshot(
            EmbeddedReadSnapshotBudget {
                max_rows: 4,
                max_payload_bytes: 4096,
            },
            |_| Ok(()),
        )
        .unwrap_err();
    let HawDBError::RuntimeAdmissionRefused(refusal) = error else {
        panic!("expected retryable admission refusal, got {error:?}");
    };
    assert_eq!(refusal.code, "memory_saturated", "{refusal:?}");
    assert!(refusal.retryable, "{refusal:?}");
    drop(held);
}
