// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

//! The handle reports a memory-stalled automatic checkpoint owner while its
//! foreground writes keep committing (#2081).

use super::*;
use crate::{Database, DatabaseConfig};
use std::collections::BTreeMap;
use std::time::Duration;

struct Directory(std::path::PathBuf);

impl Drop for Directory {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn governor(bytes: u64) -> RuntimeGovernor {
    let governor = RuntimeGovernor::detect(
        hawdb_qos::RuntimeGovernorConfig {
            memory_budget_bytes: Some(bytes),
            ..hawdb_qos::RuntimeGovernorConfig::shared_host()
        },
        hawdb_qos::IoConcurrencyBudget::new(4, 2),
    );
    governor.pin_resources();
    governor
}

fn open(bytes: u64, nodes: i64) -> (Directory, EmbeddedStoreHandle, RuntimeGovernor) {
    let directory = Directory(std::env::temp_dir().join(format!(
        "hawdb-2081-stall-{}",
        hawdb_core::generate_uuidv7().unwrap()
    )));
    std::fs::create_dir_all(&directory.0).unwrap();
    let mut database = Database::open_with_config(
        &directory.0,
        DatabaseConfig {
            automatic_checkpoint_max_age: Duration::from_millis(20),
            max_read_result_payload_bytes: Some(16 * 1024),
            // A handle write then reserves about 2.1 MiB of the 3 MiB
            // governor: refused beside an owner retaining a paused frame.
            max_wal_record_bytes: Some(1024 * 1024),
            mutation_limits: hawdb_storage::mutation::MutationLimits {
                max_affected_rows: std::num::NonZeroUsize::new(1024).unwrap(),
                max_operations: std::num::NonZeroUsize::new(1024).unwrap(),
                max_result_rows: std::num::NonZeroUsize::new(16).unwrap(),
                max_result_payload_bytes: std::num::NonZeroUsize::new(16 * 1024).unwrap(),
            },
            execution_memory: crate::executor::ExecutionMemoryConfig {
                query_memory_bytes: std::num::NonZeroUsize::new(1024 * 1024).unwrap(),
                ..Default::default()
            },
            ..DatabaseConfig::default()
        },
    )
    .unwrap();
    let suspension = database.suspend_automatic_checkpoint_for_test().unwrap();
    // Bounded WAL records: commit the seed in 16-node transactions.
    for chunk in (0..nodes).collect::<Vec<_>>().chunks(16) {
        let mut transaction = database.begin_transaction().unwrap();
        for &id in chunk {
            transaction
                .query_with_params(
                    "CREATE (:Denied {id: $id, body: $body})",
                    &BTreeMap::from([
                        ("id".into(), Value::Int(id)),
                        ("body".into(), Value::String("s".repeat(1024))),
                    ]),
                )
                .unwrap();
        }
        transaction.commit().unwrap();
    }
    let governor = governor(bytes);
    let graph = EmbeddedGraph::from_database_with_runtime_governor(
        database,
        GraphMode::WritableCutover,
        governor.clone(),
    );
    let handle = EmbeddedStoreHandle::new(EmbeddedStore::new(graph, None)).unwrap();
    drop(suspension);
    (directory, handle, governor)
}

fn write(handle: &EmbeddedStoreHandle, id: i64) {
    handle
        .with_transaction_context(&RuntimeTaskContext::default(), |tx| {
            tx.query_with_params(
                "CREATE (:Foreground {id: $id})",
                &BTreeMap::from([("id".to_string(), Value::Int(id))]),
            )
            .map(|_| ())
        })
        .unwrap_or_else(|error| panic!("foreground write {id} failed: {error}"));
}

fn set_time(handle: &EmbeddedStoreHandle, now: std::time::Instant) {
    handle
        .read_store()
        .unwrap()
        .graph
        .database()
        .set_automatic_checkpoint_time_for_test(now);
}

fn count(handle: &EmbeddedStoreHandle, label: &str) -> Value {
    handle
        .with_transaction_context(&RuntimeTaskContext::default(), |tx| {
            tx.query_with_params(
                &format!("MATCH (n:{label}) RETURN count(n) AS count"),
                &BTreeMap::new(),
            )
            .map(|output| output.rows[0]["count"].clone())
        })
        .unwrap()
}

#[test]
fn handle_reports_memory_stall_while_foreground_writes_commit_and_clears_after_checkpoint() {
    let (directory, handle, governor) = open(3 * 1024 * 1024, 2048);
    let mut now = std::time::Instant::now();
    set_time(&handle, now);
    let deadline = std::time::Instant::now() + Duration::from_secs(60);
    let mut seen = 0;
    let stall = loop {
        let stall = handle.automatic_checkpoint_stall().unwrap().unwrap();
        if stall.stalled {
            break stall;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "owner never stalled: {stall:?}"
        );
        if stall.consecutive_memory_denials > seen {
            // Step past any backoff; each step permits one more round.
            seen = stall.consecutive_memory_denials;
            now += Duration::from_secs(31);
            set_time(&handle, now);
        }
        std::thread::sleep(Duration::from_millis(5));
    };
    // 31 s steps reach the 60 s stall window at the third denial.
    assert!(stall.consecutive_memory_denials >= 3, "{stall:?}");
    assert!(stall.capacity_below_checkpoint_floor);
    // The frozen clock keeps the owner deferred: once a started round has
    // been refused, it holds no governor memory at all.
    let deadline = std::time::Instant::now() + Duration::from_secs(30);
    while governor.snapshot().admitted_memory_bytes != 0 {
        assert!(
            std::time::Instant::now() < deadline,
            "{:?}",
            governor.snapshot()
        );
        std::thread::sleep(Duration::from_millis(5));
    }
    for id in 0..4 {
        write(&handle, id);
    }
    let stalled = handle.automatic_checkpoint_stall().unwrap().unwrap();
    assert!(stalled.stalled);
    assert!(stalled.consecutive_memory_denials >= stall.consecutive_memory_denials);
    // Recovered: a completed checkpoint clears the stall. Explicit
    // checkpoints reserve the working-memory floor, above this 3 MiB
    // governor, so they are refused at once and not retryably (#2070); the
    // test publishes the way an exempt schema checkpoint does.
    assert!(matches!(
        handle.checkpoint(),
        Err(HawDBError::RuntimeAdmissionRefused(ref refusal)) if !refusal.retryable
    ));
    assert!(matches!(
        handle
            .write_store()
            .unwrap()
            .graph_mut()
            .database_mut()
            .checkpoint(),
        Err(HawDBError::RuntimeAdmissionRefused(ref refusal)) if !refusal.retryable
    ));
    handle
        .write_store()
        .unwrap()
        .graph_mut()
        .database_mut()
        .checkpoint_exempt_for_test()
        .unwrap();
    write(&handle, 4);
    let recovered = handle.automatic_checkpoint_stall().unwrap().unwrap();
    assert!(!recovered.stalled, "{recovered:?}");
    assert_eq!(recovered.consecutive_memory_denials, 0);
    assert!(recovered.stalled_since.is_none());
    assert!(recovered.capacity_below_checkpoint_floor);
    assert_eq!(count(&handle, "Denied"), Value::Int(2048));
    assert_eq!(count(&handle, "Foreground"), Value::Int(5));
    drop(handle);
    let mut reopened = Database::open(&directory.0).unwrap();
    assert_eq!(
        reopened
            .query("MATCH (n:Denied) RETURN n.id")
            .unwrap()
            .rows
            .len(),
        2048
    );
    assert_eq!(
        reopened
            .query("MATCH (n:Foreground) RETURN n.id")
            .unwrap()
            .rows
            .len(),
        5
    );
}

#[test]
fn handle_reports_capacity_against_checkpoint_floor() {
    let (_small_directory, small, _) = open(3 * 1024 * 1024, 1);
    assert!(
        small
            .automatic_checkpoint_stall()
            .unwrap()
            .unwrap()
            .capacity_below_checkpoint_floor
    );
    let (_large_directory, large, _) = open(64 * 1024 * 1024, 1);
    let stall = large.automatic_checkpoint_stall().unwrap().unwrap();
    assert!(!stall.capacity_below_checkpoint_floor);
    assert!(!stall.stalled);
    assert_eq!(stall.consecutive_memory_denials, 0);
}

/// The capacity flag is a configuration fact: a handle reports it right
/// after open, before any automatic checkpoint attempt (#2081).
#[test]
fn handle_reports_capacity_below_floor_at_open_before_any_attempt() {
    for (bytes, below) in [
        (crate::CHECKPOINT_WORKING_MEMORY_FLOOR_BYTES - 1, true),
        (
            crate::CHECKPOINT_WORKING_MEMORY_FLOOR_BYTES + 1024 * 1024,
            false,
        ),
    ] {
        let directory = Directory(std::env::temp_dir().join(format!(
            "hawdb-2081-open-{}",
            hawdb_core::generate_uuidv7().unwrap()
        )));
        std::fs::create_dir_all(&directory.0).unwrap();
        let database = Database::open_with_config(
            &directory.0,
            DatabaseConfig {
                // Nothing triggers a checkpoint attempt during the test.
                automatic_checkpoint_max_age: Duration::from_secs(3600),
                ..DatabaseConfig::default()
            },
        )
        .unwrap();
        let graph = EmbeddedGraph::from_database_with_runtime_governor(
            database,
            GraphMode::WritableCutover,
            governor(bytes),
        );
        let handle = EmbeddedStoreHandle::new(EmbeddedStore::new(graph, None)).unwrap();
        let stall = handle.automatic_checkpoint_stall().unwrap().unwrap();
        assert_eq!(stall.capacity_below_checkpoint_floor, below);
        assert_eq!(stall.budget_below_checkpoint_floor, below);
        assert_eq!(stall.consecutive_memory_denials, 0);
        let report = handle
            .read_store()
            .unwrap()
            .graph
            .database()
            .automatic_checkpoint_report()
            .unwrap()
            .unwrap();
        assert_eq!(report.planning_scans, 0);
        assert_eq!(report.deferred_attempts, 0);
        assert!(report.preparation_admission_denial.is_none());
    }
}
