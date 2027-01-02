// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

//! Applying a schema migration registry to an open store through the shared
//! handle: maintenance admission first, then the exclusive write access, one
//! all-or-nothing batch, the post-schema checkpoint on out-of-core stores
//! (#2030) and a typed refusal on read-only handles.

use super::*;
use crate::store::StorageResidencyMode;
use crate::{
    EmbeddedReadSnapshotBudget, SchemaMigration, SchemaMigrationApplyReport,
    SchemaMigrationRegistry,
};
use hawdb_core::{RuntimeCancellationReason, RuntimeCancellationToken, RuntimeTaskContext};
use hawdb_qos::{
    IoConcurrencyBudget, RuntimeGovernor, RuntimeGovernorConfig, RuntimeMemorySnapshot,
    RuntimePermit, RuntimeResourceBudget, RuntimeResourceSnapshot, RuntimeWorkRequest,
};
use std::num::NonZeroUsize;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{mpsc, Arc, Barrier};
use std::thread;
use std::time::{Duration, Instant};

const OWNER: &str = "nowledge.mem";
const NODES: i64 = 64;
/// Bound for anything that should happen promptly.
const PROMPT: Duration = Duration::from_secs(20);

struct Root(std::path::PathBuf);

impl Root {
    fn new(name: &str) -> Self {
        let path = unique_embedded_store_test_dir(name);
        std::fs::create_dir_all(&path).unwrap();
        Self(path)
    }

    fn graph(&self) -> std::path::PathBuf {
        self.0.join("graph")
    }
}

impl Drop for Root {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn registry() -> SchemaMigrationRegistry {
    SchemaMigrationRegistry::new(
        OWNER,
        [
            SchemaMigration::new(
                1,
                "create_memory_audit",
                ["CREATE TABLE memory_audit (id TEXT PRIMARY KEY)"],
            ),
            SchemaMigration::new(2, "index_memory_keys", Vec::<String>::new())
                .with_cypher(["CREATE INDEX ON :Memory(k)"]),
        ],
    )
}

fn config(residency: StorageResidencyMode) -> DatabaseConfig {
    let mut config = DatabaseConfig {
        storage_residency_mode: residency,
        // Only an explicit checkpoint may build the index projection.
        automatic_checkpoint_max_age: Duration::from_secs(3600),
        max_read_result_rows: Some(1024),
        max_read_result_payload_bytes: Some(1 << 20),
        ..DatabaseConfig::default()
    };
    config.runtime_capabilities.background_maintenance = false;
    config
}

fn options(
    root: &Root,
    mode: GraphMode,
    residency: StorageResidencyMode,
) -> EmbeddedStoreOpenOptions {
    let mut options = EmbeddedStoreOpenOptions::graph_only(root.graph(), mode);
    options.database_config = Some(config(residency));
    options
}

fn open(root: &Root, mode: GraphMode, residency: StorageResidencyMode) -> EmbeddedStoreHandle {
    EmbeddedStoreHandle::open_with_options(options(root, mode, residency))
        .unwrap()
        .0
}

fn open_with_governor(root: &Root, governor: &RuntimeGovernor) -> EmbeddedStoreHandle {
    EmbeddedStoreHandle::open_with_options_and_runtime_governor(
        options(
            root,
            GraphMode::WritableCutover,
            StorageResidencyMode::OutOfCore,
        ),
        governor.clone(),
    )
    .unwrap()
    .0
}

fn create_memories(handle: &EmbeddedStoreHandle) {
    let rows = (0..NODES)
        .map(|id| {
            Value::Map(BTreeMap::from([
                ("id".to_string(), Value::Int(id)),
                ("k".to_string(), Value::String(format!("k{}", id % 8))),
            ]))
        })
        .collect();
    handle
        .query_with_params_with_report(
            "UNWIND $rows AS r CREATE (:Memory {id: r.id, k: r.k})",
            &BTreeMap::from([("rows".to_string(), Value::List(rows))]),
        )
        .unwrap();
}

/// A checkpointed base of `NODES` `:Memory` nodes, closed again.
fn seeded(name: &str) -> Root {
    let root = Root::new(name);
    let handle = open(
        &root,
        GraphMode::WritableCutover,
        StorageResidencyMode::Materialized,
    );
    create_memories(&handle);
    handle.checkpoint().unwrap();
    root
}

/// A one-CPU host: every maintenance admission needs the single CPU slot.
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

fn hold_cpu(governor: &RuntimeGovernor) -> RuntimePermit {
    governor
        .try_admit(RuntimeWorkRequest::foreground_query(0, 0).with_blocking(false))
        .unwrap()
}

fn apply(
    handle: &EmbeddedStoreHandle,
    context: &RuntimeTaskContext,
) -> crate::Result<SchemaMigrationApplyReport> {
    handle.apply_schema_migration_registry_context(&registry(), context)
}

fn applied(report: &SchemaMigrationApplyReport) -> &[u64] {
    &report.registries[0].applied_versions
}

/// The installed version of `OWNER`.
fn installed(handle: &EmbeddedStoreHandle) -> u64 {
    handle
        .write_store()
        .unwrap()
        .graph_mut()
        .database_mut()
        .system_schema_status(&[registry()])
        .unwrap()
        .into_iter()
        .find(|status| status.owner == OWNER)
        .unwrap()
        .installed_version
}

fn uses_key_index(handle: &EmbeddedStoreHandle) -> bool {
    let plan = handle
        .query_with_report("EXPLAIN MATCH (m:Memory {k: 'k3'}) RETURN m.id AS id")
        .unwrap()
        .output;
    !format!("{:?}", plan.rows).contains("SeqNodeScan")
}

fn count_k3(handle: &EmbeddedStoreHandle) -> crate::Result<i64> {
    handle.with_bounded_read_snapshot(budget(), |snapshot| {
        let output = snapshot.query_cypher(
            "MATCH (m:Memory {k: 'k3'}) RETURN count(m) AS n",
            &BTreeMap::new(),
            1,
        )?;
        match output.rows.first().and_then(|row| row.value(0)) {
            Some(Value::Int(count)) => Ok(*count),
            other => panic!("unexpected count row {other:?}"),
        }
    })
}

fn budget() -> EmbeddedReadSnapshotBudget {
    EmbeddedReadSnapshotBudget {
        max_rows: 4,
        max_payload_bytes: 4096,
    }
}

fn audit_table_exists(handle: &EmbeddedStoreHandle) -> bool {
    handle
        .with_bounded_read_snapshot(budget(), |snapshot| {
            snapshot.query_sql("SELECT COUNT(*) AS n FROM memory_audit", &[], 1)
        })
        .is_ok()
}

fn unserved(handle: &EmbeddedStoreHandle) -> Vec<crate::UnservedGraphPropertyIndex> {
    handle
        .storage_residency_report()
        .unwrap()
        .unserved_graph_property_indexes
}

#[test]
fn out_of_core_apply_builds_the_index_projection_and_reapply_is_a_no_op() {
    let root = seeded("system_schema_handle_out_of_core");
    let handle = open(
        &root,
        GraphMode::WritableCutover,
        StorageResidencyMode::OutOfCore,
    );
    assert!(handle.storage_residency_report().unwrap().out_of_core);
    assert!(!uses_key_index(&handle));

    let report = apply(&handle, &RuntimeTaskContext::default()).unwrap();
    assert_eq!(applied(&report), [1, 2]);
    assert_eq!(report.registries[0].previous_version, 0);
    assert_eq!(report.registries[0].current_version, 2);
    assert!(report.applied_any());
    assert!(report.checkpointed, "{report:?}");
    // The persistent projection is published: seeks serve the new index.
    assert_eq!(unserved(&handle), Vec::new());
    assert!(uses_key_index(&handle));
    assert!(audit_table_exists(&handle));
    assert_eq!(count_k3(&handle).unwrap(), NODES / 8);

    let epoch = handle
        .read_store()
        .unwrap()
        .graph
        .database()
        .commit_epoch()
        .unwrap();
    let again = apply(&handle, &RuntimeTaskContext::default()).unwrap();
    assert!(applied(&again).is_empty());
    assert!(!again.applied_any());
    assert!(!again.checkpointed);
    assert_eq!(again.registries[0].previous_version, 2);
    assert_eq!(
        handle
            .read_store()
            .unwrap()
            .graph
            .database()
            .commit_epoch()
            .unwrap(),
        epoch
    );
    drop(handle);

    // Durable across reopen.
    let handle = open(
        &root,
        GraphMode::WritableCutover,
        StorageResidencyMode::OutOfCore,
    );
    assert_eq!(installed(&handle), 2);
    assert!(uses_key_index(&handle));
    assert_eq!(unserved(&handle), Vec::new());
}

/// Resident stores serve an index from memory: no post-schema checkpoint.
#[test]
fn resident_and_in_memory_apply_needs_no_checkpoint() {
    let root = seeded("system_schema_handle_resident");
    let durable = open(
        &root,
        GraphMode::WritableCutover,
        StorageResidencyMode::Materialized,
    );
    let in_memory = EmbeddedStoreHandle::new(EmbeddedStore::new(
        EmbeddedGraph::from_database(
            Database::new_with_config(config(StorageResidencyMode::Materialized)),
            GraphMode::WritableCutover,
        ),
        None,
    ))
    .unwrap();
    create_memories(&in_memory);
    for handle in [&durable, &in_memory] {
        assert!(!handle.storage_residency_report().unwrap().out_of_core);
        let report = apply(handle, &RuntimeTaskContext::default()).unwrap();
        assert_eq!(applied(&report), [1, 2]);
        assert!(!report.checkpointed, "{report:?}");
        assert!(uses_key_index(handle));
        assert_eq!(unserved(handle), Vec::new());
        assert!(applied(&apply(handle, &RuntimeTaskContext::default()).unwrap()).is_empty());
    }
}

#[test]
fn read_only_handle_refuses_a_pending_migration_and_writes_nothing() {
    let root = seeded("system_schema_handle_read_only");
    let version_one = SchemaMigrationRegistry::new(OWNER, [registry().migrations()[0].clone()]);
    {
        let handle = open(
            &root,
            GraphMode::WritableCutover,
            StorageResidencyMode::OutOfCore,
        );
        handle
            .apply_schema_migration_registry_context(&version_one, &RuntimeTaskContext::default())
            .unwrap();
    }
    {
        let handle = open(
            &root,
            GraphMode::ShadowReadOnly,
            StorageResidencyMode::OutOfCore,
        );
        let epoch = handle
            .read_store()
            .unwrap()
            .graph
            .database()
            .commit_epoch()
            .unwrap();
        // Nothing pending: the report, with nothing applied.
        let report = handle
            .apply_schema_migration_registry_context(&version_one, &RuntimeTaskContext::default())
            .unwrap();
        assert!(applied(&report).is_empty());
        assert_eq!(report.registries[0].current_version, 1);
        assert!(!report.checkpointed);
        // Migration 2 is pending: refused before anything is written.
        let error = apply(&handle, &RuntimeTaskContext::default()).unwrap_err();
        assert!(
            matches!(
                error,
                HawDBError::ReadOnly {
                    operation: "apply_schema_migration_registry"
                }
            ),
            "{error:?}"
        );
        assert_eq!(
            handle
                .read_store()
                .unwrap()
                .graph
                .database()
                .commit_epoch()
                .unwrap(),
            epoch
        );
        assert!(!uses_key_index(&handle));
        // The handle stays usable.
        assert_eq!(count_k3(&handle).unwrap(), NODES / 8);
    }
    let handle = open(
        &root,
        GraphMode::WritableCutover,
        StorageResidencyMode::OutOfCore,
    );
    assert_eq!(installed(&handle), 1, "migration 2 is still pending");
    assert!(!uses_key_index(&handle));
    assert_eq!(
        applied(&apply(&handle, &RuntimeTaskContext::default()).unwrap()),
        [2]
    );
}

#[test]
fn refused_admission_applies_nothing_and_never_waits_unboundedly() {
    let root = seeded("system_schema_handle_refused");
    let governor = one_cpu_governor();
    let handle = open_with_governor(&root, &governor);
    let held = hold_cpu(&governor);

    // The default context refuses at once.
    let error = apply(&handle, &RuntimeTaskContext::default()).unwrap_err();
    let HawDBError::RuntimeAdmissionRefused(refusal) = error else {
        panic!("expected an admission refusal, got {error:?}");
    };
    assert!(refusal.retryable);
    assert_eq!(refusal.waited, None);

    // A bounded wait ends with the typed refusal and the time queued.
    let wait = Duration::from_millis(30);
    let started = Instant::now();
    let error = apply(
        &handle,
        &RuntimeTaskContext::default().with_admission_wait(wait),
    )
    .unwrap_err();
    let elapsed = started.elapsed();
    let HawDBError::RuntimeAdmissionRefused(refusal) = error else {
        panic!("expected an admission refusal, got {error:?}");
    };
    assert!(
        elapsed >= wait,
        "admission wait returned before its deadline: elapsed={elapsed:?}, wait={wait:?}"
    );
    let waited = refusal
        .waited
        .expect("expired wait refusal must report time spent queued");
    assert!(
        waited <= elapsed,
        "reported queued time {waited:?} cannot exceed elapsed call duration {elapsed:?}"
    );
    assert!(elapsed < PROMPT);

    drop(held);
    assert_eq!(installed(&handle), 0);
    assert!(!audit_table_exists(&handle));
    let report = apply(&handle, &RuntimeTaskContext::default()).unwrap();
    assert_eq!(applied(&report), [1, 2]);
    assert!(report.checkpointed);
}

#[test]
fn cancelled_or_expired_context_applies_nothing() {
    let root = seeded("system_schema_handle_stopped");
    let handle = open(
        &root,
        GraphMode::WritableCutover,
        StorageResidencyMode::OutOfCore,
    );
    let token = RuntimeCancellationToken::new();
    token.cancel();
    assert!(matches!(
        apply(&handle, &RuntimeTaskContext::without_deadline(token)),
        Err(HawDBError::RuntimeTaskStopped(
            RuntimeCancellationReason::Cancelled
        ))
    ));
    assert!(matches!(
        apply(&handle, &RuntimeTaskContext::with_timeout(Duration::ZERO)),
        Err(HawDBError::RuntimeTaskStopped(
            RuntimeCancellationReason::DeadlineExceeded
        ))
    ));
    // A deadline that passes while queued for admission stops the wait.
    let governor = one_cpu_governor();
    drop(handle);
    let handle = open_with_governor(&root, &governor);
    let held = hold_cpu(&governor);
    assert!(matches!(
        apply(
            &handle,
            &RuntimeTaskContext::with_timeout(Duration::from_millis(30))
                .with_admission_wait(Duration::MAX),
        ),
        Err(HawDBError::RuntimeTaskStopped(
            RuntimeCancellationReason::DeadlineExceeded
        ))
    ));
    drop(held);
    assert_eq!(installed(&handle), 0);
    assert!(!audit_table_exists(&handle));
    assert!(!uses_key_index(&handle));
}

/// Admission comes first: a call queued for admission holds neither the
/// store guard nor the exclusive database lease, so a writer still commits.
#[test]
fn queued_apply_does_not_block_writers() {
    let root = seeded("system_schema_handle_queued");
    let governor = one_cpu_governor();
    let handle = open_with_governor(&root, &governor);
    let held = hold_cpu(&governor);
    let applier = thread::spawn({
        let handle = handle.clone();
        move || {
            apply(
                &handle,
                &RuntimeTaskContext::default().with_admission_wait(PROMPT),
            )
        }
    });
    let started = Instant::now();
    while governor.snapshot().queued_admission_waiters < 1 {
        assert!(!applier.is_finished(), "{:?}", applier.join().unwrap());
        assert!(started.elapsed() < PROMPT, "apply never queued");
        thread::yield_now();
    }
    let (sender, receiver) = mpsc::channel();
    let writer = thread::spawn({
        let handle = handle.clone();
        move || {
            // The same exclusive write access the apply takes after admission.
            let mut store = handle.write_store().unwrap();
            store
                .graph_mut()
                .database_mut()
                .query("CREATE (:Memory {id: 1000, k: 'k3'})")
                .unwrap();
            drop(store);
            sender.send(()).unwrap();
        }
    });
    receiver
        .recv_timeout(PROMPT)
        .expect("a queued apply blocked the write access");
    writer.join().unwrap();
    assert!(!applier.is_finished());
    drop(held);
    let report = applier.join().unwrap().unwrap();
    assert_eq!(applied(&report), [1, 2]);
    assert!(report.admission_wait > Duration::ZERO, "{report:?}");
    assert!(report.write_lock_held > Duration::ZERO, "{report:?}");
    // The write that ran while the apply queued was indexed too.
    assert_eq!(count_k3(&handle).unwrap(), NODES / 8 + 1);
}

/// Two maintenance threads apply the same registry: exactly one applies it,
/// the other skips it or gets the typed busy refusal, never a lock timeout,
/// and the index is built once.
#[test]
fn concurrent_applies_build_the_index_once() {
    let root = seeded("system_schema_handle_concurrent_apply");
    let handle = open(
        &root,
        GraphMode::WritableCutover,
        StorageResidencyMode::OutOfCore,
    );
    let barrier = Arc::new(Barrier::new(2));
    let results = (0..2)
        .map(|_| {
            let handle = handle.clone();
            let barrier = Arc::clone(&barrier);
            thread::spawn(move || {
                barrier.wait();
                apply(
                    &handle,
                    &RuntimeTaskContext::default().with_admission_wait(PROMPT),
                )
            })
        })
        .collect::<Vec<_>>()
        .into_iter()
        .map(|thread| thread.join().unwrap())
        .collect::<Vec<_>>();
    let mut applying = 0;
    for result in &results {
        match result {
            Ok(report) if applied(report) == [1, 2] => applying += 1,
            Ok(report) => {
                assert!(applied(report).is_empty(), "{report:?}");
                assert!(!report.checkpointed, "{report:?}");
                assert_eq!(report.registries[0].previous_version, 2);
            }
            Err(HawDBError::BranchBusy {
                resource: "schema migration apply in progress",
                ..
            }) => {}
            Err(error) => panic!("unexpected error {error:?}"),
        }
    }
    assert_eq!(applying, 1, "{results:?}");
    assert_eq!(installed(&handle), 2);
    assert!(uses_key_index(&handle));
    assert_eq!(unserved(&handle), Vec::new());
    assert_eq!(count_k3(&handle).unwrap(), NODES / 8);
}

/// A call made while another apply is in progress is refused at once with the
/// typed busy error: before admission (it never queues), holding no lock and
/// applying nothing. The guard is released when the first call returns.
#[test]
fn apply_in_progress_refuses_a_second_call_immediately() {
    let root = seeded("system_schema_handle_busy");
    let governor = one_cpu_governor();
    let handle = open_with_governor(&root, &governor);
    let held = hold_cpu(&governor);
    let first = thread::spawn({
        let handle = handle.clone();
        move || {
            apply(
                &handle,
                &RuntimeTaskContext::default().with_admission_wait(PROMPT),
            )
        }
    });
    let started = Instant::now();
    while governor.snapshot().queued_admission_waiters < 1 {
        assert!(!first.is_finished(), "{:?}", first.join().unwrap());
        assert!(started.elapsed() < PROMPT, "apply never queued");
        thread::yield_now();
    }
    // Another clone, a long admission wait: still refused at once.
    let second = handle.clone();
    let refused_at = Instant::now();
    let error = apply(
        &second,
        &RuntimeTaskContext::default().with_admission_wait(PROMPT),
    )
    .unwrap_err();
    assert!(
        matches!(
            error,
            HawDBError::BranchBusy {
                resource: "schema migration apply in progress",
                ..
            }
        ),
        "{error:?}"
    );
    assert!(refused_at.elapsed() < PROMPT);
    assert_eq!(governor.snapshot().queued_admission_waiters, 1);
    assert_eq!(installed(&handle), 0);
    drop(held);
    assert_eq!(applied(&first.join().unwrap().unwrap()), [1, 2]);
    // Released: a retry finds the migrations applied and skips them.
    let retry = apply(&second, &RuntimeTaskContext::default()).unwrap();
    assert!(applied(&retry).is_empty());
    // Released on an error path after it was taken (a refused admission).
    let held = hold_cpu(&governor);
    assert!(matches!(
        apply(&handle, &RuntimeTaskContext::default()),
        Err(HawDBError::RuntimeAdmissionRefused(_))
    ));
    drop(held);
    assert!(applied(&apply(&second, &RuntimeTaskContext::default()).unwrap()).is_empty());
}

/// Readers on other threads keep succeeding while the registry applies and
/// see either the state before or after it, never a partial one.
#[test]
fn concurrent_readers_see_before_or_after_state() {
    let root = seeded("system_schema_handle_concurrent_reads");
    let handle = open(
        &root,
        GraphMode::WritableCutover,
        StorageResidencyMode::OutOfCore,
    );
    let stop = Arc::new(AtomicBool::new(false));
    let reads = Arc::new(AtomicUsize::new(0));
    let readers = (0..2)
        .map(|_| {
            let handle = handle.clone();
            let stop = Arc::clone(&stop);
            let reads = Arc::clone(&reads);
            thread::spawn(move || {
                while !stop.load(Ordering::Acquire) || reads.load(Ordering::Acquire) < 4 {
                    match count_k3(&handle) {
                        Ok(count) => assert_eq!(count, NODES / 8),
                        // A read racing the apply may be refused admission.
                        Err(HawDBError::RuntimeAdmissionRefused(_)) => continue,
                        Err(error) => panic!("read failed: {error:?}"),
                    }
                    reads.fetch_add(1, Ordering::AcqRel);
                }
            })
        })
        .collect::<Vec<_>>();
    while reads.load(Ordering::Acquire) == 0 {
        thread::yield_now();
    }
    let report = apply(
        &handle,
        &RuntimeTaskContext::default().with_admission_wait(PROMPT),
    )
    .unwrap();
    stop.store(true, Ordering::Release);
    for reader in readers {
        reader.join().unwrap();
    }
    assert_eq!(applied(&report), [1, 2]);
    assert!(report.checkpointed);
    assert!(uses_key_index(&handle));
}

/// A migration step that fails at execution rolls the whole batch back: no
/// DDL, no migration record, the handle stays usable, and a corrected
/// registry later applies every migration from scratch.
#[test]
fn failing_migration_rolls_back_the_whole_batch() {
    let root = seeded("system_schema_handle_failing");
    let handle = open(
        &root,
        GraphMode::WritableCutover,
        StorageResidencyMode::OutOfCore,
    );
    let first = SchemaMigration::new(
        1,
        "index_memory_keys",
        ["CREATE TABLE memory_audit (id TEXT PRIMARY KEY)"],
    )
    .with_cypher(["CREATE INDEX ON :Memory(k)"]);
    // Valid on its own, but the table already exists inside the batch.
    let failing = SchemaMigrationRegistry::new(
        OWNER,
        [
            first.clone(),
            SchemaMigration::new(
                2,
                "duplicate_audit",
                ["CREATE TABLE memory_audit (id TEXT PRIMARY KEY)"],
            ),
        ],
    );
    let epoch = handle
        .read_store()
        .unwrap()
        .graph
        .database()
        .commit_epoch()
        .unwrap();
    assert!(handle
        .apply_schema_migration_registry_context(&failing, &RuntimeTaskContext::default())
        .is_err());
    assert_eq!(
        handle
            .read_store()
            .unwrap()
            .graph
            .database()
            .commit_epoch()
            .unwrap(),
        epoch
    );
    assert_eq!(installed(&handle), 0);
    assert!(!audit_table_exists(&handle));
    assert!(!uses_key_index(&handle));
    // Still usable for reads and writes.
    handle
        .query_with_report("CREATE (:Memory {id: 1000, k: 'k3'})")
        .unwrap();
    assert_eq!(count_k3(&handle).unwrap(), NODES / 8 + 1);

    let fixed = SchemaMigrationRegistry::new(
        OWNER,
        [
            first,
            SchemaMigration::new(
                2,
                "create_memory_notes",
                ["CREATE TABLE memory_notes (id TEXT PRIMARY KEY)"],
            ),
        ],
    );
    let report = handle
        .apply_schema_migration_registry_context(&fixed, &RuntimeTaskContext::default())
        .unwrap();
    assert_eq!(applied(&report), [1, 2]);
    assert!(report.checkpointed);
    assert!(audit_table_exists(&handle));
    assert!(uses_key_index(&handle));
    assert_eq!(unserved(&handle), Vec::new());
    assert_eq!(count_k3(&handle).unwrap(), NODES / 8 + 1);
}

/// A post-schema checkpoint that fails after the migrations committed is not
/// a failed apply: the call returns `Ok` with the migrations applied,
/// `checkpointed == false` and the typed failure, and the next call publishes
/// the projection.
#[test]
fn checkpoint_failure_after_commit_is_reported_and_retried() {
    let root = seeded("system_schema_handle_checkpoint_failure");
    let handle = open(
        &root,
        GraphMode::WritableCutover,
        StorageResidencyMode::OutOfCore,
    );
    let report = {
        let _fail = crate::api::FailSystemSchemaCheckpoint::arm(1);
        apply(&handle, &RuntimeTaskContext::default()).unwrap()
    };
    assert_eq!(applied(&report), [1, 2], "{report:?}");
    assert!(report.applied_any());
    assert!(!report.checkpointed, "{report:?}");
    assert!(
        matches!(&report.checkpoint_error, Some(HawDBError::Execution(message)) if message.contains("injected")),
        "{report:?}"
    );
    assert_eq!(installed(&handle), 2);
    assert!(audit_table_exists(&handle));
    assert!(
        !unserved(&handle).is_empty(),
        "the projection is not published yet"
    );

    let retry = apply(&handle, &RuntimeTaskContext::default()).unwrap();
    assert!(applied(&retry).is_empty(), "{retry:?}");
    assert!(retry.checkpointed, "{retry:?}");
    assert_eq!(retry.checkpoint_error, None);
    assert_eq!(unserved(&handle), Vec::new());
    assert!(uses_key_index(&handle));
}

// --- One admission for the apply and its post-schema checkpoint (#2070) ---

/// A pinned governor with `cpus` CPUs, `foreground_io_depth` Foreground I/O
/// slots and a memory capacity and budget of `capacity` bytes.
fn pinned_governor(cpus: usize, foreground_io_depth: usize, capacity: u64) -> RuntimeGovernor {
    let governor = RuntimeGovernor::new(
        RuntimeGovernorConfig {
            // Handle queries reserve the read and mutation result ceilings.
            result_budget_bytes: 128 << 20,
            ..RuntimeGovernorConfig::shared_host()
        },
        RuntimeResourceSnapshot::from_parts(
            RuntimeResourceBudget::from_limits(NonZeroUsize::new(cpus).unwrap(), None, None),
            RuntimeMemorySnapshot::from_limits(
                Some(4 * capacity),
                Some(4 * capacity),
                None,
                None,
                None,
            ),
        ),
        IoConcurrencyBudget::new(foreground_io_depth, 1),
    );
    governor.pin_resources();
    assert_eq!(governor.snapshot().limits.memory_capacity_bytes, capacity);
    governor
}

/// Resizes a [`pinned_governor`] to `capacity` bytes.
fn resize(governor: &RuntimeGovernor, cpus: usize, capacity: u64) {
    governor.update_resources(RuntimeResourceSnapshot::from_parts(
        RuntimeResourceBudget::from_limits(NonZeroUsize::new(cpus).unwrap(), None, None),
        RuntimeMemorySnapshot::from_limits(
            Some(4 * capacity),
            Some(4 * capacity),
            None,
            None,
            None,
        ),
    ));
    assert_eq!(governor.snapshot().limits.memory_capacity_bytes, capacity);
}

/// The apply's requirement on a default configuration: the checkpoint
/// working-memory floor alone (no fixed `blocking_operator_bytes` migration
/// share, #2101).
fn apply_requirement() -> u64 {
    crate::CHECKPOINT_WORKING_MEMORY_FLOOR_BYTES
}

fn commit_epoch(handle: &EmbeddedStoreHandle) -> u64 {
    handle
        .read_store()
        .unwrap()
        .graph
        .database()
        .commit_epoch()
        .unwrap()
}

/// Nothing of the registry was applied: no record, no table, no index.
fn assert_nothing_applied(handle: &EmbeddedStoreHandle, epoch: u64) {
    assert_eq!(commit_epoch(handle), epoch);
    assert_eq!(installed(handle), 0);
    assert!(!audit_table_exists(handle));
    assert!(!uses_key_index(handle));
}

fn admission_refusal(error: HawDBError) -> hawdb_core::RuntimeAdmissionRefusal {
    match error {
        HawDBError::RuntimeAdmissionRefused(refusal) => refusal,
        other => panic!("expected an admission refusal, got {other:?}"),
    }
}

/// `schema_migration_apply_capacity_required_bytes` is the exact refusal
/// line of the apply's single admission: one byte below it the apply is
/// refused at once, non-retryably, applying nothing; at it the apply is
/// admitted, applies and checkpoints.
#[test]
fn apply_capacity_requirement_is_the_refusal_line() {
    let required = apply_requirement();
    let root = seeded("system_schema_handle_requirement");
    let governor = pinned_governor(4, 2, required - 1);
    let handle = open_with_governor(&root, &governor);
    assert_eq!(
        handle
            .schema_migration_apply_capacity_required_bytes()
            .unwrap(),
        required
    );
    // Matches a plain explicit checkpoint: no fixed migration share (#2101).
    assert_eq!(
        required,
        handle.explicit_checkpoint_capacity_required_bytes()
    );
    let epoch = commit_epoch(&handle);
    let started = Instant::now();
    let refusal = admission_refusal(
        apply(
            &handle,
            &RuntimeTaskContext::default().with_admission_wait(PROMPT),
        )
        .unwrap_err(),
    );
    assert!(started.elapsed() < Duration::from_secs(5), "never queued");
    assert_eq!(refusal.code, "memory_saturated");
    assert!(!refusal.retryable, "{refusal:?}");
    assert_eq!(refusal.waited, None);
    assert_eq!(refusal.requested, required);
    assert_eq!(refusal.available, required - 1);
    assert_eq!(governor.snapshot().queued_admission_waiters, 0);
    assert_nothing_applied(&handle, epoch);
    drop(handle);

    let governor = pinned_governor(4, 2, required);
    let handle = open_with_governor(&root, &governor);
    let report = apply(&handle, &RuntimeTaskContext::default()).unwrap();
    assert_eq!(applied(&report), [1, 2]);
    assert!(report.checkpointed, "{report:?}");
    let memory_report = handle
        .read_store()
        .unwrap()
        .graph
        .database()
        .synchronous_schema_checkpoint_memory_report();
    assert!(
        memory_report.explicit_last_peak_bytes > 0,
        "expected incremental working-memory charge during apply: {memory_report:?}"
    );
    assert_eq!(unserved(&handle), Vec::new());
    assert!(uses_key_index(&handle));
}

/// Under memory pressure (other work holds the governor's memory, capacity
/// suffices) the apply is refused retryably before writing anything, and
/// applies and checkpoints once the memory is free.
#[test]
fn apply_under_memory_pressure_is_refused_retryably_and_applies_nothing() {
    let required = apply_requirement();
    let capacity = required + (16 << 20);
    let root = seeded("system_schema_handle_memory_pressure");
    let governor = pinned_governor(4, 2, capacity);
    let handle = open_with_governor(&root, &governor);
    let epoch = commit_epoch(&handle);
    // Leaves less than the requirement free.
    let crowd = governor
        .try_admit(RuntimeWorkRequest::foreground_query(32 << 20, 0).with_blocking(false))
        .unwrap();
    let wait = Duration::from_millis(30);
    let started = Instant::now();
    let refusal = admission_refusal(
        apply(
            &handle,
            &RuntimeTaskContext::default().with_admission_wait(wait),
        )
        .unwrap_err(),
    );
    let elapsed = started.elapsed();
    assert_eq!(refusal.code, "memory_saturated");
    assert!(refusal.retryable, "{refusal:?}");
    // The deadline is set before queueing begins, so `waited` can be shorter
    // than `wait` under scheduling jitter while `elapsed >= wait` proves the
    // call waited through its deadline and `waited.is_some()` proves it queued.
    assert!(
        elapsed >= wait,
        "admission wait returned before its deadline: elapsed={elapsed:?}, wait={wait:?}, {refusal:?}"
    );
    let waited = refusal
        .waited
        .expect("expired wait refusal must report time spent queued");
    assert!(
        waited <= elapsed,
        "reported queued time {waited:?} cannot exceed elapsed call duration {elapsed:?}, {refusal:?}"
    );
    // The default context refuses at once.
    let refusal = admission_refusal(apply(&handle, &RuntimeTaskContext::default()).unwrap_err());
    assert!(refusal.retryable, "{refusal:?}");
    assert_eq!(refusal.waited, None);
    assert_nothing_applied(&handle, epoch);
    assert!(!handle.storage_handle_poisoned().unwrap());

    drop(crowd);
    let report = apply(&handle, &RuntimeTaskContext::default()).unwrap();
    assert_eq!(applied(&report), [1, 2]);
    assert!(report.checkpointed, "{report:?}");
    let memory_report = handle
        .read_store()
        .unwrap()
        .graph
        .database()
        .synchronous_schema_checkpoint_memory_report();
    assert!(
        memory_report.explicit_last_peak_bytes > 0,
        "expected incremental working-memory charge during apply: {memory_report:?}"
    );
    assert_eq!(unserved(&handle), Vec::new());
    assert!(uses_key_index(&handle));
}

/// The apply and its post-schema checkpoint make exactly one governor
/// admission: the checkpoint runs under the apply's admission.
#[test]
fn writable_apply_admits_exactly_once() {
    let root = seeded("system_schema_handle_admits_once");
    let governor = pinned_governor(4, 2, 2 << 30);
    let handle = open_with_governor(&root, &governor);
    let trace = hawdb_core::RuntimeAdmissionTrace::new();
    let explicit_runs = handle
        .read_store()
        .unwrap()
        .graph
        .database()
        .synchronous_schema_checkpoint_memory_report()
        .explicit_runs;
    let before = governor.snapshot().admissions;
    let report = apply(
        &handle,
        &RuntimeTaskContext::default()
            .with_admission_wait(PROMPT)
            .with_admission_trace(trace.clone()),
    )
    .unwrap();
    assert_eq!(applied(&report), [1, 2]);
    assert!(report.checkpointed, "{report:?}");
    assert_eq!(governor.snapshot().admissions, before + 1);
    assert_eq!(trace.admissions(), 1);
    // The checkpoint ran as an admitted explicit checkpoint.
    assert_eq!(
        handle
            .read_store()
            .unwrap()
            .graph
            .database()
            .synchronous_schema_checkpoint_memory_report()
            .explicit_runs,
        explicit_runs + 1
    );
    let snapshot = governor.snapshot();
    assert_eq!(snapshot.active_foreground_tasks, 0);
    assert_eq!(snapshot.queued_admission_waiters, 0);
}

/// An apply waiting for a held Foreground I/O slot waits in its admission:
/// it holds no store guard, so a writer commits meanwhile, and it has not
/// suspended the automatic checkpoint owner. Bounded: fails, never hangs.
#[cfg(all(feature = "background-maintenance", not(target_arch = "wasm32")))]
#[test]
fn apply_waiting_for_a_held_io_slot_suspends_nothing_and_lets_writers_commit() {
    let root = seeded("system_schema_handle_io_wait");
    let governor = pinned_governor(4, 1, 2 << 30);
    let mut options = options(
        &root,
        GraphMode::WritableCutover,
        StorageResidencyMode::OutOfCore,
    );
    // The automatic owner runs; its age trigger does not fire.
    options
        .database_config
        .as_mut()
        .unwrap()
        .runtime_capabilities
        .background_maintenance = true;
    let handle =
        EmbeddedStoreHandle::open_with_options_and_runtime_governor(options, governor.clone())
            .unwrap()
            .0;
    let suspensions = {
        let store = handle.read_store().unwrap();
        let database = store.graph.database();
        assert!(database.automatic_checkpoint_report().unwrap().is_some());
        database.automatic_checkpoint_suspensions_probe_for_test()
    };
    let io = governor
        .try_admit(RuntimeWorkRequest::io(
            hawdb_core::RuntimeWorkPriority::Foreground,
            1,
            0,
        ))
        .unwrap();
    let rejections = governor.snapshot().retryable_admission_rejections;
    let (applied_tx, applied_rx) = mpsc::channel();
    thread::spawn({
        let handle = handle.clone();
        move || {
            let unbounded = RuntimeTaskContext::default()
                .with_admission_wait_policy(hawdb_core::RuntimeAdmissionWait::Unbounded);
            let _ = applied_tx.send(apply(&handle, &unbounded));
        }
    });
    let started = Instant::now();
    while (governor.snapshot().queued_admission_waiters == 0
        || governor.snapshot().retryable_admission_rejections == rejections)
        && suspensions() == 0
        && started.elapsed() < PROMPT
    {
        thread::yield_now();
    }
    assert_eq!(
        suspensions(),
        0,
        "an apply waiting for I/O must not suspend the automatic owner"
    );
    let (committed_tx, committed_rx) = mpsc::channel();
    thread::spawn({
        let handle = handle.clone();
        move || {
            let _ = committed_tx.send(
                handle.with_transaction_context(&RuntimeTaskContext::default(), |tx| {
                    tx.query("CREATE (:Memory {id: 1000, k: 'k3'})").map(drop)
                }),
            );
        }
    });
    committed_rx
        .recv_timeout(PROMPT)
        .expect("an apply waiting for I/O blocked a concurrent writer")
        .unwrap();
    assert_eq!(governor.snapshot().queued_admission_waiters, 1);
    assert!(
        matches!(applied_rx.try_recv(), Err(mpsc::TryRecvError::Empty)),
        "an unbounded apply must wait for the slot"
    );
    assert_eq!(installed(&handle), 0);
    drop(io);
    let report = applied_rx
        .recv_timeout(PROMPT)
        .expect("the apply must complete once the slot is released")
        .unwrap();
    assert_eq!(applied(&report), [1, 2]);
    assert!(report.checkpointed, "{report:?}");
    assert!(report.admission_wait > Duration::ZERO, "{report:?}");
    assert_eq!(suspensions(), 0);
    assert!(!handle.storage_handle_poisoned().unwrap());
    assert!(uses_key_index(&handle));
    assert_eq!(count_k3(&handle).unwrap(), NODES / 8 + 1);
}

/// Row-key planning makes the post-schema checkpoint's charge beyond the
/// admitted floor be refused partway through: the apply still returns `Ok`
/// with the migrations applied, `checkpointed == false` and a typed,
/// retryable `ResourceBudgetExceeded` (never `Storage`); the handle is not
/// poisoned, and once memory frees the next apply checkpoints.
#[test]
fn oversized_record_checkpoint_refusal_is_typed_and_retried() {
    let root = seeded("system_schema_handle_oversized");
    let required = apply_requirement();
    let governor = pinned_governor(4, 2, 2 << 30);
    let handle = open_with_governor(&root, &governor);
    {
        let mut store = handle.write_store().unwrap();
        let db = store.graph_mut().database_mut();
        crate::test_checkpoint_fixture::add_checkpoint_key_delta(db);
    }
    // Exercise an oversized canonical record before row-page planning.
    let properties = (0..200)
        .map(|index| format!("p{index}: $value"))
        .collect::<Vec<_>>()
        .join(", ");
    handle
        .write_store()
        .unwrap()
        .graph_mut()
        .database_mut()
        .query_with_params(
            &format!("CREATE (:Memory {{id: 5000, k: 'big', {properties}}})"),
            &BTreeMap::from([("value".into(), Value::String("o".repeat(60_000)))]),
        )
        .unwrap();
    // Other work leaves only 256 KiB beyond the apply's admission and floor,
    // so the row-key planning charge is refused retryably.
    resize(&governor, 4, required + (32 << 20));
    let other = governor
        .try_admit(
            RuntimeWorkRequest::foreground_query((32 << 20) - (256 << 10), 0).with_blocking(false),
        )
        .unwrap();
    let report = apply(&handle, &RuntimeTaskContext::default()).unwrap();
    assert_eq!(applied(&report), [1, 2], "{report:?}");
    assert!(!report.checkpointed, "{report:?}");
    let Some(error) = &report.checkpoint_error else {
        panic!("expected a checkpoint error, got {report:?}");
    };
    let HawDBError::ResourceBudgetExceeded(refused) = error else {
        panic!("a mid-checkpoint refusal must stay typed, got {error:?}");
    };
    assert_eq!(
        refused.memory_class,
        Some(hawdb_core::MemoryClass::CheckpointWorkingMemory)
    );
    assert_eq!(error.code(), "resource_budget_exceeded");
    assert!(refused.retryable, "{refused:?}");
    assert!(error.is_retryable());
    assert!(!handle.storage_handle_poisoned().unwrap());
    assert_eq!(installed(&handle), 2);
    let snapshot = governor.snapshot();
    assert_eq!(snapshot.active_foreground_tasks, 1, "only the other work");

    drop(other);
    resize(&governor, 4, 2 << 30);
    // A bounded read snapshot needs more than the small capacity above.
    assert!(audit_table_exists(&handle));
    assert!(!unserved(&handle).is_empty(), "not published yet");
    let retry = apply(&handle, &RuntimeTaskContext::default()).unwrap();
    assert!(applied(&retry).is_empty(), "{retry:?}");
    assert!(retry.checkpointed, "{retry:?}");
    assert_eq!(retry.checkpoint_error, None);
    assert_eq!(unserved(&handle), Vec::new());
    assert!(uses_key_index(&handle));
    assert_eq!(count_k3(&handle).unwrap(), NODES / 8);
}

/// A read-only handle reserves no checkpoint floor: below the writable
/// requirement it still reports a registry with nothing pending.
#[test]
fn read_only_apply_reserves_no_checkpoint_floor() {
    let root = seeded("system_schema_handle_read_only_floor");
    let version_one = SchemaMigrationRegistry::new(OWNER, [registry().migrations()[0].clone()]);
    open(
        &root,
        GraphMode::WritableCutover,
        StorageResidencyMode::OutOfCore,
    )
    .apply_schema_migration_registry_context(&version_one, &RuntimeTaskContext::default())
    .unwrap();
    // Room for the migration share, not for the floor beside it.
    let governor = pinned_governor(4, 2, apply_requirement() - (1 << 20));
    let read_only = options(
        &root,
        GraphMode::ShadowReadOnly,
        StorageResidencyMode::OutOfCore,
    );
    let handle =
        EmbeddedStoreHandle::open_with_options_and_runtime_governor(read_only, governor.clone())
            .unwrap()
            .0;
    let report = handle
        .apply_schema_migration_registry_context(&version_one, &RuntimeTaskContext::default())
        .unwrap();
    assert!(applied(&report).is_empty());
    assert!(!report.checkpointed);
    let error = apply(&handle, &RuntimeTaskContext::default()).unwrap_err();
    assert!(
        matches!(
            error,
            HawDBError::ReadOnly {
                operation: "apply_schema_migration_registry"
            }
        ),
        "{error:?}"
    );
    assert_eq!(governor.snapshot().active_foreground_tasks, 0);
}
