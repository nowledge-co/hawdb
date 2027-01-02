// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

mod branch_wal_reclamation;
mod coalesced_capture;
// Lowers a candidate's delta limit through a `hawdb-storage/test-support` hook.
#[cfg(feature = "test-support")]
mod delta_limit_refusal;
mod discard;
mod execution_progress;
mod explicit_admission;
mod handoff_execution;
mod idle_handoff;
mod memory_denial_release;
mod memory_progress;
mod object_reclamation;
mod operation_retry;
mod planning_recovery;
mod planning_retry;
mod preparation_resume;
mod progress;
mod publication_io;
mod qos_units;
mod read_access;
mod read_gate;
mod read_handoff;
mod reclamation_scheduler;
mod relational_live_overlay;
mod relational_schema_pending;
mod retirement_io;
mod row_dir_relock;
mod schema_checkpoint_settle;
mod tail_release;
mod tail_residency;
mod working_memory_floor;

use super::*;
use crate::Database;
use std::path::PathBuf;
use std::time::Instant;

struct Fixture(PathBuf);

impl Fixture {
    fn new() -> Self {
        let root = std::env::temp_dir().join(format!(
            "hawdb-automatic-checkpoint-{}",
            hawdb_core::generate_uuidv7().unwrap()
        ));
        std::fs::create_dir(&root).unwrap();
        Self(root)
    }
}

impl Drop for Fixture {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn libtest_thread_argument() -> Option<std::ffi::OsString> {
    let mut arguments = std::env::args_os();
    while let Some(argument) = arguments.next() {
        if argument == "--test-threads" {
            return arguments.next();
        }
        if let Some(value) = argument
            .to_str()
            .and_then(|argument| argument.strip_prefix("--test-threads="))
        {
            return Some(value.into());
        }
    }
    None
}

fn wait_diagnostics(
    control: &Control,
    state: Option<&State>,
    started: Instant,
    initial_progress: u64,
) -> String {
    // Preparation statistics reach the public report after the attempt;
    // this counter also observes work inside an unfinished attempt.
    format!(
        "elapsed={:?}, phase={:?}, attempts_started={:?}, suspensions={:?}, \
         stopping={:?}, work_progress={initial_progress}->{}, failed={}, \
         handoff_ready={}, publication_requested={}, wake_epoch={}, \
         resources={:?}, libtest_threads_env={:?}, libtest_threads_argument={:?}",
        started.elapsed(),
        state.map(|state| state.phase),
        state.map(|state| state.attempts_started),
        state.map(|state| state.suspensions),
        state.map(|state| state.stopping),
        control.work_progress.load(Ordering::Relaxed),
        control.failed.load(Ordering::Acquire),
        control.handoff_ready.load(Ordering::Acquire),
        control.publication_requested.load(Ordering::Acquire),
        control.handoff_wake_epoch.load(Ordering::Acquire),
        hawdb_qos::RuntimeResourceSnapshot::detect(),
        std::env::var_os("RUST_TEST_THREADS"),
        libtest_thread_argument(),
    )
}

fn wait_for(db: &Database, predicate: impl Fn(AutomaticCheckpointReport) -> bool) {
    let control = db.runtime.checkpoint_control_for_test();
    let initial_progress = control.work_progress.load(Ordering::Relaxed);
    let started = Instant::now();
    let deadline = started + Duration::from_secs(15);
    loop {
        let report = db
            .automatic_checkpoint_report()
            .unwrap()
            .expect("persistent owner");
        if predicate(report.clone()) {
            return;
        }
        assert!(
            Instant::now() < deadline,
            "checkpoint owner did not progress: {report:?}; {}",
            {
                // Release the diagnostic borrow before the assertion panics.
                let state = control.state.try_lock().ok();
                wait_diagnostics(&control, state.as_deref(), started, initial_progress)
            }
        );
        std::thread::sleep(Duration::from_millis(5));
    }
}

fn retirement_governor() -> RuntimeGovernor {
    let governor = RuntimeGovernor::new(
        hawdb_qos::RuntimeGovernorConfig {
            cpu_slot_limit: Some(std::num::NonZeroUsize::MIN),
            background_task_limit: Some(std::num::NonZeroUsize::MIN),
            memory_budget_bytes: Some(200 * 1024 * 1024),
            ..hawdb_qos::RuntimeGovernorConfig::shared_host()
        },
        hawdb_qos::RuntimeResourceSnapshot::from_parts(
            hawdb_qos::RuntimeResourceBudget::from_limits(std::num::NonZeroUsize::MIN, None, None),
            hawdb_qos::RuntimeMemorySnapshot::from_limits(
                Some(1 << 30),
                Some(1 << 30),
                None,
                None,
                None,
            ),
        ),
        hawdb_qos::IoConcurrencyBudget::new(2, 1),
    );
    governor.pin_resources();
    governor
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

#[test]
fn superseded_source_remains_owned_until_publication_guard_is_released() {
    let fixture = Fixture::new();
    let mut catalog = Catalog::default();
    let mut store = GraphStore::open(&fixture.0, &mut catalog).unwrap();
    for id in 0..32 {
        store
            .create_node(
                &mut catalog,
                "Memory",
                std::collections::BTreeMap::from([("id".into(), crate::Value::Int(id))]),
            )
            .unwrap();
    }
    let control = Control::default();
    let mut state = control.lock().unwrap();
    state.enabled = true;
    assert!(control.submit(&mut state, &store, &catalog).is_none());
    let old_identity = store.checkpoint_source_identity();
    let retired_count = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    state.latest.as_mut().unwrap().retirement_probe =
        Some(SourceRetirementProbe(retired_count.clone()));
    store
        .create_node(&mut catalog, "Memory", std::collections::BTreeMap::new())
        .unwrap();
    let retired = control.submit(&mut state, &store, &catalog).unwrap();
    assert_eq!(retired_count.load(Ordering::SeqCst), 0);
    assert_eq!(retired.store.checkpoint_source_identity(), old_identity);
    assert_eq!(retired.store.scan_nodes(None).count(), 32);
    assert_eq!(
        state
            .latest
            .as_ref()
            .unwrap()
            .store
            .checkpoint_source_identity(),
        store.checkpoint_source_identity()
    );
    drop(state);
    drop(retired);
    assert_eq!(retired_count.load(Ordering::SeqCst), 1);
}

#[test]
fn sealed_prefixes_keep_writes_admitted_and_release_io_before_group_drain() {
    let fixture = Fixture::new();
    let mut catalog = Catalog::default();
    let mut store = GraphStore::open(&fixture.0, &mut catalog).unwrap();
    let properties = |id| std::collections::BTreeMap::from([("id".into(), crate::Value::Int(id))]);
    store
        .create_node(&mut catalog, "Memory", properties(1))
        .unwrap();
    let control = Arc::new(Control::default());
    let (sealed_tx, sealed_rx) = std::sync::mpsc::channel();
    let (resume_tx, resume_rx) = std::sync::mpsc::channel();
    control.lock().unwrap().prefix_seal_probe = Some(Arc::new(PrefixSealProbe {
        sealed: sealed_tx,
        resume: Mutex::new(resume_rx),
    }));
    let config = DatabaseConfig {
        automatic_checkpoint_max_age: Duration::from_millis(20),
        ..DatabaseConfig::default()
    };
    let governor = RuntimeGovernor::detect(
        hawdb_qos::RuntimeGovernorConfig {
            memory_budget_bytes: Some(512 * 1024 * 1024),
            ..hawdb_qos::RuntimeGovernorConfig::shared_host()
        },
        hawdb_qos::IoConcurrencyBudget::new(1, 1),
    );
    governor.pin_resources();
    let mut owner = Owner::start(
        Arc::clone(&control),
        &store,
        &catalog,
        Arc::new(Mutex::new(ReaderPins::default())),
        &config,
        LocalQosScheduler::new(hawdb_qos::LocalQosPolicy::default()),
        Some(governor.clone()),
    )
    .unwrap()
    .unwrap();
    assert_eq!(sealed_rx.recv_timeout(Duration::from_secs(15)).unwrap(), 1);
    let base = fixture.0.join("checkpoint.1.hawdb");
    let base_bytes = std::fs::read(&base).unwrap();
    {
        let mut state = control.lock_frontend().unwrap();
        assert_eq!(state.phase, Phase::Preparing);
        assert!(store.begin_wal_sync_group().unwrap());
        store
            .create_node(&mut catalog, "Memory", properties(2))
            .unwrap();
        let retired = control.submit(&mut state, &store, &catalog);
        assert!(state.sync_group_active);
        drop(state);
        drop(retired);
    }
    resume_tx.send(()).unwrap();
    let deadline = Instant::now() + Duration::from_secs(15);
    loop {
        let state = control.lock().unwrap();
        if state.phase == Phase::Draining && state.sync_group_active {
            assert_eq!(governor.snapshot().active_background_io_slots, 0);
            break;
        }
        drop(state);
        assert!(
            Instant::now() < deadline,
            "worker did not drain the actual sync group"
        );
        std::thread::sleep(Duration::from_millis(5));
    }
    {
        let _foreground_io = governor
            .try_admit(RuntimeWorkRequest::io(
                hawdb_qos::RuntimeWorkPriority::Foreground,
                1,
                0,
            ))
            .unwrap();
        let mut state = control.lock_frontend().unwrap();
        store.finish_wal_sync_group().unwrap();
        let retired = control.submit(&mut state, &store, &catalog);
        drop(state);
        drop(retired);
    }
    assert_eq!(sealed_rx.recv_timeout(Duration::from_secs(15)).unwrap(), 2);
    {
        let mut state = control.lock_frontend().unwrap();
        assert_eq!(state.phase, Phase::Preparing);
        store
            .create_node(&mut catalog, "Memory", properties(3))
            .unwrap();
        let retired = control.submit(&mut state, &store, &catalog);
        drop(state);
        drop(retired);
    }
    resume_tx.send(()).unwrap();
    assert_eq!(sealed_rx.recv_timeout(Duration::from_secs(15)).unwrap(), 3);
    assert_eq!(std::fs::read(&base).unwrap(), base_bytes);
    control.lock().unwrap().prefix_seal_probe = None;
    resume_tx.send(()).unwrap();
    let deadline = Instant::now() + Duration::from_secs(15);
    loop {
        let state = control.lock().unwrap();
        if state.selected.is_some() {
            assert_eq!(state.report.completed_checkpoints, 1);
            break;
        }
        drop(state);
        assert!(
            Instant::now() < deadline,
            "worker did not select the sealed prefix"
        );
        std::thread::sleep(Duration::from_millis(5));
    }
    let mut state = control.lock_frontend().unwrap();
    control.adopt(&mut state, &mut store).unwrap();
    assert_eq!(store.commit_epoch(), 3);
    assert_eq!(store.node_count_for_label(None), 3);
    let retired = control.submit(&mut state, &store, &catalog);
    drop(state);
    drop(retired);
    owner.stop();
    assert_eq!(governor.snapshot().active_background_tasks, 0);
    assert_eq!(governor.snapshot().active_background_io_slots, 0);
    assert_eq!(governor.snapshot().active_cpu_slots, 0);
    // Adoption released the decoded tail's charge: the adopted store
    // serves those values as resident delta, which the delta limit
    // bounds, not the governor (#2124).
    assert_eq!(governor.snapshot().admitted_memory_bytes, 0);
    assert_eq!(store.commit_epoch(), 3);
    assert_eq!(store.node_count_for_label(None), 3);
    drop(owner);
    drop(control);
    drop(store);
    assert_eq!(governor.snapshot().admitted_memory_bytes, 0);
    let recovered = GraphStore::open(&fixture.0, &mut catalog).unwrap();
    assert_eq!(recovered.commit_epoch(), 3);
    for id in 0..3 {
        assert_eq!(
            recovered
                .node_owned(hawdb_storage::NodeId(id))
                .unwrap()
                .unwrap()
                .properties
                .get("id"),
            Some(&crate::Value::Int(id as i64 + 1))
        );
    }
}

#[test]
fn shutdown_releases_selected_checkpoint_before_control_drop() {
    assert_shutdown_releases_owned_sources(true);
}

#[test]
fn shutdown_releases_parked_source_before_control_drop() {
    assert_shutdown_releases_owned_sources(false);
}

fn assert_shutdown_releases_owned_sources(select: bool) {
    let fixture = Fixture::new();
    let mut catalog = Catalog::default();
    let mut store = GraphStore::open(&fixture.0, &mut catalog).unwrap();
    store
        .create_node(
            &mut catalog,
            "Memory",
            std::collections::BTreeMap::from([("id".into(), crate::Value::Int(41))]),
        )
        .unwrap();
    let control = Arc::new(Control::default());
    let governor = governor(if select { 512 * 1024 * 1024 } else { 1 });
    let config = DatabaseConfig {
        automatic_checkpoint_max_age: Duration::from_millis(20),
        ..DatabaseConfig::default()
    };
    let mut owner = Owner::start(
        Arc::clone(&control),
        &store,
        &catalog,
        Arc::new(Mutex::new(ReaderPins::default())),
        &config,
        LocalQosScheduler::new(hawdb_qos::LocalQosPolicy::default()),
        Some(governor.clone()),
    )
    .unwrap()
    .unwrap();
    let deadline = Instant::now() + Duration::from_secs(15);
    loop {
        let state = control.lock().unwrap();
        if if select {
            state.selected.is_some()
        } else {
            state.report.deferred_attempts > 0
        } {
            if select {
                assert_eq!(state.report.completed_checkpoints, 1);
                assert!(governor.snapshot().admitted_memory_bytes > 0);
            } else {
                assert!(state.latest.is_some());
            }
            break;
        }
        drop(state);
        assert!(
            Instant::now() < deadline,
            "owner did not reach the shutdown boundary"
        );
        std::thread::sleep(Duration::from_millis(5));
    }
    owner.stop();
    assert_eq!(governor.snapshot().active_background_tasks, 0);
    assert_eq!(governor.snapshot().active_background_io_slots, 0);
    assert_eq!(governor.snapshot().admitted_memory_bytes, 0);
    let state = control.lock().unwrap();
    assert!(state.latest.is_none());
    assert!(state.selected.is_none());
    assert!(state.retired.is_none());
    assert!(state.task.is_none());
    drop(state);
    if select {
        // The discarded handoff already selected disk authority. An old
        // frontend must never be allowed to append to its previous WAL.
        assert!(control.ensure_healthy().is_err());
    }
    drop(store);
    // Keeping the observer/control alive must not retain the open lock or
    // require writable recovery before a read-only open can see the data.
    let readonly = GraphStore::open_read_only_with_durability(
        &fixture.0,
        &mut catalog,
        crate::DurabilityPolicy::default(),
        hawdb_storage::config::RecoveryMode::Strict,
    )
    .unwrap();
    assert_eq!(readonly.commit_epoch(), 1);
    assert_eq!(readonly.node_count_for_label(None), 1);
    assert_eq!(
        readonly
            .node_owned(hawdb_storage::NodeId(0))
            .unwrap()
            .unwrap()
            .properties
            .get("id"),
        Some(&crate::Value::Int(41))
    );
    drop(readonly);
    let recovered = GraphStore::open(&fixture.0, &mut catalog).unwrap();
    assert_eq!(recovered.commit_epoch(), 1);
    assert_eq!(recovered.node_count_for_label(None), 1);
    drop(recovered);
    drop(owner);
    drop(control);
}

#[test]
fn plain_database_idle_age_checkpoints_without_a_host_loop() {
    let fixture = Fixture::new();
    let config = DatabaseConfig {
        automatic_checkpoint_max_age: Duration::from_millis(20),
        ..DatabaseConfig::default()
    };
    let mut db = Database::open_with_config(&fixture.0, config).unwrap();
    db.query("CREATE (:Memory {id: 'automatic-one'})").unwrap();
    let first_epoch = db.commit_epoch().unwrap();
    wait_for(&db, |report| report.completed_checkpoints >= 1);
    assert_eq!(
        db.query("MATCH (n:Memory) RETURN n.id").unwrap().rows.len(),
        1
    );
    assert!(
        db.storage_reclamation_watermark()
            .unwrap()
            .checkpoint_commit_epoch
            .unwrap()
            >= first_epoch
    );
    db.query("CREATE (:Memory {id: 'automatic-two'})").unwrap();
    wait_for(&db, |report| report.completed_checkpoints >= 2);
    assert_eq!(
        db.query("MATCH (n:Memory) RETURN n.id").unwrap().rows.len(),
        2
    );
    drop(db);
    let mut reopened = Database::open(&fixture.0).unwrap();
    assert_eq!(
        reopened
            .query("MATCH (n:Memory) RETURN n.id")
            .unwrap()
            .rows
            .len(),
        2
    );
}

#[test]
fn manual_checkpoint_adopts_a_selected_job_and_resumes_automatic_work() {
    let fixture = Fixture::new();
    let config = DatabaseConfig {
        automatic_checkpoint_max_age: Duration::from_millis(20),
        ..DatabaseConfig::default()
    };
    let mut db = Database::open_with_config(&fixture.0, config).unwrap();
    db.query("CREATE (:Memory {id: 'before-manual'})").unwrap();
    wait_for(&db, |report| report.completed_checkpoints >= 1);
    db.checkpoint().unwrap();
    assert!(
        !db.automatic_checkpoint_report()
            .unwrap()
            .unwrap()
            .waiting_for_handoff
    );
    db.query("CREATE (:Memory {id: 'after-manual'})").unwrap();
    wait_for(&db, |report| report.completed_checkpoints >= 2);
    assert_eq!(
        db.query("MATCH (n:Memory) RETURN n.id").unwrap().rows.len(),
        2
    );
}

#[test]
fn denied_governor_recovers_without_another_write_or_host_checkpoint() {
    let fixture = Fixture::new();
    let config = DatabaseConfig {
        automatic_checkpoint_max_age: Duration::from_millis(20),
        ..DatabaseConfig::default()
    };
    let mut db = Database::open_with_config(&fixture.0, config).unwrap();
    db.set_runtime_governor(governor(1));
    let control = db.runtime.checkpoint_control_for_test();
    let (error_sender, errors) = std::sync::mpsc::channel();
    control.lock().unwrap().preparation_error_probe = Some(error_sender);
    db.query("CREATE (:Memory {id: 'admission-retry'})")
        .unwrap();
    wait_for(&db, |report| report.deferred_attempts > 0);
    // The denial is the typed governor refusal, not a storage error (#1926).
    let error = errors.recv_timeout(Duration::from_secs(15)).unwrap();
    assert!(
        error.starts_with("execution error: runtime admission memory_saturated"),
        "{error}"
    );
    control.lock().unwrap().preparation_error_probe = None;
    assert!(!db.storage_handle_poisoned().unwrap());
    assert_eq!(
        db.automatic_checkpoint_report()
            .unwrap()
            .unwrap()
            .completed_checkpoints,
        0
    );
    let restored = governor(512 * 1024 * 1024);
    db.set_runtime_governor(restored.clone());
    wait_for(&db, |report| report.completed_checkpoints >= 1);
    assert_eq!(
        db.query("MATCH (n:Memory) RETURN n.id").unwrap().rows.len(),
        1
    );
    let suspension = db.runtime.suspend_automatic_checkpoint().unwrap();
    assert_eq!(restored.snapshot().admitted_memory_bytes, 0);
    drop(suspension);
}

#[test]
fn branch_reclamation_releases_parked_source_and_rearms_age_without_a_write() {
    let fixture = Fixture::new();
    let config = DatabaseConfig {
        automatic_checkpoint_max_age: Duration::from_millis(20),
        ..DatabaseConfig::default()
    };
    let mut db = Database::open_with_config(&fixture.0, config).unwrap();
    db.set_runtime_governor(governor(1));
    db.query("CREATE (:Memory {id: 'reclamation-age'})")
        .unwrap();
    wait_for(&db, |report| report.deferred_attempts > 0);
    let report = db
        .reclaim_branch_storage(crate::BranchReclamationLimits::default())
        .unwrap();
    assert!(!report.deferred_for_active_leases);
    // Wake the existing owner without a mutable frontend access that
    // could accidentally repair a missing post-reclamation source.
    db.runtime
        .set_automatic_governor(governor(512 * 1024 * 1024))
        .unwrap();
    wait_for(&db, |report| report.completed_checkpoints >= 1);
    assert_eq!(
        db.query("MATCH (n:Memory) RETURN n.id").unwrap().rows,
        vec![std::collections::BTreeMap::from([(
            "n.id".into(),
            crate::Value::String("reclamation-age".into()),
        )])]
    );
}

#[test]
fn delta_pressure_uses_the_exact_soft_boundary_without_wal_or_age_pressure() {
    for (text_bytes, expected) in [(34, false), (35, true), (36, true)] {
        let fixture = Fixture::new();
        let mut catalog = Catalog::default();
        let mut store = GraphStore::open_with_durability_and_replay_config(
            &fixture.0,
            &mut catalog,
            hawdb_storage::config::DurabilityPolicy::default(),
            hawdb_storage::config::WalReplayConfig {
                residency_mode: hawdb_storage::config::StorageResidencyMode::OutOfCore,
                max_out_of_core_delta_bytes: Some(10_000),
                ..hawdb_storage::config::WalReplayConfig::default()
            },
        )
        .unwrap();
        store
            .create_node(&mut catalog, "Memory", std::collections::BTreeMap::new())
            .unwrap();
        store.checkpoint(&catalog).unwrap();
        for _ in 0..192 {
            store
                .create_node(&mut catalog, "Memory", std::collections::BTreeMap::new())
                .unwrap();
        }
        store
            .create_node(
                &mut catalog,
                "Memory",
                std::collections::BTreeMap::from([(
                    "p".into(),
                    crate::Value::String("x".repeat(text_bytes)),
                )]),
            )
            .unwrap();
        let debt = store.checkpoint_debt_snapshot().unwrap();
        assert_eq!(debt.delta_bytes, 6965 + text_bytes as u64);
        assert_eq!(debt.max_delta_bytes, Some(10_000));
        assert!(u128::from(debt.wal_bytes) * 10 < u128::from(debt.max_wal_bytes.unwrap()) * 7);
        assert_eq!(
            due(
                &Source::capture(&store, &catalog),
                Duration::from_secs(3600)
            ),
            expected
        );
    }
}

#[test]
fn delta_pressure_sustains_generations_and_preserves_all_values_after_reopen() {
    let fixture = Fixture::new();
    let config = DatabaseConfig {
        automatic_checkpoint_max_age: Duration::from_secs(3600),
        storage_residency_mode: hawdb_storage::config::StorageResidencyMode::OutOfCore,
        max_out_of_core_delta_bytes: Some(16 * 1024),
        ..DatabaseConfig::default()
    };
    let mut db = Database::open_with_config(&fixture.0, config).unwrap();
    // Establish the initial canonical base before the sustained workload.
    db.checkpoint().unwrap();
    for id in 0..320 {
        db.query_with_params(
            "CREATE (:Memory {id: $id, body: $body})",
            &std::collections::BTreeMap::from([
                ("id".into(), crate::Value::Int(id)),
                ("body".into(), crate::Value::String("b".repeat(512))),
            ]),
        )
        .unwrap();
    }
    let report = db.automatic_checkpoint_report().unwrap().unwrap();
    assert!(
        report.completed_checkpoints >= 2,
        "delta pressure must rotate generations: {report:?}"
    );
    let expected = db
        .query("MATCH (n:Memory) RETURN n.id AS id, n.body AS body ORDER BY id")
        .unwrap()
        .rows;
    assert_eq!(expected.len(), 320);
    for (id, row) in expected.iter().enumerate() {
        assert_eq!(row.get("id"), Some(&crate::Value::Int(id as i64)));
        assert_eq!(
            row.get("body"),
            Some(&crate::Value::String("b".repeat(512)))
        );
    }
    drop(db);
    let mut reopened = Database::open(&fixture.0).unwrap();
    assert_eq!(
        reopened
            .query("MATCH (n:Memory) RETURN n.id AS id, n.body AS body ORDER BY id")
            .unwrap()
            .rows,
        expected
    );
}

#[test]
fn soft_wal_pressure_sustains_multiple_generations_without_host_checkpoints() {
    let fixture = Fixture::new();
    let config = DatabaseConfig {
        automatic_checkpoint_max_age: Duration::from_secs(3600),
        max_wal_replay_bytes: Some(64 * 1024),
        max_wal_record_bytes: Some(4 * 1024),
        ..DatabaseConfig::default()
    };
    let mut db = Database::open_with_config(&fixture.0, config).unwrap();
    for id in 0..320 {
        let parameters = std::collections::BTreeMap::from([
            ("id".into(), crate::Value::Int(id)),
            ("body".into(), crate::Value::String("b".repeat(512))),
        ]);
        db.query_with_params("CREATE (:Memory {id: $id, body: $body})", &parameters)
            .unwrap();
    }
    let report = db.automatic_checkpoint_report().unwrap().unwrap();
    assert!(
        report.completed_checkpoints >= 2,
        "byte threshold must rotate WAL: {report:?}"
    );
    assert_eq!(
        db.query("MATCH (n:Memory) RETURN n.id").unwrap().rows.len(),
        320
    );
    drop(db);
    let mut reopened = Database::open(&fixture.0).unwrap();
    assert_eq!(
        reopened
            .query("MATCH (n:Memory) RETURN n.id")
            .unwrap()
            .rows
            .len(),
        320
    );
}

#[test]
fn concurrent_database_uses_the_same_idle_owner_and_keeps_old_reads() {
    let fixture = Fixture::new();
    let config = DatabaseConfig {
        automatic_checkpoint_max_age: Duration::from_millis(20),
        ..DatabaseConfig::default()
    };
    let db = Database::open_with_config(&fixture.0, config)
        .unwrap()
        .into_concurrent();
    db.query("CREATE (:Memory {id: 'concurrent-one'})").unwrap();
    let mut old = db.begin_read_transaction().unwrap();
    let deadline = Instant::now() + Duration::from_secs(15);
    while db
        .automatic_checkpoint_report()
        .unwrap()
        .unwrap()
        .completed_checkpoints
        == 0
    {
        assert!(
            Instant::now() < deadline,
            "concurrent idle owner must progress"
        );
        std::thread::sleep(Duration::from_millis(5));
    }
    db.query("CREATE (:Memory {id: 'concurrent-two'})").unwrap();
    assert_eq!(
        old.query("MATCH (n:Memory) RETURN n.id")
            .unwrap()
            .rows
            .len(),
        1
    );
    assert_eq!(
        db.query("MATCH (n:Memory) RETURN n.id").unwrap().rows.len(),
        2
    );
    drop(old);
    drop(db);
    let mut reopened = Database::open(&fixture.0).unwrap();
    assert_eq!(
        reopened
            .query("MATCH (n:Memory) RETURN n.id")
            .unwrap()
            .rows
            .len(),
        2
    );
}

#[test]
#[cfg(feature = "tokio-runtime")]
fn native_tokio_idle_checkpoint_uses_the_host_governor() {
    let fixture = Fixture::new();
    let options = crate::HawDBEmbeddedOpenOptions::new(&fixture.0).with_config(DatabaseConfig {
        automatic_checkpoint_max_age: Duration::from_millis(20),
        ..DatabaseConfig::default()
    });
    let embedded = crate::HawDBTokioEmbedded::open_owned(options).unwrap();
    embedded
        .runtime()
        .block_on(embedded.query(
            "CREATE (:Memory {id: 'tokio-idle'})",
            RuntimeTaskContext::default(),
        ))
        .unwrap()
        .unwrap();
    let deadline = Instant::now() + Duration::from_secs(15);
    loop {
        let report = embedded
            .with_embedded(|host| host.database().automatic_checkpoint_report())
            .unwrap()
            .unwrap();
        if report.completed_checkpoints > 0 {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "Tokio host owner must progress: {report:?}"
        );
        std::thread::sleep(Duration::from_millis(5));
    }
    let output = embedded
        .runtime()
        .block_on(embedded.query(
            "MATCH (n:Memory) RETURN n.id",
            RuntimeTaskContext::default(),
        ))
        .unwrap()
        .unwrap();
    assert_eq!(output.rows.len(), 1);
    drop(embedded);
    let mut reopened = Database::open(&fixture.0).unwrap();
    assert_eq!(
        reopened
            .query("MATCH (n:Memory) RETURN n.id")
            .unwrap()
            .rows
            .len(),
        1
    );
}

#[test]
fn in_memory_and_read_only_handles_create_no_worker() {
    assert!(Database::new()
        .automatic_checkpoint_report()
        .unwrap()
        .is_none());
    let fixture = Fixture::new();
    let mut db = Database::open(&fixture.0).unwrap();
    db.query("CREATE (:Memory {id: 'read-only'})").unwrap();
    db.checkpoint().unwrap();
    drop(db);
    let mut read_only = Database::open_with_config(
        &fixture.0,
        DatabaseConfig {
            read_only: true,
            recovery_mode: crate::RecoveryMode::Strict,
            automatic_checkpoint_max_age: Duration::ZERO,
            ..DatabaseConfig::default()
        },
    )
    .unwrap();
    assert_eq!(
        read_only
            .query("MATCH (n:Memory) RETURN n.id")
            .unwrap()
            .rows
            .len(),
        1
    );
    assert!(read_only.automatic_checkpoint_report().unwrap().is_none());
}

#[test]
fn report_staged_candidate_tracks_exact_owned_directory_not_preparing_phase() {
    let control = Control::default();
    control.lock().unwrap().enabled = true;

    // Entering Phase::Preparing before any staging directory is created
    // must NOT claim ownership of an unrelated `.checkpoint.*.prepare` dir.
    control.lock().unwrap().phase = Phase::Preparing;
    let before_dir = control.report().unwrap().unwrap();
    assert!(!before_dir.staged_candidate);
    assert_eq!(before_dir.staged_candidate_dir, None);

    // Once the owner holds a specific staged directory, report() exposes
    // its exact path across phases (including off-lock Discarding) until cleared.
    let owned_dir = std::path::PathBuf::from("/tmp/hawdb-owner/.checkpoint.10.prepare");
    *control.staged_candidate_dir.lock().unwrap() = Some(owned_dir.clone());
    for phase in [
        Phase::Preparing,
        Phase::Draining,
        Phase::Finalizing,
        Phase::Discarding,
        Phase::Handoff,
        Phase::Retiring,
    ] {
        control.lock().unwrap().phase = phase;
        let report = control.report().unwrap().unwrap();
        assert!(report.staged_candidate, "missing custody in {phase:?}");
        assert_eq!(report.staged_candidate_dir.as_ref(), Some(&owned_dir));
    }
    *control.staged_candidate_dir.lock().unwrap() = None;
    let cleared = control.report().unwrap().unwrap();
    assert!(!cleared.staged_candidate);
    assert_eq!(cleared.staged_candidate_dir, None);

    // Verify live Database::automatic_checkpoint_report clears
    // staged_candidate_dir once an explicit checkpoint settles.
    let fixture = Fixture::new();
    let mut db = Database::open_with_config(
        &fixture.0,
        DatabaseConfig {
            automatic_checkpoint_max_age: Duration::from_secs(60),
            ..DatabaseConfig::default()
        },
    )
    .unwrap();
    db.query("CREATE (:Memory {id: 'staged-candidate'})")
        .unwrap();
    db.checkpoint().unwrap();
    let report = db.automatic_checkpoint_report().unwrap().unwrap();
    assert!(!report.staged_candidate);
    assert_eq!(report.staged_candidate_dir, None);
}

mod headroom;
mod manual;
mod resume;
