// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

use super::*;
use hawdb_scheduler::{Task, TaskContext, TaskProgress};
use std::sync::mpsc;

fn fixture_retirement(fixture: &Fixture) -> (Database, Retired) {
    fixture_retirement_with_tables(fixture, 0)
}
fn fixture_retirement_with_tables(fixture: &Fixture, tables: usize) -> (Database, Retired) {
    let defaults = DatabaseConfig::default();
    let mut db = Database::open_with_config(
        &fixture.0,
        DatabaseConfig {
            runtime_capabilities: defaults
                .runtime_capabilities
                .with(hawdb_core::RuntimeCapability::BackgroundMaintenance, false),
            ..defaults
        },
    )
    .unwrap();
    db.query("CREATE (:Memory)").unwrap();
    let mut guard = db.runtime.get_mut().unwrap();
    let mut catalog = guard.catalog.clone();
    let store = &mut guard.store;
    if tables != 0 {
        use hawdb_storage::relational::{
            RelationalColumnSchema, RelationalScalarType, RelationalTableSchema,
            RelationalTransaction, RelationalWrite,
        };
        store
            .commit_relational_transaction(
                &mut catalog,
                RelationalTransaction {
                    writes: (0..tables)
                        .map(|index| {
                            RelationalWrite::CreateTable(RelationalTableSchema {
                                name: format!("t{index:04}_{}", "x".repeat(128)),
                                columns: vec![RelationalColumnSchema {
                                    name: "id".into(),
                                    scalar_type: RelationalScalarType::BigInt,
                                    nullable: false,
                                    default: None,
                                }],
                                primary_key: vec!["id".into()],
                                unique_constraints: vec![],
                                foreign_keys: vec![],
                                indexes: vec![],
                                materialized_view: None,
                            })
                        })
                        .collect(),
                },
            )
            .unwrap();
    }
    let old = store.snapshot_for_read();
    let source = store.checkpoint_source();
    let mut candidate = source
        .prepare_checkpoint_candidate(&catalog)
        .unwrap()
        .unwrap();
    candidate.catch_up(store).unwrap();
    candidate.finish_catch_up().unwrap();
    store
        .publish_checkpoint_candidate(&mut candidate, None, &Default::default())
        .unwrap();
    let selected = store.checkpoint_reclamation_context().unwrap();
    guard.catalog = catalog;
    let runtime = governor(64 * 1024 * 1024)
        .try_admit_resumable_maintenance(0, 0, RuntimeTaskContext::default())
        .unwrap();
    drop(guard);
    (
        db,
        Retired {
            old,
            selected,
            candidate,
            admission: Admission { runtime },
        },
    )
}

fn scheduler(aging_interval: Duration) -> Arc<Scheduler> {
    Arc::new(
        Scheduler::new(SchedulerConfig {
            business_workers: 1,
            background_workers: 1,
            queue_capacity: 16,
            quantum: Duration::from_nanos(1),
            aging_interval,
        })
        .unwrap(),
    )
}

struct ObservedGc {
    inner: super::super::reclamation::ReclamationTask,
    observed: Arc<Mutex<Vec<(TaskKey, Priority, usize)>>>,
}
impl Task for ObservedGc {
    type Output = ();
    fn run(&mut self, context: &TaskContext) -> TaskProgress<()> {
        self.observed
            .lock()
            .unwrap()
            .push((context.key(), context.priority(), context.level()));
        self.inner.run(context)
    }
}

struct GenerationGateGc {
    inner: super::super::reclamation::ReclamationTask,
    dispatches: usize,
    manifest_stage: Option<bool>,
    manifest_start_bytes: Option<usize>,
    observed: Option<mpsc::Sender<bool>>,
    resume: mpsc::Receiver<()>,
}

impl Task for GenerationGateGc {
    type Output = ();
    fn run(&mut self, context: &TaskContext) -> TaskProgress<()> {
        let result = self.inner.run(context);
        self.dispatches += 1;
        let pause = match self.manifest_stage {
            None => self.dispatches == 128,
            Some(reading) => {
                let slot = self.inner.slot.lock().unwrap();
                let progress = slot
                    .as_ref()
                    .and_then(|r| r.selected.row_manifest_reclamation_progress());
                progress.is_some_and(|(bytes, tables)| {
                    if reading {
                        if tables != 4096 {
                            return false;
                        }
                        let initial = *self.manifest_start_bytes.get_or_insert(bytes);
                        bytes > 0 && bytes < initial
                    } else {
                        bytes == 0 && tables > 0 && tables < 4096
                    }
                })
            }
        };
        if (pause || matches!(result, TaskProgress::Done(())))
            && let Some(observed) = self.observed.take()
        {
            let pending = self
                .inner
                .slot
                .lock()
                .unwrap()
                .as_ref()
                .is_some_and(|retired| retired.selected.generation_reclamation_pending());
            observed.send(pending).unwrap();
            if matches!(result, TaskProgress::Yield) {
                self.resume.recv_timeout(Duration::from_secs(20)).unwrap();
            }
        }
        result
    }
}

fn large_generation_cleanup_with_manifest(cancel: bool, manifest_stage: Option<bool>) {
    let fixture = Fixture::new();
    let (mut db, mut retired) =
        fixture_retirement_with_tables(&fixture, if manifest_stage.is_some() { 4095 } else { 0 });
    let data_root = db
        .runtime
        .get()
        .unwrap()
        .store
        .durable_root_path()
        .unwrap()
        .to_path_buf();
    // Unknown files must all be inventoried and preserved. This makes the
    // private-generation phase span many dispatches without changing codec
    // limits or relying on slow disks/timing to observe a long scan.
    for index in 0..if manifest_stage.is_some() { 0 } else { 4096 } {
        std::fs::write(data_root.join(format!("unrelated-{index}")), b"keep").unwrap();
    }
    retired.admission.runtime.pause();
    let urgent_fixture = Fixture::new();
    let (mut urgent_db, old_urgent) = fixture_retirement(&urgent_fixture);
    release_retired_state(old_urgent);
    urgent_db.query("CREATE (:Urgent)").unwrap();
    let scheduler = scheduler(Duration::from_secs(60));
    let task = RuntimeTaskContext::default();
    let slot = Arc::new(Mutex::new(Some(retired)));
    let (sender, receiver) = mpsc::sync_channel(1);
    let (observed, boundary) = mpsc::channel();
    let (resume, continuation) = mpsc::channel();
    let gc = scheduler
        .spawn_background_task(
            TaskKey::new(701),
            Priority::Low,
            GenerationGateGc {
                inner: super::super::reclamation::ReclamationTask {
                    slot: slot.clone(),
                    pins: Arc::new(Mutex::new(ReaderPins::default())),
                    task: task.clone(),
                    sender,
                },
                dispatches: 0,
                manifest_stage,
                manifest_start_bytes: None,
                observed: Some(observed),
                resume: continuation,
            },
        )
        .unwrap();
    let still_generations = boundary.recv_timeout(Duration::from_secs(20)).unwrap();
    let check_slot = slot.clone();
    let (urgent_done, completed) = mpsc::channel();
    let urgent = scheduler
        .spawn_background(TaskKey::new(702), Priority::High, move || {
            assert!(check_slot
                .lock()
                .unwrap()
                .as_ref()
                .unwrap()
                .selected
                .generation_reclamation_pending());
            if let Some(reading) = manifest_stage {
                let progress = check_slot
                    .lock()
                    .unwrap()
                    .as_ref()
                    .unwrap()
                    .selected
                    .row_manifest_reclamation_progress()
                    .unwrap();
                assert_eq!(progress.0 > 0, reading);
                if !reading {
                    assert!(progress.1 > 0 && progress.1 < 4096);
                }
            }
            urgent_db.checkpoint().unwrap();
            if cancel {
                task.cancellation().cancel();
            }
            urgent_done.send(()).unwrap();
        })
        .unwrap();
    resume.send(()).unwrap();
    assert!(
        still_generations,
        "first cleanup phase ran as one long dispatch"
    );
    completed.recv_timeout(Duration::from_secs(20)).unwrap();
    urgent.join().unwrap();
    let (mut retired, result) = receiver.recv_timeout(Duration::from_secs(20)).unwrap();
    result.unwrap();
    gc.join().unwrap();
    assert_eq!(db.query("MATCH (n:Memory) RETURN n").unwrap().rows.len(), 1);
    for index in 0..if manifest_stage.is_some() { 0 } else { 4096 } {
        assert_eq!(
            std::fs::read(data_root.join(format!("unrelated-{index}"))).unwrap(),
            b"keep"
        );
    }
    if cancel {
        assert!(
            db.storage_pressure_snapshot()
                .unwrap()
                .generation_reclamation_retry_required
        );
        // Cancellation must release the whole-job native GC lease. The
        // direct caller can now finish cleanup while this pool stays alive.
        reclaim_retired_generations(
            &mut retired,
            &Mutex::new(ReaderPins::default()),
            &RuntimeTaskContext::default(),
        )
        .unwrap();
    }
    assert!(
        !db.storage_pressure_snapshot()
            .unwrap()
            .generation_reclamation_retry_required
    );
    if manifest_stage.is_some() {
        assert_eq!(
            db.runtime
                .get()
                .unwrap()
                .store
                .relational_state()
                .table_schemas()
                .count(),
            4096
        );
    }
    release_retired_state(retired);
    scheduler.shutdown();
    drop(db);
    let mut reopened = Database::open(&fixture.0).unwrap();
    assert_eq!(
        reopened
            .query("MATCH (n:Memory) RETURN n")
            .unwrap()
            .rows
            .len(),
        1
    );
    if manifest_stage.is_some() {
        assert_eq!(
            reopened
                .runtime
                .get()
                .unwrap()
                .store
                .relational_state()
                .table_schemas()
                .count(),
            4096
        );
    }
}

#[test]
fn large_generation_cleanup_yields_to_an_urgent_checkpoint_and_finishes() {
    large_generation_cleanup_with_manifest(false, None);
}

#[test]
fn large_generation_cleanup_cancels_before_object_marking_and_releases_custody() {
    large_generation_cleanup_with_manifest(true, None);
}

#[test]
fn large_row_manifest_read_yields_to_urgent_work_and_finishes() {
    large_generation_cleanup_with_manifest(false, Some(true));
}
#[test]
fn large_row_manifest_read_cancels_and_releases_custody() {
    large_generation_cleanup_with_manifest(true, Some(true));
}
#[test]
fn large_row_manifest_decode_yields_to_urgent_work_and_finishes() {
    large_generation_cleanup_with_manifest(false, Some(false));
}
#[test]
fn large_row_manifest_decode_cancels_and_releases_custody() {
    large_generation_cleanup_with_manifest(true, Some(false));
}

#[test]
fn automatic_gc_starts_low_keeps_its_key_and_finishes_after_competing_work() {
    let fixture = Fixture::new();
    let (_store, mut retired) = fixture_retirement(&fixture);
    retired.admission.runtime.pause();
    let scheduler = scheduler(Duration::from_secs(60));
    let (started, waiting) = mpsc::channel();
    let (release, resume) = mpsc::channel();
    let blocker = scheduler
        .spawn_background(TaskKey::new(999), Priority::High, move || {
            started.send(()).unwrap();
            resume.recv_timeout(Duration::from_secs(20)).unwrap();
        })
        .unwrap();
    waiting.recv_timeout(Duration::from_secs(20)).unwrap();
    let observed = Arc::new(Mutex::new(Vec::new()));
    let slot = Arc::new(Mutex::new(Some(retired)));
    let (sender, receiver) = mpsc::sync_channel(1);
    let gc = scheduler
        .spawn_background_task(
            TaskKey::new(777),
            Priority::Low,
            ObservedGc {
                inner: super::super::reclamation::ReclamationTask {
                    slot: slot.clone(),
                    pins: Arc::new(Mutex::new(ReaderPins::default())),
                    task: RuntimeTaskContext::default(),
                    sender,
                },
                observed: observed.clone(),
            },
        )
        .unwrap();
    // A higher-priority operation queued after GC must run before its first
    // dispatch; a non-cooperative GC closure would occupy the sole worker.
    let seen = observed.clone();
    let urgent = scheduler
        .spawn_background(TaskKey::new(778), Priority::High, move || {
            assert!(seen.lock().unwrap().is_empty());
        })
        .unwrap();
    release.send(()).unwrap();
    blocker.join().unwrap();
    urgent.join().unwrap();
    let (retired, result) = receiver.recv_timeout(Duration::from_secs(20)).unwrap();
    result.unwrap();
    gc.join().unwrap();
    let dispatches = observed.lock().unwrap();
    assert!(dispatches.len() > 10, "GC did not yield cooperatively");
    assert!(dispatches
        .iter()
        .all(|entry| *entry == (TaskKey::new(777), Priority::Low, 2)));
    drop(dispatches);
    assert!(slot.lock().unwrap().is_none());
    release_retired_state(retired);
    scheduler.shutdown();
}

#[test]
fn queued_gc_cancellation_and_direct_maintenance_do_not_wait_for_a_worker() {
    let fixture = Fixture::new();
    let (mut store, retired) = fixture_retirement(&fixture);
    let scheduler = scheduler(Duration::from_millis(1));
    let (started, waiting) = mpsc::channel();
    let (release, resume) = mpsc::channel();
    let blocker = scheduler
        .spawn_background(TaskKey::new(991), Priority::High, move || {
            started.send(()).unwrap();
            resume.recv_timeout(Duration::from_secs(20)).unwrap();
        })
        .unwrap();
    waiting.recv_timeout(Duration::from_secs(20)).unwrap();
    let task = RuntimeTaskContext::default();
    let cancellation = task.clone();
    let executor = scheduler.clone();
    let (done, completed) = mpsc::channel();
    let owner = std::thread::spawn(move || {
        let result = super::super::reclamation::scheduled_reclaim(
            &executor,
            TaskKey::new(992),
            retired,
            Arc::new(Mutex::new(ReaderPins::default())),
            &task,
        );
        done.send(result).unwrap();
    });
    let deadline = Instant::now() + Duration::from_secs(20);
    while scheduler.background_queued() == 0 {
        assert!(Instant::now() < deadline);
        std::thread::yield_now();
    }
    cancellation.cancellation().cancel();
    let (mut retired, result) = completed.recv_timeout(Duration::from_secs(5)).unwrap();
    result.unwrap();
    // Equivalent to the CallerRequested retirement path: no scheduler worker
    // can run, yet the typed synchronous cleanup completes on this caller.
    reclaim_retired_generations(
        &mut retired,
        &Mutex::new(ReaderPins::default()),
        &RuntimeTaskContext::default(),
    )
    .unwrap();
    assert_eq!(
        store.query("MATCH (n:Memory) RETURN n").unwrap().rows.len(),
        1
    );
    owner.join().unwrap();
    release_retired_state(retired);
    release.send(()).unwrap();
    blocker.join().unwrap();
    scheduler.shutdown();
}

#[test]
fn automatic_gc_is_aged_and_makes_progress_with_competing_dispatches() {
    struct Competing(usize);
    impl Task for Competing {
        type Output = ();
        fn run(&mut self, _: &TaskContext) -> TaskProgress<()> {
            if self.0 == 0 {
                return TaskProgress::Done(());
            }
            self.0 -= 1;
            TaskProgress::Yield
        }
    }
    let fixture = Fixture::new();
    let (_store, mut retired) = fixture_retirement(&fixture);
    retired.admission.runtime.pause();
    // An effectively elapsed aging interval avoids sleep/timing assertions;
    // the real scheduler still applies its ordinary promotion rules.
    let scheduler = scheduler(Duration::from_nanos(1));
    let competitor = scheduler
        .spawn_background_task(TaskKey::new(881), Priority::High, Competing(256))
        .unwrap();
    let observed = Arc::new(Mutex::new(Vec::new()));
    let (sender, receiver) = mpsc::sync_channel(1);
    let gc = scheduler
        .spawn_background_task(
            TaskKey::new(882),
            Priority::Low,
            ObservedGc {
                inner: super::super::reclamation::ReclamationTask {
                    slot: Arc::new(Mutex::new(Some(retired))),
                    pins: Arc::new(Mutex::new(ReaderPins::default())),
                    task: RuntimeTaskContext::default(),
                    sender,
                },
                observed: observed.clone(),
            },
        )
        .unwrap();
    let (retired, result) = receiver.recv_timeout(Duration::from_secs(20)).unwrap();
    result.unwrap();
    gc.join().unwrap();
    competitor.join().unwrap();
    let dispatches = observed.lock().unwrap();
    assert!(dispatches.len() > 10);
    assert!(dispatches
        .iter()
        .all(|(key, priority, _)| *key == TaskKey::new(882) && *priority == Priority::Low));
    assert!(
        dispatches
            .iter()
            .any(|(_, _, level)| *level < Priority::Low.level()),
        "waiting GC was never aged"
    );
    drop(dispatches);
    release_retired_state(retired);
    scheduler.shutdown();
}
