// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

use super::*;
use hawdb_scheduler::{Task, TaskContext, TaskProgress};
use std::sync::mpsc;

fn retired(fixture: &Fixture) -> (Database, Retired) {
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
    let catalog = guard.catalog.clone();
    let store = &mut guard.store;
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

#[test]
fn automatic_gc_starts_low_keeps_its_key_and_finishes_after_competing_work() {
    let fixture = Fixture::new();
    let (_store, mut retired) = retired(&fixture);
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
    let (mut store, retired) = retired(&fixture);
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
    let (_store, mut retired) = retired(&fixture);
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
