// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

//! The automatic checkpoint owner queues for the Background pool instead of
//! refusing at once. Host maintenance that re-admits Background work back to
//! back with immediate requests (like Mem's compaction) used to win every
//! retry, so checkpoints starved. A queued owner makes those immediate
//! requests yield (`queued_ahead`), joins the queue FIFO behind earlier
//! Background waiters, and stopping the database while it is queued leaves
//! no waiter or permit behind.

use super::*;
use crate::DatabaseConfig;
use hawdb_core::RuntimeTaskContext;
use hawdb_qos::{
    IoConcurrencyBudget, RuntimeGovernor, RuntimeGovernorConfig, RuntimeMemorySnapshot,
    RuntimePermit, RuntimeResourceBudget, RuntimeResourceSnapshot, RuntimeWorkRequest,
};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

/// Checkpoints must complete well within this bound; on main the owner kept
/// losing the slot for all of it.
const BOUND: Duration = Duration::from_secs(20);

struct Directory(std::path::PathBuf);

impl Drop for Directory {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn directory(name: &str) -> Directory {
    let path = std::env::temp_dir().join(format!(
        "hawdb-ckq-{name}-{}",
        hawdb_core::generate_uuidv7().unwrap()
    ));
    std::fs::create_dir_all(&path).unwrap();
    Directory(path)
}

/// Four CPUs, but one Background task at a time.
fn governor() -> RuntimeGovernor {
    RuntimeGovernor::new(
        RuntimeGovernorConfig {
            memory_budget_bytes: Some(1 << 30),
            background_task_limit: NonZeroUsize::new(1),
            ..RuntimeGovernorConfig::shared_host()
        },
        RuntimeResourceSnapshot::from_parts(
            RuntimeResourceBudget::from_limits(NonZeroUsize::new(4).unwrap(), None, None),
            RuntimeMemorySnapshot::from_limits(Some(8 << 30), Some(6 << 30), None, None, None),
        ),
        IoConcurrencyBudget::new(2, 1),
    )
}

fn maintenance() -> RuntimeWorkRequest {
    RuntimeWorkRequest::background_maintenance(0)
}

fn database(directory: &Directory, governor: &RuntimeGovernor) -> Database {
    let mut db = Database::open_with_config(
        directory.0.join("database"),
        DatabaseConfig {
            automatic_checkpoint_max_age: Duration::from_millis(20),
            ..Default::default()
        },
    )
    .unwrap();
    db.set_runtime_governor(governor.clone());
    db.query_sql("CREATE TABLE progress (id BIGINT PRIMARY KEY)")
        .unwrap();
    db
}

fn completed_checkpoints(db: &Database) -> u64 {
    db.automatic_checkpoint_report()
        .unwrap()
        .map_or(0, |report| report.completed_checkpoints)
}

fn write(db: &mut Database, id: &mut i64) {
    db.query_sql(&format!("INSERT INTO progress (id) VALUES ({id})"))
        .unwrap();
    *id += 1;
}

fn write_through_checkpoints(db: &mut Database, id: &mut i64, checkpoints: u64) {
    let target = completed_checkpoints(db) + checkpoints;
    let started = Instant::now();
    while completed_checkpoints(db) < target {
        write(db, id);
        assert!(
            started.elapsed() < BOUND,
            "automatic checkpoint starved for the Background slot: {:?}",
            db.automatic_checkpoint_report().unwrap()
        );
        std::thread::sleep(Duration::from_millis(5));
    }
}

fn wait_for_waiters(governor: &RuntimeGovernor, db: &mut Database, id: &mut i64, waiters: usize) {
    let started = Instant::now();
    while governor.snapshot().queued_admission_waiters < waiters {
        write(db, id);
        assert!(
            started.elapsed() < BOUND,
            "expected {waiters} queued waiters: {:?}",
            governor.snapshot()
        );
        std::thread::sleep(Duration::from_millis(5));
    }
}

fn wait_for_no_waiters(governor: &RuntimeGovernor) {
    let started = Instant::now();
    while governor.snapshot().queued_admission_waiters != 0 {
        assert!(
            started.elapsed() < BOUND,
            "queued admission waiter did not drain after contention ended: {:?}",
            governor.snapshot()
        );
        std::thread::sleep(Duration::from_millis(1));
    }
}

#[test]
fn checkpoint_owner_wins_the_slot_from_back_to_back_immediate_maintenance() {
    let directory = directory("hammer");
    let governor = governor();
    let mut db = database(&directory, &governor);
    let stop = Arc::new(AtomicBool::new(false));
    let (holds, yields) = (Arc::new(AtomicUsize::new(0)), Arc::new(AtomicUsize::new(0)));
    // Mem-like compaction: hold the only Background slot, release it and
    // re-admit at once with an immediate request.
    let hammer = {
        let (governor, stop) = (governor.clone(), Arc::clone(&stop));
        let (holds, yields) = (Arc::clone(&holds), Arc::clone(&yields));
        std::thread::spawn(move || {
            while !stop.load(Ordering::Acquire) {
                match governor.try_admit(maintenance()) {
                    Ok(permit) => {
                        holds.fetch_add(1, Ordering::Relaxed);
                        std::thread::sleep(Duration::from_millis(20));
                        drop(permit);
                    }
                    Err(error) => {
                        assert!(error.is_retryable(), "{error:?}");
                        if error.code == hawdb_qos::RuntimeAdmissionCode::QueuedAhead {
                            yields.fetch_add(1, Ordering::Relaxed);
                        }
                        std::thread::sleep(Duration::from_millis(1));
                    }
                }
            }
        })
    };
    let mut id = 0;
    write_through_checkpoints(&mut db, &mut id, 3);
    stop.store(true, Ordering::Release);
    hammer.join().unwrap();
    assert!(holds.load(Ordering::Relaxed) > 0);
    // The hammer yielded to the queued owner instead of starving it.
    assert!(yields.load(Ordering::Relaxed) > 0);
    // If the owner queued while the hammer held its final permit, give the
    // woken owner thread a bounded window to dequeue once the slot is free.
    wait_for_no_waiters(&governor);
    drop(db);
    assert_eq!(governor.snapshot().queued_admission_waiters, 0);
}

/// Suspends the automatic checkpoint owner and claims the single Background
/// slot once any in-flight attempt drains so slow setup before holding the slot
/// cannot race with `try_admit`.
fn acquire_idle_maintenance_holder(
    db: &mut Database,
    governor: &RuntimeGovernor,
) -> (RuntimePermit, Option<impl std::fmt::Debug + use<>>) {
    // Suspension cancels an attempt in flight without waiting for it, so its
    // permit or queue entry can outlive this call briefly.
    let suspended = db.suspend_automatic_checkpoint_for_test().unwrap();
    let started = Instant::now();
    let holder = loop {
        if governor.snapshot().queued_admission_waiters == 0
            && let Ok(permit) = governor.try_admit(maintenance())
        {
            break permit;
        }
        assert!(started.elapsed() < BOUND, "{:?}", governor.snapshot());
        std::thread::sleep(Duration::from_millis(1));
    };
    (holder, suspended)
}

#[test]
fn checkpoint_owner_queues_fifo_behind_background_waiters() {
    let directory = directory("fifo");
    let governor = governor();
    let mut db = database(&directory, &governor);
    let mut id = 0;
    // Hold the owner off while the waiters queue: an owner queued to plan the
    // setup writes would be counted as one of them and let the second waiter
    // start before the first had queued.
    let (holder, suspended) = acquire_idle_maintenance_holder(&mut db, &governor);
    let order = Arc::new(Mutex::new(Vec::new()));
    // Replay-like callers queued for the slot before the checkpoint.
    let waiters = (0..2)
        .map(|index| {
            let (shared, order) = (governor.clone(), Arc::clone(&order));
            let thread = std::thread::spawn(move || {
                let permit = shared
                    .admit_waiting(maintenance(), &RuntimeTaskContext::default(), None)
                    .unwrap();
                order.lock().unwrap().push(index);
                std::thread::sleep(Duration::from_millis(30));
                drop(permit);
            });
            let started = Instant::now();
            while governor.snapshot().queued_admission_waiters <= index {
                assert!(started.elapsed() < BOUND);
                std::thread::yield_now();
            }
            thread
        })
        .collect::<Vec<_>>();
    assert_eq!(governor.snapshot().queued_admission_waiters, 2);
    drop(suspended);
    let before = completed_checkpoints(&db);
    // The owner joins the queue behind them instead of refusing at once.
    wait_for_waiters(&governor, &mut db, &mut id, 3);
    assert_eq!(completed_checkpoints(&db), before);
    drop(holder);
    for waiter in waiters {
        waiter.join().unwrap();
    }
    assert_eq!(*order.lock().unwrap(), [0, 1]);
    write_through_checkpoints(&mut db, &mut id, 2);
    assert_eq!(governor.snapshot().queued_admission_waiters, 0);
}

#[test]
fn closing_the_database_while_the_owner_is_queued_leaks_no_waiter_or_permit() {
    let directory = directory("stop");
    let governor = governor();
    let mut db = database(&directory, &governor);
    let (holder, suspended) = acquire_idle_maintenance_holder(&mut db, &governor);
    drop(suspended);
    let mut id = 0;
    wait_for_waiters(&governor, &mut db, &mut id, 1);
    let started = Instant::now();
    drop(db);
    // Stop cancels the owner task, which ends its queued wait at once.
    assert!(
        started.elapsed() < Duration::from_secs(4),
        "{:?}",
        started.elapsed()
    );
    let snapshot = governor.snapshot();
    assert_eq!(snapshot.queued_admission_waiters, 0, "{snapshot:?}");
    assert_eq!(snapshot.active_background_tasks, 1, "{snapshot:?}");
    drop(holder);
    let snapshot = governor.snapshot();
    assert_eq!(snapshot.active_background_tasks, 0, "{snapshot:?}");
    assert_eq!(snapshot.admitted_memory_bytes, 0, "{snapshot:?}");
}
