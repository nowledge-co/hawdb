// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

//! The caller's admission-wait policy shapes a drain-first commit's wait
//! (#1933): an explicit `Refuse` requests one drain, an explicit `Unbounded`
//! waits past the 5 s default until a drain lets the commit fit, stops at
//! once when cancelled, and ends on an owner memory stall (#2085) with the
//! owner's typed refusal. The owner's drain attempts are deferred by
//! crowding the memory its checkpoint floor needs.

use super::*;
use hawdb_core::RuntimeAdmissionWait;

/// Runs a district commit under `task` on another thread, handing back the
/// database and sending the outcome on the returned channel.
fn spawn_district<'scope>(
    scope: &'scope std::thread::Scope<'scope, '_>,
    mut db: Database,
    lines: i64,
    task: RuntimeTaskContext,
) -> (
    std::thread::ScopedJoinHandle<'scope, Database>,
    std::sync::mpsc::Receiver<Result<()>>,
) {
    let (sender, outcome) = std::sync::mpsc::channel();
    let writer = scope.spawn(move || {
        let result = insert_line_range_in(&mut db, lines..lines + LARGE_DISTRICT_LINES, Some(task));
        sender.send(result).unwrap();
        db
    });
    (writer, outcome)
}

/// Frees the owner's memory: its next attempt can drain.
fn free_owner_memory(control: &Control, held: hawdb_qos::RuntimeRetainedMemory) {
    drop(held);
    control
        .set_governor(governor(8 * 1024 * 1024 * 1024))
        .unwrap();
}

fn assert_nothing_applied(db: &mut Database, epoch: u64, checkpoints: u64, lines: i64) {
    assert_eq!(db.commit_epoch().unwrap(), epoch);
    assert_eq!(completed(db), checkpoints);
    assert!(!db.storage_handle_poisoned().unwrap());
    assert_order_lines(db, lines);
}

/// An explicit `Refuse` requests one drain: when it completes no checkpoint
/// the commit returns `BranchBusy` at once, with that one wait as `waited`,
/// as before #1933.
#[test]
fn an_explicit_refuse_returns_busy_after_one_drain_that_completes_none() {
    let fixture = Fixture::new();
    let mut db = Database::open_with_config(&fixture.0, config()).unwrap();
    let lines = fill_below_trigger(&mut db);
    let (epoch, checkpoints) = (db.commit_epoch().unwrap(), completed(&db));
    let _held = crowd_owner_memory(&mut db);
    let task =
        RuntimeTaskContext::default().with_admission_wait_policy(RuntimeAdmissionWait::Refuse);
    let error =
        insert_line_range_in(&mut db, lines..lines + LARGE_DISTRICT_LINES, Some(task)).unwrap_err();
    let report = db.automatic_checkpoint_report().unwrap().unwrap();
    let HawDBError::BranchBusy {
        resource: "automatic checkpoint capacity",
        waited: Some(_),
        ..
    } = error
    else {
        panic!("{error}; {report:?}");
    };
    // One request: the owner deferred its drain, and the commit asked no more.
    assert!(report.deferred_attempts >= 1, "{report:?}");
    assert_nothing_applied(&mut db, epoch, checkpoints, lines);
}

/// An explicit `Unbounded` without a deadline keeps waiting past the 5 s
/// default while the owner's attempts are deferred, and commits once a
/// later attempt drains.
#[test]
fn an_explicit_unbounded_wait_outlasts_the_default_and_commits_after_a_later_drain() {
    let fixture = Fixture::new();
    let mut db = Database::open_with_config(&fixture.0, config()).unwrap();
    let lines = fill_below_trigger(&mut db);
    let (epoch, checkpoints) = (db.commit_epoch().unwrap(), completed(&db));
    let held = crowd_owner_memory(&mut db);
    let control = db.runtime.checkpoint_control_for_test();
    let deferred = control.report().unwrap().unwrap().deferred_attempts;
    let task =
        RuntimeTaskContext::default().with_admission_wait_policy(RuntimeAdmissionWait::Unbounded);
    let mut db = std::thread::scope(|scope| {
        let (writer, outcome) = spawn_district(scope, db, lines, task);
        wait_for_deferred_attempts(&control, deferred, 1, &outcome);
        let started = Instant::now();
        // Waiting past the default bound is the condition under test. The
        // owner reports a stall only after 8 denials or 60 s, well beyond.
        while started.elapsed() <= HEADROOM_DRAIN_WAIT_LIMIT + Duration::from_millis(500) {
            if let Ok(result) = outcome.try_recv() {
                panic!("the unbounded commit returned early: {result:?}");
            }
            std::thread::sleep(Duration::from_millis(50));
        }
        free_owner_memory(&control, held);
        let result = outcome.recv_timeout(Duration::from_secs(600));
        let db = writer.join().unwrap();
        result
            .expect("the commit must finish once the owner can drain")
            .unwrap_or_else(|error| panic!("the commit failed: {error}"));
        db
    });
    assert!(completed(&db) > checkpoints);
    assert_eq!(db.commit_epoch().unwrap(), epoch + 1);
    assert_order_lines(&mut db, lines + LARGE_DISTRICT_LINES);
}

/// An explicit `Unbounded` wait on an owner that reports a memory stall ends
/// with the owner's last admission denial as the retryable
/// `RuntimeAdmissionRefused`, with the time waited, and applies nothing.
#[test]
fn an_explicit_unbounded_wait_on_a_stalled_owner_returns_its_typed_refusal() {
    let fixture = Fixture::new();
    let mut db = Database::open_with_config(&fixture.0, config()).unwrap();
    let lines = fill_below_trigger(&mut db);
    let (epoch, checkpoints) = (db.commit_epoch().unwrap(), completed(&db));
    let held = crowd_owner_memory(&mut db);
    let control = db.runtime.checkpoint_control_for_test();
    let deferred = control.report().unwrap().unwrap().deferred_attempts;
    let task =
        RuntimeTaskContext::default().with_admission_wait_policy(RuntimeAdmissionWait::Unbounded);
    let mut db = std::thread::scope(|scope| {
        let (writer, outcome) = spawn_district(scope, db, lines, task);
        wait_for_deferred_attempts(&control, deferred, 1, &outcome);
        // The stall the owner reports after 8 denials or 60 s (#2085), set
        // directly so the test does not wait for it.
        control.lock().unwrap().memory_stall.stalled_since = Some(std::time::SystemTime::now());
        control.notify_all();
        let result = outcome.recv_timeout(Duration::from_secs(600));
        free_owner_memory(&control, held);
        let db = writer.join().unwrap();
        let error = result
            .expect("a stalled owner must end the unbounded wait")
            .unwrap_err();
        let HawDBError::RuntimeAdmissionRefused(refusal) = &error else {
            panic!("expected the owner's admission refusal: {error:?}");
        };
        assert!(refusal.retryable, "{refusal:?}");
        assert!(refusal.waited.is_some(), "{refusal:?}");
        assert_eq!(
            refusal.context.as_deref(),
            Some("automatic checkpoint drain stalled")
        );
        assert!(error.is_retryable());
        db
    });
    assert_nothing_applied(&mut db, epoch, checkpoints, lines);
}

/// Cancelling an explicit `Unbounded` wait stops it at once with the task's
/// own cancellation, and applies nothing.
#[test]
fn a_cancelled_unbounded_wait_stops_at_once() {
    let fixture = Fixture::new();
    let mut db = Database::open_with_config(&fixture.0, config()).unwrap();
    let lines = fill_below_trigger(&mut db);
    let (epoch, checkpoints) = (db.commit_epoch().unwrap(), completed(&db));
    let held = crowd_owner_memory(&mut db);
    let control = db.runtime.checkpoint_control_for_test();
    let deferred = control.report().unwrap().unwrap().deferred_attempts;
    let task = RuntimeTaskContext::without_deadline(hawdb_core::RuntimeCancellationToken::new())
        .with_admission_wait_policy(RuntimeAdmissionWait::Unbounded);
    let cancellation = task.cancellation().clone();
    let mut db = std::thread::scope(|scope| {
        let (writer, outcome) = spawn_district(scope, db, lines, task);
        wait_for_deferred_attempts(&control, deferred, 1, &outcome);
        cancellation.cancel();
        // Bounds only a broken run: the cancellation wakes the wait itself.
        let result = outcome.recv_timeout(Duration::from_secs(60));
        free_owner_memory(&control, held);
        let db = writer.join().unwrap();
        let error = result
            .expect("the cancelled commit must stop waiting")
            .unwrap_err();
        assert!(
            matches!(
                error,
                HawDBError::RuntimeTaskStopped(hawdb_core::RuntimeCancellationReason::Cancelled)
            ),
            "{error}"
        );
        db
    });
    assert_nothing_applied(&mut db, epoch, checkpoints, lines);
}
