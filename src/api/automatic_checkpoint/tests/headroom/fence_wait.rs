// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

//! Non-capacity frontend publication fences (`Finalizing`, `Draining`,
//! `publication_requested`, pressured `Retiring`, and pressured `Idle` waiting
//! for an attempt) are bounded by the caller's wait deadline or
//! [`HEADROOM_DRAIN_WAIT_LIMIT`] (5 s) when none is set and the caller did not
//! explicitly request `RuntimeAdmissionWait::Unbounded`, and wake immediately
//! on cancellation or task deadline expiry (#2104).

use super::*;
use hawdb_core::RuntimeAdmissionWait;
use std::collections::BTreeMap;

const SHORT_WAIT: Duration = Duration::from_millis(150);
const STUCK: Duration = Duration::from_secs(15);

fn create_params(id: i64) -> BTreeMap<String, crate::Value> {
    BTreeMap::from([
        ("id".into(), crate::Value::Int(id)),
        ("body".into(), crate::Value::String("b".into())),
    ])
}

fn count(db: &mut Database) -> i64 {
    match db
        .query("MATCH (n:Memory) RETURN count(n) AS count")
        .unwrap()
        .rows[0]["count"]
    {
        crate::Value::Int(count) => count,
        ref other => panic!("unexpected count {other:?}"),
    }
}

fn assert_capacity_busy<T: std::fmt::Debug>(result: &Result<T>) -> Duration {
    match result {
        Err(HawDBError::BranchBusy {
            resource: AUTOMATIC_CHECKPOINT_CAPACITY,
            waited: Some(waited),
            ..
        }) => *waited,
        other => panic!("expected BranchBusy with waited duration, got {other:?}"),
    }
}

fn seeded_debt(db: &Database) -> CheckpointDebtSnapshot {
    let mut debt = db
        .runtime
        .peek()
        .unwrap()
        .store
        .checkpoint_debt_snapshot()
        .unwrap();
    debt.read_only = false;
    debt.commit_epoch = debt.commit_epoch.max(debt.checkpoint_commit_epoch + 1);
    debt.delta_bytes = debt.max_delta_bytes.unwrap();
    debt
}

struct PhaseGuard(Arc<Control>);

impl PhaseGuard {
    fn set(control: Arc<Control>, phase: Phase) -> Self {
        control.lock().unwrap().phase = phase;
        control.changed.notify_all();
        Self(control)
    }
}

impl Drop for PhaseGuard {
    fn drop(&mut self) {
        self.0.state.lock().unwrap_or_else(|e| e.into_inner()).phase = Phase::Idle;
        self.0.changed.notify_all();
    }
}

/// Without a deadline (or with no task context), a commit's first-attempt
/// publication fence returns retryable `BranchBusy { waited }` after
/// `HEADROOM_DRAIN_WAIT_LIMIT` instead of blocking indefinitely (#2104).
#[test]
fn commit_first_attempt_fence_without_deadline_returns_busy_after_default_limit() {
    for task_context in [None, Some(RuntimeTaskContext::default())] {
        let fixture = Fixture::new();
        let (mut db, suspension, next) = seeded(&fixture);
        let before = count(&mut db);
        let epoch = db.commit_epoch().unwrap();
        let control = db.runtime.checkpoint_control_for_test();
        let writer_control = control.clone();
        let (waiting, entered) = mpsc::channel();
        control.lock().unwrap().frontend_wait_probe = Some(waiting);
        let (entered_tx, tx_ready) = mpsc::channel();
        let (mut db, result, elapsed) = std::thread::scope(|scope| {
            let writer = scope.spawn(move || {
                let mut tx = db.begin_transaction().unwrap();
                tx.query_with_params(
                    "CREATE (:Memory {id: $id, body: $body})",
                    &create_params(next),
                )
                .unwrap();
                tx.task_context = task_context;
                entered_tx.send(()).unwrap();
                // Wait until the test sets the fence.
                while writer_control.lock().unwrap().phase != Phase::Finalizing {
                    std::thread::yield_now();
                }
                let started = Instant::now();
                let result = tx.commit().map(|_| ());
                let elapsed = started.elapsed();
                (db, result, elapsed)
            });
            tx_ready.recv_timeout(STUCK).unwrap();
            let _guard = PhaseGuard::set(control.clone(), Phase::Finalizing);
            assert_eq!(entered.recv_timeout(STUCK).unwrap(), Phase::Finalizing);
            writer.join().unwrap()
        });
        let waited = assert_capacity_busy(&result);
        assert!(
            waited >= HEADROOM_DRAIN_WAIT_LIMIT,
            "waited {waited:?} < {HEADROOM_DRAIN_WAIT_LIMIT:?}"
        );
        assert!(
            elapsed < HEADROOM_DRAIN_WAIT_LIMIT + Duration::from_secs(5),
            "elapsed {elapsed:?}"
        );
        assert_eq!(db.commit_epoch().unwrap(), epoch);
        assert_eq!(count(&mut db), before);
        drop(suspension);
    }
}

/// Every non-capacity publication fence (`Finalizing`, `publication_requested`,
/// `Draining`, pressured `Retiring`, and pressured `Idle` waiting for an owner
/// attempt) honors a caller's explicit short `RuntimeAdmissionWait::Until`
/// deadline and returns `BranchBusy { waited }`.
#[test]
fn non_capacity_fences_honor_short_admission_wait_and_do_not_reset_deadline() {
    let fixture = Fixture::new();
    let (db, _suspension, _) = seeded(&fixture);
    let base_debt = seeded_debt(&db);
    let cases = [
        ("finalizing", Phase::Finalizing, false, false, false),
        ("publication_requested", Phase::Idle, true, false, false),
        ("draining", Phase::Draining, false, false, false),
        ("retiring_pressure", Phase::Retiring, false, true, false),
        ("idle_pressure", Phase::Idle, false, true, true),
    ];
    for (name, phase, request_publication, pressured, enabled) in cases {
        let control = Arc::new(Control::default());
        let _publication = request_publication.then(|| control.request_publication());
        {
            let mut state = control.lock().unwrap();
            if pressured {
                state.enabled = true;
                let runtime = db.runtime.peek().unwrap();
                drop(control.submit(&mut state, &runtime.store, &runtime.catalog));
                state.debt = Some(base_debt);
            }
            state.phase = phase;
            state.enabled = enabled;
            if pressured {
                assert!(needs_headroom(&state), "{name}");
                assert!(pressure_pending(&state), "{name}");
            }
        }
        let task = RuntimeTaskContext::default().with_admission_wait(SHORT_WAIT);
        let started = Instant::now();
        let result = control
            .lock_frontend_waiting(FrontendWait::new(Some(&task)))
            .map(|guard| guard.phase);
        let elapsed = started.elapsed();
        let waited = assert_capacity_busy(&result);
        assert!(waited >= SHORT_WAIT, "{name}: waited {waited:?}");
        assert!(
            elapsed < SHORT_WAIT + Duration::from_secs(2),
            "{name}: elapsed {elapsed:?}"
        );
    }

    // Switching between two non-capacity fences must keep one deadline.
    let control = Arc::new(Control::default());
    control.lock().unwrap().phase = Phase::Finalizing;
    let (waiting, entered) = mpsc::channel();
    control.lock().unwrap().frontend_wait_probe = Some(waiting);
    let writer_control = control.clone();
    let task = RuntimeTaskContext::default().with_admission_wait(Duration::from_millis(250));
    let (done, completion) = mpsc::channel();
    let started = Instant::now();
    let handle = std::thread::spawn(move || {
        let result = writer_control
            .lock_frontend_waiting(FrontendWait::new(Some(&task)))
            .map(|guard| guard.phase);
        done.send((result, started.elapsed())).unwrap();
    });
    assert_eq!(entered.recv_timeout(STUCK).unwrap(), Phase::Finalizing);
    std::thread::sleep(Duration::from_millis(120));
    control.lock().unwrap().phase = Phase::Draining;
    control.changed.notify_all();
    let (result, elapsed) = completion.recv_timeout(STUCK).unwrap();
    handle.join().unwrap();
    assert_capacity_busy(&result);
    assert!(
        elapsed >= Duration::from_millis(250),
        "returned early: {elapsed:?}"
    );
    assert!(
        elapsed < Duration::from_millis(250) + Duration::from_secs(2),
        "fence deadline reset across phase transition: {elapsed:?}"
    );
}

/// On a commit's first-attempt publication fence:
/// - cancellation wakes immediately with `RuntimeTaskStopped(Cancelled)`;
/// - a task deadline returns `RuntimeTaskStopped(DeadlineExceeded)`;
/// - explicit `RuntimeAdmissionWait::Unbounded` waits without the default
///   cap until cancelled or released.
#[test]
fn commit_first_attempt_fence_cancellation_deadline_and_unbounded() {
    // 1. Cancellation wakes immediately and applies nothing.
    {
        let fixture = Fixture::new();
        let (mut db, suspension, next) = seeded(&fixture);
        let before = count(&mut db);
        let epoch = db.commit_epoch().unwrap();
        let control = db.runtime.checkpoint_control_for_test();
        let writer_control = control.clone();
        let (waiting, entered) = mpsc::channel();
        control.lock().unwrap().frontend_wait_probe = Some(waiting);
        let task =
            RuntimeTaskContext::without_deadline(hawdb_core::RuntimeCancellationToken::new());
        let cancellation = task.cancellation().clone();
        let (tx_ready, ready) = mpsc::channel();
        let (mut db, result, elapsed) = std::thread::scope(|scope| {
            let writer = scope.spawn(move || {
                let mut tx = db.begin_transaction().unwrap();
                tx.query_with_params(
                    "CREATE (:Memory {id: $id, body: $body})",
                    &create_params(next),
                )
                .unwrap();
                tx.task_context = Some(task);
                tx_ready.send(()).unwrap();
                while writer_control.lock().unwrap().phase != Phase::Finalizing {
                    std::thread::yield_now();
                }
                let started = Instant::now();
                let result = tx.commit().map(|_| ());
                (db, result, started.elapsed())
            });
            ready.recv_timeout(STUCK).unwrap();
            let _guard = PhaseGuard::set(control.clone(), Phase::Finalizing);
            assert_eq!(entered.recv_timeout(STUCK).unwrap(), Phase::Finalizing);
            cancellation.cancel();
            writer.join().unwrap()
        });
        assert!(
            matches!(
                result,
                Err(HawDBError::RuntimeTaskStopped(
                    hawdb_core::RuntimeCancellationReason::Cancelled
                ))
            ),
            "{result:?}"
        );
        assert!(elapsed < Duration::from_secs(2), "elapsed {elapsed:?}");
        assert_eq!(db.commit_epoch().unwrap(), epoch);
        assert_eq!(count(&mut db), before);
        drop(suspension);
    }

    // 2. Task deadline returns `RuntimeTaskStopped(DeadlineExceeded)`.
    {
        let control = Arc::new(Control::default());
        control.lock().unwrap().phase = Phase::Finalizing;
        let task = RuntimeTaskContext::with_timeout(SHORT_WAIT);
        let started = Instant::now();
        let result = control
            .lock_frontend_waiting(FrontendWait::new(Some(&task)))
            .map(|guard| guard.phase);
        let elapsed = started.elapsed();
        assert!(
            matches!(
                result,
                Err(HawDBError::RuntimeTaskStopped(
                    hawdb_core::RuntimeCancellationReason::DeadlineExceeded
                ))
            ),
            "{result:?}"
        );
        assert!(elapsed >= SHORT_WAIT, "elapsed {elapsed:?}");
        assert!(
            elapsed < SHORT_WAIT + Duration::from_secs(2),
            "elapsed {elapsed:?}"
        );
    }

    // 3. Explicit `Unbounded` without a deadline waits past the default cap
    //    until cancelled, and stops immediately when cancelled.
    {
        let control = Arc::new(Control::default());
        control.lock().unwrap().phase = Phase::Finalizing;
        let (waiting, entered) = mpsc::channel();
        control.lock().unwrap().frontend_wait_probe = Some(waiting);
        let task =
            RuntimeTaskContext::without_deadline(hawdb_core::RuntimeCancellationToken::new())
                .with_admission_wait_policy(RuntimeAdmissionWait::Unbounded);
        let cancellation = task.cancellation().clone();
        let writer_control = control.clone();
        let (done, completion) = mpsc::channel();
        let handle = std::thread::spawn(move || {
            let result = writer_control
                .lock_frontend_waiting(FrontendWait::new(Some(&task)))
                .map(|guard| guard.phase);
            done.send(result).unwrap();
        });
        assert_eq!(entered.recv_timeout(STUCK).unwrap(), Phase::Finalizing);
        assert!(matches!(
            completion.recv_timeout(HEADROOM_DRAIN_WAIT_LIMIT + Duration::from_millis(200)),
            Err(mpsc::RecvTimeoutError::Timeout)
        ));
        cancellation.cancel();
        let result = completion.recv_timeout(Duration::from_secs(2)).unwrap();
        handle.join().unwrap();
        assert!(
            matches!(
                result,
                Err(HawDBError::RuntimeTaskStopped(
                    hawdb_core::RuntimeCancellationReason::Cancelled
                ))
            ),
            "{result:?}"
        );
    }
}

#[test]
fn default_draining_fence_renews_on_work_progress_up_to_total_limit() {
    let control = Arc::new(Control::default());
    let total_limit = HEADROOM_DRAIN_WAIT_LIMIT + Duration::from_secs(2);
    {
        let mut state = control.lock().unwrap();
        state.phase = Phase::Draining;
        state.capacity_wait_total_for_test = Some(total_limit);
    }
    let (waiting, entered) = mpsc::channel();
    control.lock().unwrap().frontend_wait_probe = Some(waiting);
    let stop_progress = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let progress_control = control.clone();
    let progress_stop = stop_progress.clone();
    let ticker = std::thread::spawn(move || {
        while !progress_stop.load(Ordering::Acquire) {
            std::thread::sleep(Duration::from_millis(500));
            progress_control
                .work_progress
                .fetch_add(1, Ordering::Release);
        }
    });
    let started = Instant::now();
    let result = control
        .lock_frontend_waiting(FrontendWait::new(None))
        .map(|guard| guard.phase);
    let elapsed = started.elapsed();
    stop_progress.store(true, Ordering::Release);
    ticker.join().unwrap();
    let _ = entered.try_recv();
    assert!(
        matches!(
            result,
            Err(HawDBError::BranchBusy {
                resource,
                waited: Some(waited),
                ..
            }) if resource == AUTOMATIC_CHECKPOINT_CAPACITY && waited >= total_limit - Duration::from_millis(100)
        ),
        "expected BranchBusy after total limit {total_limit:?}, got {result:?} (elapsed={elapsed:?})"
    );
    assert!(
        elapsed >= HEADROOM_DRAIN_WAIT_LIMIT + Duration::from_secs(1),
        "active draining progress was cut off early at {elapsed:?}"
    );
}

#[test]
fn default_headroom_wait_renews_on_work_progress_past_5s_limit() {
    let control = Arc::new(Control::default());
    let total_limit = HEADROOM_DRAIN_WAIT_LIMIT + Duration::from_secs(4);
    let completion_after = HEADROOM_DRAIN_WAIT_LIMIT + Duration::from_millis(750);
    {
        let mut state = control.lock().unwrap();
        state.phase = Phase::Preparing;
        state.capacity_wait_total_for_test = Some(total_limit);
        state.debt = Some(CheckpointDebtSnapshot {
            commit_epoch: 1,
            checkpoint_commit_epoch: 0,
            wal_generation: 1,
            wal_bytes: 0,
            wal_age_millis: 0,
            max_wal_bytes: None,
            max_wal_record_bytes: None,
            delta_bytes: 0,
            max_delta_bytes: None,
            read_only: false,
            wal_sync_group_active: false,
            relational_live: hawdb_storage::store::RelationalLiveOverlayDebt {
                row_entries: 95_000,
                max_row_entries: Some(100_000),
                row_resident_bytes: 10_000_000,
                max_row_resident_bytes: Some(64 * 1024 * 1024),
                ..Default::default()
            },
            append_live_bytes: 0,
            max_append_live_bytes: None,
        });
    }
    let (waiting, entered) = mpsc::channel();
    control.lock().unwrap().frontend_wait_probe = Some(waiting);
    let progress_control = control.clone();
    let owner = std::thread::spawn(move || {
        let _ = entered.recv_timeout(Duration::from_secs(15));
        let started = Instant::now();
        while started.elapsed() < completion_after {
            std::thread::sleep(Duration::from_millis(400));
            progress_control
                .work_progress
                .fetch_add(1, Ordering::Release);
        }
        let mut state = progress_control.lock().unwrap();
        state.phase = Phase::Idle;
        state.report.completed_checkpoints += 1;
        if let Some(debt) = state.debt.as_mut() {
            debt.relational_live.row_entries = 0;
            debt.relational_live.row_resident_bytes = 0;
        }
        progress_control.notify_all();
    });
    let mut drain = HeadroomDrainWait::new(None);
    let demand = RelationalLiveOverlayShortfall {
        overlay: hawdb_storage::relational::RelationalLiveOverlayKind::Row,
        commit_entries: 10_000,
        commit_bytes: 1_000_000,
        retained_entries: 95_000,
        retained_bytes: 10_000_000,
        max_entries: 100_000,
        max_bytes: 64 * 1024 * 1024,
    };
    let started = Instant::now();
    let result = control.wait_for_headroom(&mut drain, demand);
    let elapsed = started.elapsed();
    owner.join().unwrap();
    assert!(
        result.is_ok(),
        "default wait_for_headroom must renew past 5 s while progress advances, got {result:?} after {elapsed:?}"
    );
    assert!(
        elapsed >= HEADROOM_DRAIN_WAIT_LIMIT + Duration::from_millis(500),
        "expected headroom wait to outlast 5 s default limit, elapsed={elapsed:?}"
    );
}
