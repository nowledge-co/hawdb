// Copyright 2026 Nowledge
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! A drain-first large commit interrupted while it waits: a cancelled task,
//! an expired deadline, or a process stop during the requested drain (#1479).
//! These run in their own partition, apart from the drain-first successes.

use super::*;

/// A concurrent-handle commit whose task is cancelled while it waits for the
/// drain it requested stops at once with its cancellation (#1933) and
/// applies nothing: no WAL append or new epoch, no rows, and its admission,
/// transaction locks and the commit sequencer are released.
#[test]
fn a_commit_cancelled_while_waiting_for_its_drain_applies_nothing_and_releases_admission() {
    use hawdb_qos::{
        IoConcurrencyBudget, RuntimeGovernor, RuntimeGovernorConfig, RuntimeMemorySnapshot,
        RuntimeResourceBudget, RuntimeResourceSnapshot, RuntimeWorkPriority, RuntimeWorkRequest,
    };
    let fixture = Fixture::new();
    let mut db = Database::open_with_config(&fixture.0, config()).unwrap();
    let lines = fill_below_trigger(&mut db);
    let epoch = db.commit_epoch().unwrap();
    let before = completed(&db);
    let pause = RequestedDrainPause::install(&db);
    // A host governor that admits the transaction; the checkpoint owner keeps
    // its own resources, so the permit cannot starve the drain.
    let governor = RuntimeGovernor::new(
        RuntimeGovernorConfig {
            memory_budget_bytes: Some(1024 * 1024 * 1024),
            ..RuntimeGovernorConfig::shared_host()
        },
        RuntimeResourceSnapshot::from_parts(
            RuntimeResourceBudget::from_limits(std::num::NonZeroUsize::new(4).unwrap(), None, None),
            RuntimeMemorySnapshot::from_limits(Some(1 << 31), Some(1 << 31), None, None, None),
        ),
        IoConcurrencyBudget::new(2, 1),
    );
    let permit = governor
        .try_admit(
            RuntimeWorkRequest::mutation(RuntimeWorkPriority::Foreground, 256 * 1024 * 1024)
                .with_result_bytes(1024 * 1024),
        )
        .unwrap();
    let context = waiting_task();
    let cancellation = context.cancellation().clone();
    let db = db.into_concurrent();
    let error = std::thread::scope(|scope| {
        let writer = scope.spawn(|| {
            let mut transaction = db
                .begin_admitted_transaction(
                    crate::ConcurrentTransactionOptions::default(),
                    permit,
                    context,
                )
                .unwrap();
            stage_district(&mut transaction, lines..lines + DISTRICT_LINES);
            transaction.commit()
        });
        pause.wait_until_drain_is_held();
        assert_eq!(governor.snapshot().active_foreground_tasks, 1);
        cancellation.cancel();
        // Wait for the cancelled writer to exit and clear `headroom_demand`
        // before releasing the owner, so the owner never starts a drain for
        // the cancelled commit.
        let error = writer.join().unwrap().unwrap_err();
        pause.release();
        error
    });
    assert!(
        error
            .to_string()
            .contains("runtime task stopped: cancelled"),
        "{error}"
    );
    // The cancellation woke the waiting commit before the held owner started
    // its drain; with the commit gone, nothing makes that drain due.
    assert_eq!(db.commit_epoch().unwrap(), epoch);
    let report = db.automatic_checkpoint_report().unwrap().unwrap();
    assert_eq!(report.completed_checkpoints, before, "{report:?}");
    assert!(!report.preparing, "{report:?}");
    assert_line_absent(db.query_sql(&line_query(lines)).unwrap().rows, lines);
    assert_eq!(governor.snapshot().active_foreground_tasks, 0);
    assert_eq!(governor.snapshot().admitted_memory_bytes, 0);
    // The sequencer and the district's keys are free: a commit to the same
    // keys succeeds and would conflict had the district been applied.
    db.query_sql(&order_lines_sql(lines..lines + ORDER_LINES_PER_COMMIT))
        .unwrap();
    assert_eq!(db.commit_epoch().unwrap(), epoch + 1);
    drop(db);
    let mut reopened = Database::open_with_config(&fixture.0, config()).unwrap();
    let lines = lines + ORDER_LINES_PER_COMMIT;
    assert_order_lines(&mut reopened, lines);
    assert_line_absent(reopened.query_sql(&line_query(lines)).unwrap().rows, lines);
}

/// A single-handle commit whose deadline passes while it waits for the drain
/// it requested applies nothing and leaves the handle writable.
#[test]
fn a_commit_whose_deadline_expires_while_waiting_for_its_drain_applies_nothing() {
    let fixture = Fixture::new();
    let mut db = Database::open_with_config(&fixture.0, config()).unwrap();
    let lines = fill_below_trigger(&mut db);
    let epoch = db.commit_epoch().unwrap();
    let before = completed(&db);
    let pause = RequestedDrainPause::install(&db);
    let (deadline_sender, deadline_receiver) = std::sync::mpsc::channel();
    let (mut db, result) = std::thread::scope(|scope| {
        let writer = scope.spawn(move || {
            let result = {
                let mut transaction = db.begin_transaction().unwrap();
                for sql in order_line_statements(lines..lines + DISTRICT_LINES) {
                    transaction.query_sql(&sql).unwrap();
                }
                // The deadline covers only the commit: its first attempt and
                // the task check before the wait finish well inside it, and
                // the test lets it pass while the drain is held.
                let context = RuntimeTaskContext::with_timeout(Duration::from_secs(8));
                deadline_sender.send(context.deadline().unwrap()).unwrap();
                transaction.task_context = Some(context);
                transaction.commit().map(|_| ())
            };
            (db, result)
        });
        pause.wait_until_drain_is_held();
        let deadline = deadline_receiver.recv().unwrap();
        // Waiting for the clock is the condition under test, not a handoff.
        std::thread::sleep(deadline.saturating_duration_since(Instant::now()));
        assert!(Instant::now() >= deadline);
        // Wait for the expired writer to exit and clear `headroom_demand`
        // before releasing the owner, so the owner never starts a drain for
        // the expired commit.
        let outcome = writer.join().unwrap();
        pause.release();
        outcome
    });
    let error = result.unwrap_err();
    assert!(
        error
            .to_string()
            .contains("runtime task stopped: deadline_exceeded"),
        "{error}"
    );
    // The deadline itself ended the wait, before the held owner started the
    // drain (#1933).
    assert_eq!(db.commit_epoch().unwrap(), epoch);
    assert_eq!(completed(&db), before);
    assert!(!db.storage_handle_poisoned().unwrap());
    assert_line_absent(db.query_sql(&line_query(lines)).unwrap().rows, lines);
    // The runtime and publication barrier were released: the same district
    // now commits, draining first.
    insert_line_range(&mut db, lines..lines + DISTRICT_LINES).unwrap();
    assert!(completed(&db) > before);
    assert_eq!(db.commit_epoch().unwrap(), epoch + 1);
    let lines = lines + DISTRICT_LINES;
    drop(db);
    let mut reopened = Database::open_with_config(&fixture.0, config()).unwrap();
    assert_order_lines(&mut reopened, lines);
}

/// Polls `report` until the owner completed a checkpoint after `before`.
fn wait_until_completed(
    report: impl Fn() -> Result<Option<AutomaticCheckpointReport>>,
    before: u64,
) {
    // Bounds only a broken run; the released drain completes on its own.
    let bound = Instant::now() + Duration::from_secs(600);
    while report().unwrap().unwrap().completed_checkpoints <= before {
        assert!(Instant::now() < bound, "the released drain never completed");
        std::thread::sleep(Duration::from_millis(5));
    }
}

/// Holds the owner inside the preparation of the drain a large commit
/// requested, while that commit waits there for capacity. The policy clock
/// is frozen, so only the test expires the bounded capacity wait.
///
/// The owner is first held where it starts the requested drain (as
/// [`RequestedDrainPause`] does), so the preparation hold is armed only for
/// that drain, never for one the owner started on its own while the commit
/// was still staging. Each owner hold gives up after 15 s.
struct PreparingDrainPause {
    control: Arc<Control>,
    idle_paused: std::sync::mpsc::Receiver<()>,
    resume_idle: std::sync::mpsc::Sender<()>,
    catch_up_paused: std::sync::mpsc::Receiver<()>,
    resume_catch_up: std::sync::mpsc::Sender<()>,
    catch_up: Arc<OwnerPauseProbe>,
    writer_waiting: std::sync::mpsc::Receiver<Phase>,
    frozen: Instant,
}

impl PreparingDrainPause {
    fn install(db: &Database) -> Self {
        let control = db.runtime.checkpoint_control_for_test();
        let frozen = Instant::now();
        control.set_frontend_time(frozen);
        let (paused, idle_paused) = std::sync::mpsc::channel();
        let (resume_idle, idle_continuation) = std::sync::mpsc::channel();
        let (caught_up, catch_up_paused) = std::sync::mpsc::channel();
        let (resume_catch_up, catch_up_continuation) = std::sync::mpsc::channel();
        let (waiting, writer_waiting) = std::sync::mpsc::channel();
        {
            let mut state = control.lock().unwrap();
            assert_eq!(state.phase, Phase::Idle);
            state.idle_start_probe = Some(Arc::new(OwnerPauseProbe {
                paused,
                resume: Mutex::new(idle_continuation),
            }));
            state.frontend_wait_probe = Some(waiting);
        }
        Self {
            control,
            idle_paused,
            resume_idle,
            catch_up_paused,
            resume_catch_up,
            catch_up: Arc::new(OwnerPauseProbe {
                paused: caught_up,
                resume: Mutex::new(catch_up_continuation),
            }),
            writer_waiting,
            frozen,
        }
    }

    /// Returns `None` once the commit waits for capacity while the owner
    /// holds the requested drain in preparation, or the commit's outcome if
    /// it finished first (its deadline can pass before the hold under load).
    fn hold_capacity_wait<T>(&self, outcome: &std::sync::mpsc::Receiver<T>) -> Option<T> {
        // Bounds only a broken run; no step is a timing assumption.
        self.hold_capacity_wait_within(outcome, Duration::from_secs(600))
    }

    /// [`Self::hold_capacity_wait`], failing once `limit` passes. Nothing
    /// here wakes the commit: it must observe the started drain on its own.
    fn hold_capacity_wait_within<T>(
        &self,
        outcome: &std::sync::mpsc::Receiver<T>,
        limit: Duration,
    ) -> Option<T> {
        // Staging and the first attempt take as long as the host needs; only
        // a broken run reaches this bound.
        let bound = Instant::now() + Duration::from_secs(600);
        let poll = Duration::from_millis(10);
        loop {
            if let Ok(result) = outcome.try_recv() {
                return Some(result);
            }
            if self.idle_paused.recv_timeout(poll).is_ok() {
                break;
            }
            assert!(
                Instant::now() < bound,
                "the large commit must make a drain due"
            );
        }
        self.control.lock().unwrap().catch_up_probe = Some(Arc::clone(&self.catch_up));
        self.resume_idle.send(()).unwrap();
        // `limit` runs from the drain's start to the commit's capacity wait.
        let started = Instant::now();
        let mut held = false;
        let mut waiting = false;
        while !(held && waiting) {
            if let Ok(result) = outcome.try_recv() {
                return Some(result);
            }
            held |= self.catch_up_paused.recv_timeout(poll).is_ok();
            while let Ok(phase) = self.writer_waiting.try_recv() {
                waiting = phase == Phase::Preparing;
            }
            assert!(
                waiting || started.elapsed() < limit,
                "the large commit must wait for its drain's capacity once it starts"
            );
            assert!(
                Instant::now() < bound,
                "the owner must hold the drain in preparation"
            );
        }
        assert_eq!(self.control.lock().unwrap().phase, Phase::Preparing);
        None
    }

    /// Moves the policy clock past the bounded capacity wait and wakes the
    /// waiting commit. Before #1933 a commit still waiting then returned
    /// `BranchBusy`, whatever its own task had become.
    fn expire_capacity_wait(&self) {
        self.control.set_frontend_time(
            self.frozen + PREPARATION_CAPACITY_WAIT_LIMIT + Duration::from_millis(1),
        );
    }

    fn release(self) {
        {
            let mut state = self.control.lock().unwrap();
            state.idle_start_probe = None;
            state.catch_up_probe = None;
            state.frontend_wait_probe = None;
        }
        *self.control.frontend_clock.lock().unwrap() = None;
        // Whichever hold is active resumes; the other message is unused.
        let _ = self.resume_idle.send(());
        let _ = self.resume_catch_up.send(());
        self.control.notify_all();
    }
}

/// A commit fenced while the idle owner had not yet started the drain it
/// requested is released when the drain starts: the owner notifies on
/// entering preparation, so the commit moves on to the drain's capacity
/// wait without any other wake (#1933). Before that notification it stayed
/// fenced until a later one; here the held owner then gives up after 15 s.
#[test]
fn a_commit_fenced_for_its_drain_moves_on_when_the_drain_starts() {
    let fixture = Fixture::new();
    let mut db = Database::open_with_config(&fixture.0, config()).unwrap();
    let lines = fill_below_trigger(&mut db);
    let epoch = db.commit_epoch().unwrap();
    let pause = PreparingDrainPause::install(&db);
    let permit = district_permit(&transaction_governor());
    let db = db.into_concurrent();
    let (sender, outcome) = std::sync::mpsc::channel();
    std::thread::scope(|scope| {
        let writer = scope.spawn(|| {
            let mut transaction = db
                .begin_admitted_transaction(
                    crate::ConcurrentTransactionOptions::default(),
                    permit,
                    waiting_task(),
                )
                .unwrap();
            stage_district(&mut transaction, lines..lines + DISTRICT_LINES);
            sender.send(transaction.commit().map(|_| ())).unwrap();
        });
        // Well inside the held owner's 15 s, far above a notification.
        let early = pause.hold_capacity_wait_within(&outcome, Duration::from_secs(12));
        pause.release();
        if let Some(result) = early {
            writer.join().unwrap();
            panic!("the commit was not woken when its drain started: {result:?}");
        }
        outcome
            .recv_timeout(Duration::from_secs(600))
            .expect("the commit must finish after its drain")
            .unwrap_or_else(|error| panic!("the commit failed: {error}"));
        writer.join().unwrap();
    });
    assert_eq!(db.commit_epoch().unwrap(), epoch + 1);
}

/// A commit whose task is cancelled while it waits for capacity during the
/// drain it requested stops with its own cancellation at once, not with the
/// `BranchBusy` its expiring capacity wait reported before #1933. It applied
/// nothing, released its admission and locks, and waited without the commit
/// sequencer: the released drain completes and the same keys commit.
#[test]
fn a_commit_cancelled_during_its_drains_capacity_wait_stops_with_its_cancellation() {
    let fixture = Fixture::new();
    let mut db = Database::open_with_config(&fixture.0, config()).unwrap();
    let lines = fill_below_trigger(&mut db);
    let epoch = db.commit_epoch().unwrap();
    let before = completed(&db);
    let pause = PreparingDrainPause::install(&db);
    let governor = transaction_governor();
    let permit = district_permit(&governor);
    let context = waiting_task();
    let cancellation = context.cancellation().clone();
    let db = db.into_concurrent();
    let (sender, outcome) = std::sync::mpsc::channel();
    let error = std::thread::scope(|scope| {
        let writer = scope.spawn(|| {
            let mut transaction = db
                .begin_admitted_transaction(
                    crate::ConcurrentTransactionOptions::default(),
                    permit,
                    context,
                )
                .unwrap();
            stage_district(&mut transaction, lines..lines + DISTRICT_LINES);
            sender.send(transaction.commit()).unwrap();
        });
        // Nothing cancels the commit before the hold, so it cannot finish first.
        if let Some(result) = pause.hold_capacity_wait(&outcome) {
            pause.release();
            panic!("the commit finished before its capacity wait: {result:?}");
        }
        cancellation.cancel();
        pause.expire_capacity_wait();
        // Received before the owner is released, so the drain cannot end the
        // wait first. Bounds only a broken run.
        let result = outcome.recv_timeout(Duration::from_secs(600));
        pause.release();
        writer.join().unwrap();
        result
            .expect("the cancelled commit must stop waiting")
            .unwrap_err()
    });
    assert!(
        matches!(
            error,
            HawDBError::RuntimeTaskStopped(hawdb_core::RuntimeCancellationReason::Cancelled)
        ),
        "{error}"
    );
    assert_eq!(governor.snapshot().active_foreground_tasks, 0);
    assert_eq!(governor.snapshot().admitted_memory_bytes, 0);
    wait_until_completed(|| db.automatic_checkpoint_report(), before);
    assert_eq!(db.commit_epoch().unwrap(), epoch);
    assert_line_absent(db.query_sql(&line_query(lines)).unwrap().rows, lines);
    db.query_sql(&order_lines_sql(lines..lines + ORDER_LINES_PER_COMMIT))
        .unwrap();
    assert_eq!(db.commit_epoch().unwrap(), epoch + 1);
}

/// A commit whose deadline passes while it waits for capacity during the
/// drain it requested ends that wait at its deadline with its own
/// `deadline_exceeded`, not the `BranchBusy` the expiring capacity wait
/// reported before #1933, and applies nothing.
#[test]
fn a_commit_whose_deadline_passes_during_its_drains_capacity_wait_gets_its_deadline() {
    let fixture = Fixture::new();
    let mut db = Database::open_with_config(&fixture.0, config()).unwrap();
    let lines = fill_below_trigger(&mut db);
    let epoch = db.commit_epoch().unwrap();
    let pause = PreparingDrainPause::install(&db);
    let (deadline_sender, deadline_receiver) = std::sync::mpsc::channel();
    let (sender, outcome) = std::sync::mpsc::channel();
    let mut db = std::thread::scope(|scope| {
        let writer = scope.spawn(move || {
            let result = {
                let mut transaction = db.begin_transaction().unwrap();
                for sql in order_line_statements(lines..lines + DISTRICT_LINES) {
                    transaction.query_sql(&sql).unwrap();
                }
                // Long enough for the drain to reach the held preparation;
                // the held owner gives up 15 s after it is held.
                let context = RuntimeTaskContext::with_timeout(Duration::from_secs(8));
                deadline_sender.send(context.deadline().unwrap()).unwrap();
                transaction.task_context = Some(context);
                transaction.commit().map(|_| ())
            };
            sender.send(result).unwrap();
            db
        });
        // Under heavy load the deadline can pass before the hold; the commit
        // then stops at an earlier wait with the same error.
        let early = pause.hold_capacity_wait(&outcome);
        let result = match early {
            Some(result) => Ok(result),
            None => {
                let deadline = deadline_receiver.recv().unwrap();
                // Waiting for the clock is the condition under test.
                std::thread::sleep(deadline.saturating_duration_since(Instant::now()));
                pause.expire_capacity_wait();
                outcome.recv_timeout(Duration::from_secs(600))
            }
        };
        pause.release();
        let db = writer.join().unwrap();
        let error = result
            .expect("the expired commit must stop waiting")
            .unwrap_err();
        assert!(
            matches!(
                error,
                HawDBError::RuntimeTaskStopped(
                    hawdb_core::RuntimeCancellationReason::DeadlineExceeded
                )
            ),
            "{error}"
        );
        db
    });
    assert_eq!(db.commit_epoch().unwrap(), epoch);
    assert!(!db.storage_handle_poisoned().unwrap());
    assert_line_absent(db.query_sql(&line_query(lines)).unwrap().rows, lines);
    insert_line_range(&mut db, lines..lines + DISTRICT_LINES).unwrap();
    assert_eq!(db.commit_epoch().unwrap(), epoch + 1);
    assert_order_lines(&mut db, lines + DISTRICT_LINES);
}

/// The owner can drain but defers its attempts (a memory denial). The commit
/// that needs the drain does not fail on the first deferred attempt, as it
/// did before #1933: it asks again only once the owner's memory backoff has
/// passed (100 ms, then 200 ms), and commits once a later attempt drains,
/// all within its own deadline.
#[test]
fn a_commit_whose_first_drain_is_deferred_keeps_waiting_and_commits_within_its_deadline() {
    let fixture = Fixture::new();
    let mut db = Database::open_with_config(&fixture.0, config()).unwrap();
    let lines = fill_below_trigger(&mut db);
    let (epoch, checkpoints) = (db.commit_epoch().unwrap(), completed(&db));
    let held = crowd_owner_memory(&mut db);
    let control = db.runtime.checkpoint_control_for_test();
    let deferred = control.report().unwrap().unwrap().deferred_attempts;
    let (started_sender, started) = std::sync::mpsc::channel();
    let (sender, outcome) = std::sync::mpsc::channel();
    let mut db = std::thread::scope(|scope| {
        let writer = scope.spawn(move || {
            let result = {
                let mut transaction = db.begin_transaction().unwrap();
                for sql in order_line_statements(lines..lines + LARGE_DISTRICT_LINES) {
                    transaction.query_sql(&sql).unwrap();
                }
                transaction.task_context =
                    Some(RuntimeTaskContext::with_timeout(Duration::from_secs(600)));
                started_sender.send(Instant::now()).unwrap();
                transaction.commit().map(|_| ())
            };
            sender.send(result).unwrap();
            db
        });
        let started = started.recv_timeout(Duration::from_secs(600)).unwrap();
        wait_for_deferred_attempts(&control, deferred, 3, &outcome);
        // Three attempts span at least the two backoffs between them: the
        // commit never re-requested a drain the owner was backing off from.
        let elapsed = started.elapsed();
        assert!(elapsed >= Duration::from_millis(300), "{elapsed:?}");
        drop(held);
        control
            .set_governor(governor(8 * 1024 * 1024 * 1024))
            .unwrap();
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

/// While a concurrent-handle commit waits for its deferred drain, it holds
/// no commit sequencer, runtime or publication barrier: another writer's
/// commits complete and the owner keeps attempting the drain. Before #1933
/// the commit failed with `BranchBusy` at the first deferred attempt; a wait
/// inside the sequencer would block the other writer until the timeout here.
#[test]
fn another_writer_commits_while_a_large_commit_waits_for_its_deferred_drain() {
    let fixture = Fixture::new();
    let mut db = Database::open_with_config(&fixture.0, config()).unwrap();
    create_order_line(&mut db);
    db.query_sql("CREATE TABLE ticks (id BIGINT PRIMARY KEY, payload TEXT)")
        .unwrap();
    db.settle_pending_schema_checkpoints().unwrap();
    let lines = fill_order_lines(&mut db);
    let (epoch, checkpoints) = (db.commit_epoch().unwrap(), completed(&db));
    let held = crowd_owner_memory(&mut db);
    let control = db.runtime.checkpoint_control_for_test();
    let deferred = control.report().unwrap().unwrap().deferred_attempts;
    let governor_for_permit = transaction_governor();
    let permit = district_permit(&governor_for_permit);
    let db = db.into_concurrent();
    let (sender, outcome) = std::sync::mpsc::channel();
    let (ticks_sender, ticks_done) = std::sync::mpsc::channel();
    std::thread::scope(|scope| {
        let district = scope.spawn(|| {
            let mut transaction = db
                .begin_admitted_transaction(
                    crate::ConcurrentTransactionOptions::default(),
                    permit,
                    RuntimeTaskContext::with_timeout(Duration::from_secs(600)),
                )
                .unwrap();
            stage_district(&mut transaction, lines..lines + DISTRICT_LINES);
            sender.send(transaction.commit().map(|_| ())).unwrap();
        });
        wait_for_deferred_attempts(&control, deferred, 1, &outcome);
        let writer = scope.spawn(|| {
            for id in 0..TICKS {
                db.query_sql_with_params(
                    "INSERT INTO ticks (id, payload) VALUES ($1, $2)",
                    &[Value::Int(id), Value::String(format!("tick-{id}"))],
                )
                .unwrap_or_else(|error| panic!("tick {id} failed: {error}"));
            }
            ticks_sender.send(()).unwrap();
        });
        // Bounds a regression that blocks the writer behind the waiting
        // commit; the drain stays deferred until the memory is released.
        let ticks = ticks_done.recv_timeout(Duration::from_secs(120));
        let waiting = matches!(
            outcome.try_recv(),
            Err(std::sync::mpsc::TryRecvError::Empty)
        );
        if ticks.is_ok() {
            // The owner keeps attempting the drain while the commit waits.
            wait_for_deferred_attempts(&control, deferred, 2, &outcome);
        }
        drop(held);
        control
            .set_governor(governor(8 * 1024 * 1024 * 1024))
            .unwrap();
        let result = outcome.recv_timeout(Duration::from_secs(600));
        writer.join().unwrap();
        district.join().unwrap();
        ticks.expect("another writer must commit while the large commit waits");
        assert!(
            waiting,
            "the large commit must still wait while the ticks commit"
        );
        result
            .expect("the large commit must finish once the owner can drain")
            .unwrap_or_else(|error| panic!("district commit failed: {error}"));
    });
    let report = db.automatic_checkpoint_report().unwrap().unwrap();
    assert!(report.completed_checkpoints > checkpoints, "{report:?}");
    assert_eq!(db.commit_epoch().unwrap(), epoch + 1 + TICKS as u64);
    let count = db
        .query_sql("SELECT COUNT(*) AS n FROM ticks")
        .unwrap()
        .rows
        .into_rows();
    assert_eq!(count[0].get("n"), Some(&Value::Int(TICKS)));
    drop(db);
    let mut reopened = Database::open_with_config(&fixture.0, config()).unwrap();
    assert_order_lines(&mut reopened, lines + DISTRICT_LINES);
}

const PREDRAIN_CHILD_ENV: &str = "HAWDB_TEST_LIVE_OVERLAY_PREDRAIN_CHILD";

#[test]
fn pre_drain_crash_child() {
    if std::env::var_os(PREDRAIN_CHILD_ENV).is_none() {
        return;
    }
    let root = PathBuf::from(std::env::var_os(CRASH_PATH_ENV).expect("crash database path"));
    let point = std::env::var(CRASH_POINT_ENV).expect("crash point");
    let mut db = Database::open_with_config(&root, config()).unwrap();
    // The parent's schema checkpoint left no debt. The fill stays below the
    // trigger, so the first checkpoint this child can publish is the drain a
    // district commit requests before it applies.
    let mut lines = fill_order_lines(&mut db);
    let filled = row_byte_ratio(&db);
    assert!((0.6..0.7).contains(&filled), "{filled}");
    assert_eq!(debt(&db).relational_live.row_recovery_delta_entries, 0);
    std::fs::write(acknowledged_path(&root), lines.to_string()).unwrap();
    let mut busy_retries = 0;
    for _ in 0..5 {
        // A bounded-wait refusal applies nothing and leaves the requested drain
        // running; retry it so host load cannot replace the crash point below.
        commit_with_busy_retries(&mut db, lines..lines + DISTRICT_LINES, &mut busy_retries)
            .unwrap();
        lines += DISTRICT_LINES;
        std::fs::write(acknowledged_path(&root), lines.to_string()).unwrap();
    }
    panic!("crash failpoint {point} was not reached by a pre-commit drain");
}

#[test]
fn crash_during_a_pre_commit_drain_recovers_every_acknowledged_commit() {
    for point in [
        "during_checkpoint_publication",
        "after_manifest_publication",
    ] {
        let fixture = Fixture::new();
        {
            let mut db = Database::open_with_config(&fixture.0, config()).unwrap();
            create_order_line(&mut db);
        }
        let status = std::process::Command::new(std::env::current_exe().unwrap())
            .arg("--exact")
            .arg(
                "api::automatic_checkpoint::tests::relational_live_overlay::large_commit::interrupted::pre_drain_crash_child",
            )
            .arg("--nocapture")
            .env(PREDRAIN_CHILD_ENV, "1")
            .env(CRASH_PATH_ENV, &fixture.0)
            .env(CRASH_POINT_ENV, point)
            .status()
            .unwrap();
        assert_eq!(status.code(), Some(86), "child did not stop at {point}");
        let acknowledged: i64 = std::fs::read_to_string(acknowledged_path(&fixture.0))
            .unwrap()
            .parse()
            .unwrap();
        let _ = std::fs::remove_file(acknowledged_path(&fixture.0));
        // The district waiting for the drain never reached the WAL, so the
        // recovered table holds exactly the acknowledged commits.
        assert_eq!(
            acknowledged,
            FILL_COMMITS * ORDER_LINES_PER_COMMIT,
            "{point}"
        );
        let mut reopened = Database::open_with_config(&fixture.0, config()).unwrap();
        assert_order_lines(&mut reopened, acknowledged);
        // The recovered handle admits the district, draining first when
        // recovery replayed the fill into the live overlay.
        let mut busy_retries = 0;
        commit_with_busy_retries(
            &mut reopened,
            acknowledged..acknowledged + DISTRICT_LINES,
            &mut busy_retries,
        )
        .unwrap_or_else(|error| panic!("district after {point} recovery: {error}"));
        let lines = acknowledged + DISTRICT_LINES;
        assert_order_lines(&mut reopened, lines);
        reopened.checkpoint().unwrap();
        assert_order_line_totals(&mut reopened, lines);
    }
}
