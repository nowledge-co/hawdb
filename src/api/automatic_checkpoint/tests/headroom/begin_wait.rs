// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

//! The caller's task bounds the wait at the publication barrier of a begin
//! and an autocommit write exactly like a commit's (#2177): with the
//! automatic checkpoint's capacity fence held while its drain makes
//! progress, a task with an admission wait gets the retryable capacity busy
//! result at its wait deadline, not at `CAPACITY_WAIT_TOTAL_LIMIT` (30 s).
//! Without a task only that total bound applies. The policy clock is frozen,
//! so no engine limit expires by itself; only the caller's real-time
//! deadline can end a waiting test caller.

use super::capacity_wait::capacity_boundary;
use super::*;
use crate::DatabaseTransaction;
use std::collections::BTreeMap;

const ADMISSION_WAIT: Duration = Duration::from_secs(3);
/// Generous scheduling slack past the caller's deadline on a loaded host;
/// still far below the 30 s total bound a broken path would wait for.
const SLACK: Duration = Duration::from_secs(5);
/// How long a test waits for a caller before failing it as stuck.
const STUCK: Duration = Duration::from_secs(20);

/// The automatic owner's capacity fence held on `db`'s control under a
/// frozen policy clock. With `progress`, a thread reports drain progress
/// every 50 ms (each renews the capacity wait). Dropping it restores the
/// owner's idle state and wakes every waiter, so a failing test never
/// leaves a caller parked.
struct HeldFence {
    control: Arc<Control>,
    debt: Option<CheckpointDebtSnapshot>,
    stop: Arc<AtomicBool>,
    progress: Option<JoinHandle<()>>,
    frozen_at: Instant,
}

impl HeldFence {
    fn hold(db: &Database, progress: bool) -> Self {
        Self::hold_on(
            db.runtime.checkpoint_control_for_test(),
            live_debt(db),
            progress,
        )
    }

    /// Holds the fence on `control`, whose store's debt is `debt`.
    fn hold_on(control: Arc<Control>, mut debt: CheckpointDebtSnapshot, progress: bool) -> Self {
        let frozen_at = Instant::now();
        control.set_frontend_time(frozen_at);
        let debt = {
            let mut state = control.lock().unwrap();
            let restore = state.debt;
            debt.delta_bytes = capacity_boundary(debt.max_delta_bytes.unwrap());
            state.debt = Some(debt);
            state.phase = Phase::Preparing;
            assert!(preparation_needs_capacity(&state));
            restore
        };
        let stop = Arc::new(AtomicBool::new(false));
        let progress = progress.then(|| {
            let control = control.clone();
            let stop = stop.clone();
            std::thread::spawn(move || {
                while !stop.load(Ordering::Acquire) {
                    control.work_progress.fetch_add(1, Ordering::Relaxed);
                    // Wakes the waiter; the policy clock stays frozen.
                    control.set_frontend_time(frozen_at);
                    std::thread::sleep(Duration::from_millis(50));
                }
            })
        });
        Self {
            control,
            debt,
            stop,
            progress,
            frozen_at,
        }
    }

    fn report(&self) -> AutomaticCheckpointReport {
        self.control.lock().unwrap().report.clone()
    }
}

fn live_debt(db: &Database) -> CheckpointDebtSnapshot {
    db.runtime
        .peek()
        .unwrap()
        .store
        .checkpoint_debt_snapshot()
        .unwrap()
}

impl Drop for HeldFence {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::Release);
        if let Some(progress) = self.progress.take() {
            let _ = progress.join();
        }
        let mut state = self
            .control
            .state
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        state.phase = Phase::Idle;
        state.debt = self.debt;
        self.control.changed.notify_all();
    }
}

/// Runs `operation` on `db` in another thread, so that a caller that waits
/// past [`STUCK`] fails the test instead of hanging it. Returns the handle,
/// the result and how long `operation` took.
fn timed<T: Send + 'static>(
    db: Database,
    operation: impl FnOnce(&mut Database) -> T + Send + 'static,
) -> std::sync::mpsc::Receiver<(Database, T, Duration)> {
    let (finished, completion) = mpsc::channel();
    std::thread::spawn(move || {
        let mut db = db;
        let started = Instant::now();
        let result = operation(&mut db);
        let elapsed = started.elapsed();
        let _ = finished.send((db, result, elapsed));
    });
    completion
}

fn assert_capacity_busy<T: std::fmt::Debug>(result: &Result<T>) {
    assert!(
        matches!(
            result,
            Err(HawDBError::BranchBusy {
                resource: "automatic checkpoint capacity",
                waited: Some(_),
                ..
            })
        ),
        "{result:?}"
    );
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

fn create_params(id: i64) -> BTreeMap<String, crate::Value> {
    BTreeMap::from([
        ("id".into(), crate::Value::Int(id)),
        ("body".into(), crate::Value::String("b".into())),
    ])
}

/// One autocommit write of id `i64` under the task.
type AutocommitWrite = fn(&mut Database, &RuntimeTaskContext, i64) -> Result<()>;

#[derive(Clone, Copy, Debug)]
enum Begin {
    Context,
    IsolationAndContext,
}

impl Begin {
    fn run<'a>(
        self,
        db: &'a mut Database,
        task: &hawdb_core::RuntimeTaskContext,
    ) -> Result<DatabaseTransaction<'a>> {
        match self {
            Self::Context => db.begin_transaction_with_context(task),
            Self::IsolationAndContext => db.begin_transaction_with_isolation_and_context(
                crate::TransactionIsolation::default(),
                crate::TransactionReadDependencyLimits::default(),
                task,
            ),
        }
    }
}

/// (a) + (d): a begin under `with_admission_wait(3 s)` fenced at checkpoint
/// capacity, with the drain progressing, returns the retryable busy result
/// at its deadline. No transaction is open and nothing is held afterwards:
/// not the publication barrier or runtime, no reader pin, no demand on the
/// owner, and the governor permit bound to the task is the only charge,
/// returned in full once dropped. A begin after the drain succeeds.
#[test]
fn begin_fenced_at_checkpoint_capacity_returns_busy_at_the_admission_wait() {
    for begin in [Begin::Context, Begin::IsolationAndContext] {
        let fixture = Fixture::new();
        let (mut db, suspension, next) = seeded(&fixture);
        let governor = retirement_governor();
        db.set_runtime_governor(governor.clone());
        let before = count(&mut db);
        let fence = HeldFence::hold(&db, true);
        let fence_waits = fence.report().capacity_fence_waits;
        let request = RuntimeWorkRequest::mutation(
            hawdb_qos::RuntimeWorkPriority::Foreground,
            16 * 1024 * 1024,
        )
        .with_result_bytes(1024 * 1024);
        let permit = governor.try_admit(request).unwrap();
        let admitted = governor.snapshot();
        assert_eq!(admitted.active_foreground_tasks, 1);
        let task = permit
            .bind_task_context(RuntimeTaskContext::default().with_admission_wait(ADMISSION_WAIT));
        let deadline = task.wait_deadline().unwrap();
        let completion = timed(db, move |db| {
            let result = begin.run(db, &task).map(|_| ());
            (result, hawdb_core::time::Instant::now())
        });
        let (mut db, (result, returned_at), elapsed) = completion
            .recv_timeout(STUCK)
            .unwrap_or_else(|_| panic!("{begin:?} waited past its admission wait"));
        assert_capacity_busy(&result);
        // At the caller's deadline: the frozen policy clock expired nothing.
        assert!(returned_at >= deadline, "{begin:?} returned early");
        assert!(elapsed < ADMISSION_WAIT + SLACK, "{begin:?}: {elapsed:?}");
        let report = fence.report();
        assert_eq!(report.capacity_fence_waits, fence_waits + 1);
        assert!(report.capacity_fence_renewals > 0, "the drain progressed");
        {
            let state = fence.control.lock().unwrap();
            assert_eq!(state.phase, Phase::Preparing, "still fenced");
            assert_eq!(state.headroom_demand, None);
        }
        assert_eq!(fence.control.suspensions_for_test(), 1, "only the test's");
        // No transaction pins a snapshot, and the runtime is not held: a
        // read runs while the fence is still up.
        assert_eq!(
            db.runtime
                .get()
                .unwrap()
                .reader_pins
                .lock()
                .unwrap()
                .oldest_epoch(),
            None
        );
        assert_eq!(count(&mut db), before);
        // The begin charged nothing beyond the permit bound to its task,
        // and returns it in full once that permit is dropped.
        let snapshot = governor.snapshot();
        assert_eq!(
            snapshot.active_foreground_tasks,
            admitted.active_foreground_tasks
        );
        assert_eq!(snapshot.active_cpu_slots, admitted.active_cpu_slots);
        assert_eq!(
            snapshot.admitted_memory_bytes,
            admitted.admitted_memory_bytes
        );
        assert_eq!(snapshot.queued_admission_waiters, 0);
        drop(permit);
        let snapshot = governor.snapshot();
        assert_eq!(snapshot.active_foreground_tasks, 0);
        assert_eq!(snapshot.active_cpu_slots, 0);
        assert_eq!(snapshot.admitted_memory_bytes, 0);
        // The drain finishes: a new begin succeeds and commits.
        drop(fence);
        db.checkpoint().unwrap();
        let task = RuntimeTaskContext::default().with_admission_wait(ADMISSION_WAIT);
        let mut transaction = begin.run(&mut db, &task).unwrap();
        transaction
            .query_with_params(
                "CREATE (:Memory {id: $id, body: $body})",
                &create_params(next),
            )
            .unwrap();
        transaction.commit().unwrap();
        assert_eq!(count(&mut db), before + 1);
        drop(suspension);
    }
}

/// (b): a commit under `with_admission_wait(3 s)` fenced at checkpoint
/// capacity, with the drain progressing, returns the same busy result at its
/// deadline and applies nothing.
#[test]
fn commit_fenced_at_checkpoint_capacity_returns_busy_at_the_admission_wait() {
    let fixture = Fixture::new();
    let (mut db, suspension, next) = seeded(&fixture);
    let before = count(&mut db);
    let control = db.runtime.checkpoint_control_for_test();
    let debt = live_debt(&db);
    let (fenced, held) = mpsc::channel();
    // The transaction begins before the fence goes up; only its commit waits.
    let completion = timed(db, move |db| {
        let result = (|| {
            let mut transaction = db.begin_transaction()?;
            transaction.query_with_params(
                "CREATE (:Memory {id: $id, body: $body})",
                &create_params(next),
            )?;
            fenced
                .send(HeldFence::hold_on(control, debt, true))
                .unwrap();
            transaction.task_context =
                Some(RuntimeTaskContext::default().with_admission_wait(ADMISSION_WAIT));
            let deadline = transaction
                .task_context
                .as_ref()
                .and_then(RuntimeTaskContext::wait_deadline)
                .unwrap();
            let result = transaction.commit().map(|_| ());
            Ok::<_, HawDBError>((result, deadline))
        })();
        (result, hawdb_core::time::Instant::now())
    });
    let fence = held.recv_timeout(STUCK).expect("the transaction began");
    let (mut db, (result, returned_at), elapsed) = completion
        .recv_timeout(STUCK)
        .expect("the commit waited past its admission wait");
    let (result, deadline) = result.expect("the transaction began before the fence");
    assert_capacity_busy(&result);
    assert!(returned_at >= deadline);
    assert!(elapsed < ADMISSION_WAIT + SLACK, "{elapsed:?}");
    assert!(fence.report().capacity_fence_renewals > 0);
    assert_eq!(count(&mut db), before);
    drop(fence);
    db.checkpoint().unwrap();
    create(&mut db, next).unwrap();
    assert_eq!(count(&mut db), before + 1);
    drop(suspension);
}

/// (c): without a task, a begin fenced at checkpoint capacity is bounded only
/// by `CAPACITY_WAIT_TOTAL_LIMIT`: progress keeps renewing the 5 s limit, and
/// the busy result comes exactly at the 30 s total bound of policy time.
#[test]
fn begin_without_a_task_is_bounded_by_the_total_capacity_wait() {
    let fixture = Fixture::new();
    let (db, suspension, _) = seeded(&fixture);
    let fence = HeldFence::hold(&db, false);
    let control = fence.control.clone();
    let now = fence.frozen_at;
    let (waiting, entered) = mpsc::channel();
    control.lock().unwrap().frontend_wait_probe = Some(waiting);
    let completion = timed(db, |db| db.begin_transaction().map(|_| ()));
    assert_eq!(entered.recv_timeout(STUCK).unwrap(), Phase::Preparing);
    let step = PREPARATION_CAPACITY_WAIT_LIMIT - Duration::from_secs(1);
    let mut at = now;
    while at + step < now + CAPACITY_WAIT_TOTAL_LIMIT {
        at += step;
        control.work_progress.fetch_add(1, Ordering::Relaxed);
        control.set_frontend_time(at);
        assert_eq!(entered.recv_timeout(STUCK).unwrap(), Phase::Preparing);
        assert!(completion.try_recv().is_err(), "refused at {:?}", at - now);
    }
    control.work_progress.fetch_add(1, Ordering::Relaxed);
    control.set_frontend_time(now + CAPACITY_WAIT_TOTAL_LIMIT - Duration::from_nanos(1));
    assert_eq!(entered.recv_timeout(STUCK).unwrap(), Phase::Preparing);
    assert!(completion.try_recv().is_err());
    control.set_frontend_time(now + CAPACITY_WAIT_TOTAL_LIMIT);
    let (mut db, result, _) = completion.recv_timeout(STUCK).unwrap();
    assert_capacity_busy(&result);
    let report = fence.report();
    assert_eq!(report.capacity_fence_refusals, 1);
    assert!(report.capacity_fence_renewals >= 6, "{report:?}");
    control.lock().unwrap().frontend_wait_probe = None;
    drop(fence);
    db.checkpoint().unwrap();
    db.begin_transaction().unwrap();
    drop(suspension);
}

/// Autocommit writes under a task (a Cypher mutation, Cypher schema DDL, a
/// graph projection registration, SQL DML through its autocommit transaction, and SQL Strict Append DDL) are
/// bounded at the publication barrier by the
/// task's admission wait like a commit.
#[test]
fn autocommit_writes_fenced_at_checkpoint_capacity_return_busy_at_the_admission_wait() {
    use hawdb_storage::append_table::{AppendTableSchema, AppendTransaction, AppendWrite};
    use hawdb_storage::relational::{RelationalColumnSchema, RelationalScalarType};

    let fixture = Fixture::new();
    let (mut db, suspension, next) = seeded(&fixture);
    let column = |name: &str, scalar_type| RelationalColumnSchema {
        name: name.into(),
        scalar_type,
        nullable: false,
        default: None,
    };
    db.append_transaction(AppendTransaction {
        writes: vec![AppendWrite::CreateTable {
            schema: AppendTableSchema {
                name: "events".into(),
                columns: vec![
                    column("stream", RelationalScalarType::Text),
                    column("sequence", RelationalScalarType::BigInt),
                ],
                partition_key: vec!["stream".into()],
                order_key: vec!["sequence".into()],
                order_mode: Default::default(),
            },
        }],
    })
    .unwrap();
    let writes: [(&str, AutocommitWrite); 5] = [
        ("cypher mutation", |db, task, id| {
            let params = create_params(id);
            db.query_request(
                crate::QueryRequest::new("CREATE (:Memory {id: $id, body: $body})")
                    .with_params(&params)
                    .with_task_context(task),
            )
            .map(|_| ())
        }),
        ("cypher schema", |db, task, _| {
            db.query_request(
                crate::QueryRequest::new("CREATE INDEX ON :Memory(body)").with_task_context(task),
            )
            .map(|_| ())
        }),
        ("cypher projection", |db, task, _| {
            db.query_request(
                crate::QueryRequest::new("CALL project_graph('fenced', ['Memory'], [])")
                    .with_task_context(task),
            )
            .map(|_| ())
        }),
        ("sql dml", |db, task, _| {
            db.query_sql_request(
                crate::SqlQueryRequest::new(
                    "INSERT INTO events (stream, sequence) VALUES ('s', 1)",
                )
                .with_task_context(task),
            )
            .map(|_| ())
        }),
        ("sql strict append ddl", |db, task, _| {
            db.query_sql_request(
                crate::SqlQueryRequest::new(
                    "CREATE TABLE audit (stream TEXT NOT NULL, sequence BIGINT NOT NULL) \
                     WITH (storage_mode = 'strict_append', partition_key = 'stream', \
                     order_key = 'sequence')",
                )
                .with_task_context(task),
            )
            .map(|_| ())
        }),
    ];
    for (name, write) in writes {
        let fence = HeldFence::hold(&db, true);
        let completion = timed(db, move |db| {
            let task = RuntimeTaskContext::default().with_admission_wait(ADMISSION_WAIT);
            let deadline = task.wait_deadline().unwrap();
            let result = write(db, &task, next);
            (result, deadline, hawdb_core::time::Instant::now())
        });
        let (returned, (result, deadline, returned_at), elapsed) = completion
            .recv_timeout(STUCK)
            .unwrap_or_else(|_| panic!("{name} waited past its admission wait"));
        db = returned;
        assert_capacity_busy(&result);
        assert!(returned_at >= deadline, "{name} returned early");
        assert!(elapsed < ADMISSION_WAIT + SLACK, "{name}: {elapsed:?}");
        drop(fence);
    }
    drop(suspension);
}

/// Bun's db.querySQL goes through the concurrent embedded handle. A single
/// SELECT needs a snapshot, not capacity for a future mutation.
#[test]
fn first_embedded_sql_read_after_reopen_avoids_writer_capacity() {
    let fixture = Fixture::new();
    let sql = "SELECT seq FROM events ORDER BY seq DESC LIMIT 1";
    {
        let mut db = Database::open(&fixture.0).unwrap();
        db.query_sql("CREATE TABLE events (seq BIGINT PRIMARY KEY)")
            .unwrap();
        db.checkpoint().unwrap();
        db.query_sql("INSERT INTO events (seq) VALUES (1), (3), (2)")
            .unwrap();
    }

    let mut embedded = crate::HawDBEmbedded::open(&fixture.0).unwrap();
    let db = embedded.database_mut();
    let control = db.runtime.checkpoint_control_for_test();
    let suspension = db.runtime.suspend_automatic_checkpoint().unwrap().unwrap();
    let mut debt = live_debt(db);
    debt.max_delta_bytes = Some(16 * 1024);
    let fence = HeldFence::hold_on(control.clone(), debt, false);
    control.lock().unwrap().capacity_wait_total_for_test = Some(Duration::ZERO);
    let waits = fence.report().capacity_fence_waits;
    let engine = crate::HawDBConcurrentEmbedded::new(embedded);
    assert_eq!(fence.report().capacity_fence_waits, waits);
    let read = || {
        let result = engine
            .query_sql_request_admitted(crate::SqlQueryRequest::new(sql))
            .unwrap();
        assert_eq!(result.rows.len(), 1);
        assert_eq!(result.rows[0]["seq"], crate::Value::Int(3));
    };
    read();
    assert_eq!(fence.report().capacity_fence_waits, waits);
    assert_capacity_busy(&engine.with_embedded_mut(|db| db.begin_transaction()));
    assert_eq!(fence.report().capacity_fence_waits, waits + 1);
    read();
    assert_eq!(fence.report().capacity_fence_waits, waits + 1);
    control.lock().unwrap().capacity_wait_total_for_test = None;
    drop(fence);
    drop(suspension);
}
