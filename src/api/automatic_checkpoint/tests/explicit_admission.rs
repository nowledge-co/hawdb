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

//! Explicit checkpoint, backup and compaction take the governor's memory
//! admission as Foreground maintenance with a memory controller (#2070).

use super::*;
use crate::RuntimeCapability;
use hawdb_core::{RuntimeAdmissionWait, RuntimeTaskContext};
use hawdb_qos::{
    IoConcurrencyBudget, RuntimeGovernorConfig, RuntimeMemorySnapshot, RuntimeResourceBudget,
    RuntimeResourceSnapshot, RuntimeWorkRequest,
};
use std::num::NonZeroUsize;

const KIB: u64 = 1024;
const MIB: u64 = 1024 * KIB;
const GIB: u64 = 1024 * MIB;
/// Generous bound for anything that should happen promptly.
const PROMPT: Duration = Duration::from_secs(20);

/// No automatic owner: governor counters belong to the explicit call alone.
fn config() -> DatabaseConfig {
    let config = DatabaseConfig::default();
    DatabaseConfig {
        runtime_capabilities: config
            .runtime_capabilities
            .with(RuntimeCapability::BackgroundMaintenance, false),
        ..config
    }
}

/// A durable database with `rows` uncheckpointed nodes.
fn seeded(fixture: &Fixture, rows: usize) -> Database {
    let mut db = Database::open_with_config(&fixture.0, config()).unwrap();
    for id in 0..rows {
        db.query(&format!(
            "CREATE (:Memory {{id: {id}, body: '{}'}})",
            "b".repeat(256)
        ))
        .unwrap();
    }
    db
}

/// A pinned 8 GiB host with `available` free and `cpus` CPU slots: capacity
/// is 2 GiB and the dynamic budget a quarter of `available`.
fn pinned_governor(cpus: usize, available: u64) -> RuntimeGovernor {
    let governor = RuntimeGovernor::new(
        RuntimeGovernorConfig::shared_host(),
        RuntimeResourceSnapshot::from_parts(
            RuntimeResourceBudget::from_limits(NonZeroUsize::new(cpus).unwrap(), None, None),
            RuntimeMemorySnapshot::from_limits(Some(8 * GIB), Some(available), None, None, None),
        ),
        IoConcurrencyBudget::new(4, 1),
    );
    governor.pin_resources();
    governor
}

fn refuse() -> RuntimeTaskContext {
    RuntimeTaskContext::default().with_admission_wait_policy(RuntimeAdmissionWait::Refuse)
}

fn hold_cpu(governor: &RuntimeGovernor) -> hawdb_qos::RuntimePermit {
    governor
        .try_admit(RuntimeWorkRequest::foreground_query(0, 0).with_blocking(false))
        .unwrap()
}

fn refusal(error: HawDBError) -> hawdb_core::RuntimeAdmissionRefusal {
    match error {
        HawDBError::RuntimeAdmissionRefused(refusal) => refusal,
        other => panic!("expected a typed admission refusal, got {other:?}"),
    }
}

fn assert_idle(governor: &RuntimeGovernor) {
    let snapshot = governor.snapshot();
    assert_eq!(snapshot.queued_admission_waiters, 0);
    assert_eq!(snapshot.active_foreground_tasks, 0);
    assert_eq!(snapshot.active_background_tasks, 0);
    assert_eq!(snapshot.active_cpu_slots, 0);
    assert_eq!(snapshot.admitted_memory_bytes, 0);
    assert_eq!(snapshot.admissions, snapshot.completions);
}

fn checkpointed(db: &Database) -> Option<u64> {
    db.storage_reclamation_watermark().unwrap().checkpoint_epoch
}

/// Peak working memory an exempt (measured, never refused) checkpoint of
/// this store charges.
fn measured_peak(fixture: &Fixture, rows: usize) -> u64 {
    let mut db = seeded(fixture, rows);
    db.checkpoint_internal(None, crate::api::CheckpointAdmission::Exempt)
        .unwrap();
    let report = db.synchronous_schema_checkpoint_memory_report();
    assert_eq!(report.runs, 1);
    assert_eq!(report.last_peak_bytes, report.max_peak_bytes);
    report.last_peak_bytes
}

#[test]
fn checkpoint_below_budget_with_another_permit_is_refused_by_admission() {
    let fixture = Fixture::new();
    let mut db = seeded(&fixture, 64);
    // 4 MiB free: a 1 MiB dynamic budget, nearly all held by another permit.
    let governor = pinned_governor(4, 4 * MIB);
    assert_eq!(governor.snapshot().limits.memory_budget_bytes, MIB);
    db.set_runtime_governor(governor.clone());
    let held = governor
        .try_admit(RuntimeWorkRequest::foreground_query(MIB - 16 * KIB, 0).with_blocking(false))
        .unwrap();
    let before = checkpointed(&db);

    let refused = refusal(db.checkpoint_context(&refuse()).unwrap_err());
    assert_eq!(refused.code, "memory_saturated");
    assert!(refused.retryable);
    assert_eq!(refused.waited, None);
    assert!(!db.storage_handle_poisoned().unwrap());
    assert_eq!(checkpointed(&db), before);
    assert_eq!(governor.snapshot().admitted_memory_bytes, MIB - 16 * KIB);
    // Settle and backup refuse the same way (no schema checkpoint pending:
    // settle returns before admission).
    assert!(!db
        .settle_pending_schema_checkpoints_context(&refuse())
        .unwrap());
    let backup = fixture.0.with_extension("backup-refused");
    refusal(db.backup_to_context(&backup, &refuse()).unwrap_err());
    assert!(!db.storage_handle_poisoned().unwrap());

    drop(held);
    assert_idle(&governor);
    db.checkpoint_context(&refuse()).unwrap();
    assert!(checkpointed(&db) > before);
    assert_idle(&governor);
}

#[test]
fn idle_governor_admits_a_checkpoint_above_its_dynamic_budget() {
    let fixture = Fixture::new();
    let rows = 512;
    let peak = measured_peak(&Fixture::new(), rows);
    // The dynamic budget (a quarter of availability) is below the
    // checkpoint's peak working memory; capacity and availability are not.
    let available = peak * 3;
    let governor = pinned_governor(4, available);
    let budget = governor.snapshot().limits.memory_budget_bytes;
    assert!(budget < peak, "budget {budget} must be below peak {peak}");
    let mut db = seeded(&fixture, rows);
    db.set_runtime_governor(governor.clone());
    let before = checkpointed(&db);
    db.checkpoint_context(&refuse()).unwrap();
    assert!(checkpointed(&db) > before);
    assert!(!db.storage_handle_poisoned().unwrap());
    assert_idle(&governor);
}

#[test]
fn mid_checkpoint_charge_refusal_is_a_typed_budget_refusal() {
    let fixture = Fixture::new();
    let rows = 512;
    let peak = measured_peak(&Fixture::new(), rows);
    let available = peak * 3;
    let governor = pinned_governor(4, available);
    let budget = governor.snapshot().limits.memory_budget_bytes;
    assert!(budget < peak, "budget {budget} must be below peak {peak}");
    let mut db = seeded(&fixture, rows);
    db.set_runtime_governor(governor.clone());
    // Another active task: the up-front owner fits the budget, but the
    // floor no longer lets the checkpoint's own charges exceed it.
    let other = hold_cpu(&governor);
    let before = checkpointed(&db);
    let error = db.checkpoint_context(&refuse()).unwrap_err();
    let HawDBError::ResourceBudgetExceeded(budget_error) = &error else {
        panic!("expected a typed budget refusal, got {error:?}");
    };
    assert_eq!(budget_error.memory_class, Some("checkpoint_working_memory"));
    assert_eq!(error.code(), "resource_budget_exceeded");
    assert!(
        !error.is_retryable(),
        "retrying a budget refusal is host policy"
    );
    assert!(!db.storage_handle_poisoned().unwrap());
    assert_eq!(checkpointed(&db), before);
    assert_eq!(governor.snapshot().admitted_memory_bytes, 0);
    drop(other);
    db.checkpoint_context(&refuse()).unwrap();
    assert!(checkpointed(&db) > before);
    assert_idle(&governor);
}

#[test]
fn checkpoint_honours_the_caller_admission_wait() {
    let fixture = Fixture::new();
    let mut db = seeded(&fixture, 8);
    let governor = pinned_governor(1, 8 * GIB);
    db.set_runtime_governor(governor.clone());
    let held = hold_cpu(&governor);

    // An explicit Refuse returns at once, without queueing.
    let started = Instant::now();
    let refused = refusal(db.checkpoint_context(&refuse()).unwrap_err());
    assert!(refused.retryable);
    assert_eq!(refused.waited, None);
    assert!(started.elapsed() < PROMPT);

    // A deadline waits for it, then refuses with the time queued.
    let started = Instant::now();
    let wait = Duration::from_millis(50);
    let refused = refusal(
        db.checkpoint_context(&RuntimeTaskContext::default().with_admission_wait(wait))
            .unwrap_err(),
    );
    let elapsed = started.elapsed();
    assert!(refused.retryable);
    assert!(refused.waited.is_some_and(|waited| waited >= wait / 2));
    assert!(elapsed >= wait && elapsed < PROMPT, "{elapsed:?}");
    assert!(!db.storage_handle_poisoned().unwrap());
    assert_eq!(governor.snapshot().queued_admission_waiters, 0);

    // An unset policy waits (up to the 5 s default) for the slot to free.
    let before = checkpointed(&db);
    let started = Instant::now();
    std::thread::scope(|scope| {
        scope.spawn(move || {
            std::thread::sleep(Duration::from_millis(200));
            drop(held);
        });
        db.checkpoint_context(&RuntimeTaskContext::default())
            .unwrap();
    });
    assert!(started.elapsed() >= Duration::from_millis(150));
    assert!(checkpointed(&db) > before);
    assert_idle(&governor);
}

#[test]
fn backup_and_compaction_refusals_are_typed() {
    let fixture = Fixture::new();
    let mut db = seeded(&fixture, 8);
    db.query_sql("CREATE TABLE t (id BIGINT PRIMARY KEY, body TEXT)")
        .unwrap();
    db.query_sql("INSERT INTO t VALUES (1, 'one')").unwrap();
    db.checkpoint().unwrap();
    let governor = pinned_governor(1, 8 * GIB);
    db.set_runtime_governor(governor.clone());
    let held = hold_cpu(&governor);
    let before = checkpointed(&db);
    let backup = fixture.0.with_extension("backup");

    refusal(db.backup_to_context(&backup, &refuse()).unwrap_err());
    refusal(
        db.compact_relational_row_pages_context(Default::default(), &refuse())
            .unwrap_err(),
    );
    refusal(
        db.compact_relational_overflow_context(Default::default(), &refuse())
            .unwrap_err(),
    );
    let started = Instant::now();
    let waited = refusal(
        db.backup_to_context(
            &backup,
            &RuntimeTaskContext::default().with_admission_wait(Duration::from_millis(50)),
        )
        .unwrap_err(),
    );
    assert!(waited.waited.is_some());
    assert!(started.elapsed() >= Duration::from_millis(50));
    assert!(!db.storage_handle_poisoned().unwrap());
    assert_eq!(checkpointed(&db), before);

    drop(held);
    assert_idle(&governor);
    db.query_sql("INSERT INTO t VALUES (2, 'two')").unwrap();
    db.backup_to_context(&backup, &refuse()).unwrap();
    db.compact_relational_row_pages_context(Default::default(), &refuse())
        .unwrap();
    // Exact overflow compaction needs out-of-core rows; past admission it
    // fails on that precondition, not on admission.
    assert!(matches!(
        db.compact_relational_overflow_context(Default::default(), &refuse()),
        Err(HawDBError::Storage(_))
    ));
    assert_idle(&governor);
    drop(db);
    let _ = std::fs::remove_dir_all(&backup);
}

#[test]
fn concurrent_checkpoint_admits_after_releasing_the_writer() {
    let fixture = Fixture::new();
    let mut db = seeded(&fixture, 8);
    let governor = pinned_governor(1, 8 * GIB);
    db.set_runtime_governor(governor.clone());
    let db = db.into_concurrent();
    let held = hold_cpu(&governor);
    refusal(db.checkpoint_context(&refuse()).unwrap_err());
    std::thread::scope(|scope| {
        let waiter = scope.spawn(|| {
            db.checkpoint_context(&RuntimeTaskContext::default().with_admission_wait(PROMPT))
        });
        let started = Instant::now();
        while governor.snapshot().queued_admission_waiters == 0 {
            assert!(started.elapsed() < PROMPT, "checkpoint never queued");
            std::thread::yield_now();
        }
        // The queued checkpoint holds no writer coordinator.
        db.query("CREATE (:Memory {id: 1000})").unwrap();
        drop(held);
        waiter.join().unwrap().unwrap();
    });
    assert_idle(&governor);
}

#[test]
fn synchronous_schema_checkpoints_stay_exempt_and_record_their_peak() {
    let fixture = Fixture::new();
    let mut db = seeded(&fixture, 64);
    assert_eq!(
        db.synchronous_schema_checkpoint_memory_report(),
        crate::SynchronousSchemaCheckpointMemoryReport::default()
    );
    let governor = pinned_governor(1, 8 * GIB);
    db.set_runtime_governor(governor.clone());
    // Even with the only CPU slot held, an exempt checkpoint is never
    // admitted or refused; it records what it charged.
    let held = hold_cpu(&governor);
    db.checkpoint_internal(None, crate::api::CheckpointAdmission::Exempt)
        .unwrap();
    let report = db.synchronous_schema_checkpoint_memory_report();
    assert_eq!(report.runs, 1);
    assert!(report.last_peak_bytes > 0, "{report:?}");
    assert_eq!(report.max_peak_bytes, report.last_peak_bytes);
    drop(held);
    assert_idle(&governor);
}

#[test]
fn concurrent_checkpoint_raises_its_ceiling_for_a_source_that_grew_while_queued() {
    let fixture = Fixture::new();
    let mut db = seeded(&fixture, 8);
    let governor = pinned_governor(1, 8 * GIB);
    db.set_runtime_governor(governor.clone());
    let db = db.into_concurrent();
    let held = hold_cpu(&governor);
    std::thread::scope(|scope| {
        let waiter = scope.spawn(|| {
            db.checkpoint_context(&RuntimeTaskContext::default().with_admission_wait(PROMPT))
        });
        let started = Instant::now();
        // Planning admits first; wait for the owner admission to queue.
        while governor.snapshot().queued_admission_waiters == 0 {
            assert!(started.elapsed() < PROMPT, "checkpoint never queued");
            std::thread::yield_now();
        }
        // Writes while it waits grow the source it planned on.
        for id in 0..256 {
            db.query(&format!(
                "CREATE (:Memory {{id: {}, body: '{}'}})",
                10_000 + id,
                "g".repeat(1024)
            ))
            .unwrap();
        }
        drop(held);
        waiter.join().unwrap().unwrap();
    });
    let report = db.synchronous_schema_checkpoint_memory_report().unwrap();
    assert_eq!(report.explicit_runs, 1);
    assert_eq!(report.explicit_ceiling_raises, 1, "{report:?}");
    assert!(
        report.explicit_last_working_ceiling_bytes > report.explicit_last_planned_ceiling_bytes,
        "{report:?}"
    );
    // Raising the self-cap made no second admission: planning and owner only.
    let snapshot = governor.snapshot();
    assert_eq!(snapshot.admissions, 2 + 1);
    assert_idle(&governor);
}

#[test]
fn a_queued_explicit_checkpoint_does_not_suspend_the_automatic_owner() {
    let fixture = Fixture::new();
    // The automatic owner runs here; neither its age nor pressure trigger
    // fires during the test.
    let mut db = Database::open_with_config(
        &fixture.0,
        DatabaseConfig {
            automatic_checkpoint_max_age: Duration::from_secs(3600),
            ..DatabaseConfig::default()
        },
    )
    .unwrap();
    db.query("CREATE (:Memory {id: 1})").unwrap();
    let governor = pinned_governor(1, 8 * GIB);
    db.set_runtime_governor(governor.clone());
    let control = db.runtime.checkpoint_control_for_test();
    let held = hold_cpu(&governor);
    let unbounded =
        RuntimeTaskContext::default().with_admission_wait_policy(RuntimeAdmissionWait::Unbounded);
    std::thread::scope(|scope| {
        let waiter = scope.spawn(move || {
            let result = db.checkpoint_context(&unbounded);
            (db, result)
        });
        let started = Instant::now();
        while governor.snapshot().queued_admission_waiters == 0 {
            assert!(started.elapsed() < PROMPT, "checkpoint never queued");
            std::thread::yield_now();
        }
        // Queued with an unbounded wait, the caller holds no suspension.
        assert_eq!(control.lock().unwrap().suspensions, 0);
        drop(held);
        let (db, result) = waiter.join().unwrap();
        result.unwrap();
        assert!(checkpointed(&db).is_some());
        // Suspended only for the admitted checkpoint itself.
        assert_eq!(control.lock().unwrap().suspensions, 0);
    });
}

#[test]
fn the_post_publication_adopt_step_is_metered() {
    use hawdb_storage::append_table::{AppendTableSchema, AppendTransaction, AppendWrite};
    use hawdb_storage::relational::{RelationalColumnSchema, RelationalScalarType};

    let fixture = Fixture::new();
    let mut db = seeded(&fixture, 8);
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
    let governor = pinned_governor(4, 8 * GIB);
    db.set_runtime_governor(governor.clone());
    db.checkpoint_context(&refuse()).unwrap();
    let report = db.synchronous_schema_checkpoint_memory_report();
    assert_eq!(report.adopt_runs, 1, "{report:?}");
    assert!(report.adopt_last_peak_bytes > 0, "{report:?}");
    assert_eq!(report.adopt_max_peak_bytes, report.adopt_last_peak_bytes);
    assert_eq!(report.explicit_runs, 1);
    assert_eq!(report.explicit_ceiling_raises, 0);
    // Execution is released. The published append state keeps the memory
    // charged while it built (retained leases, as for an adopted automatic
    // candidate) until a later checkpoint replaces it, and dropping the
    // handle refunds it.
    let snapshot = governor.snapshot();
    assert_eq!(snapshot.queued_admission_waiters, 0);
    assert_eq!(snapshot.active_foreground_tasks, 0);
    assert_eq!(snapshot.active_cpu_slots, 0);
    assert_eq!(snapshot.admissions, snapshot.completions);
    drop(db);
    assert_eq!(governor.snapshot().admitted_memory_bytes, 0);
}

/// A pinned host whose capacity and dynamic budget are both `bytes`.
fn tight_resources(bytes: u64) -> RuntimeResourceSnapshot {
    // Capacity and budget are a quarter of the limit and of availability.
    RuntimeResourceSnapshot::from_parts(
        RuntimeResourceBudget::from_limits(NonZeroUsize::new(4).unwrap(), None, None),
        RuntimeMemorySnapshot::from_limits(Some(4 * bytes), Some(4 * bytes), None, None, None),
    )
}

// Times out (20 s) if the queued frontend holds its runtime guard, which blocks the owner's unattended handoff adoption (#2070).
#[test]
fn unbounded_checkpoint_queued_behind_handoff_memory_completes() {
    let fixture = Fixture::new();
    let mut db = Database::open_with_config(
        &fixture.0,
        DatabaseConfig {
            automatic_checkpoint_max_age: Duration::from_millis(20),
            ..DatabaseConfig::default()
        },
    )
    .unwrap();
    let governor = pinned_governor(4, 8 * GIB);
    db.set_runtime_governor(governor.clone());
    let control = db.runtime.checkpoint_control_for_test();
    let suspension = db.runtime.suspend_automatic_checkpoint().unwrap();
    for id in 0..64 {
        db.query(&format!(
            "CREATE (:Memory {{id: {id}, body: '{}'}})",
            "b".repeat(256)
        ))
        .unwrap();
    }
    // Pause the owner at publication, holding its execution and owner charge.
    let (paused, observed) = std::sync::mpsc::channel();
    let (resume, continuation) = std::sync::mpsc::channel();
    control.lock().unwrap().publication_probe = Some(Arc::new(OwnerPauseProbe {
        paused,
        resume: Mutex::new(continuation),
    }));
    drop(suspension);
    observed.recv_timeout(PROMPT).unwrap();
    let owner_charge = governor.snapshot().admitted_memory_bytes;
    assert!(owner_charge > 0);
    // Tight memory: the owner charge retained through Handoff leaves no room
    // for the 64 KiB explicit planning admission, even under the progress
    // floor, until the handoff is adopted and the owner retires.
    let capacity = owner_charge + 32 * KIB;
    assert!(governor.update_resources(tight_resources(capacity)));
    assert_eq!(governor.snapshot().limits.memory_capacity_bytes, capacity);
    let rejections = governor.snapshot().retryable_admission_rejections;

    let (done, finished) = std::sync::mpsc::channel();
    let frontend = std::thread::spawn(move || {
        let unbounded = RuntimeTaskContext::default()
            .with_admission_wait_policy(RuntimeAdmissionWait::Unbounded);
        let result = db.checkpoint_context(&unbounded);
        done.send(result).unwrap();
        db
    });
    let started = Instant::now();
    while governor.snapshot().queued_admission_waiters == 0
        || governor.snapshot().retryable_admission_rejections == rejections
    {
        assert!(
            started.elapsed() < PROMPT,
            "explicit checkpoint never queued"
        );
        std::thread::yield_now();
    }
    // Queued behind the owner's memory, holding no suspension.
    assert_eq!(control.lock().unwrap().suspensions, 0);
    resume.send(()).unwrap();
    // The waiting frontend holds no runtime guard, so the handoff is adopted
    // and the owner retires, refunding the memory the waiter queued behind.
    finished
        .recv_timeout(PROMPT)
        .expect("an unbounded explicit checkpoint must not hang behind handoff memory")
        .unwrap();
    let db = frontend.join().unwrap();
    let report = db.automatic_checkpoint_report().unwrap().unwrap();
    assert!(report.completed_checkpoints >= 1, "{report:?}");
    assert!(!report.waiting_for_handoff, "{report:?}");
    assert!(!db.storage_handle_poisoned().unwrap());
    assert_eq!(governor.snapshot().queued_admission_waiters, 0);
}

// Times out (writer starves, 20 s) if `checkpoint_serialized` holds the commits lock while queued (#2070).
#[test]
fn queued_concurrent_checkpoint_lets_writers_commit() {
    let fixture = Fixture::new();
    let mut db = seeded(&fixture, 8);
    let governor = pinned_governor(1, 8 * GIB);
    db.set_runtime_governor(governor.clone());
    let db = Arc::new(db.into_concurrent());
    let held = hold_cpu(&governor);
    let (checkpointed_tx, checkpointed_rx) = std::sync::mpsc::channel();
    let checkpoint = {
        let db = Arc::clone(&db);
        std::thread::spawn(move || {
            let unbounded = RuntimeTaskContext::default()
                .with_admission_wait_policy(RuntimeAdmissionWait::Unbounded);
            checkpointed_tx
                .send(db.checkpoint_context(&unbounded))
                .unwrap();
        })
    };
    let started = Instant::now();
    while governor.snapshot().queued_admission_waiters == 0 {
        assert!(started.elapsed() < PROMPT, "checkpoint never queued");
        std::thread::yield_now();
    }
    // A writer commits through the same handle while the checkpoint waits.
    const COMMITS: usize = 32;
    let (committed_tx, committed_rx) = std::sync::mpsc::channel();
    let writer = {
        let db = Arc::clone(&db);
        std::thread::spawn(move || {
            for id in 0..COMMITS {
                db.query(&format!("CREATE (:Memory {{id: {}}})", 20_000 + id))
                    .unwrap();
                committed_tx.send(id).unwrap();
            }
        })
    };
    for _ in 0..COMMITS {
        committed_rx
            .recv_timeout(PROMPT)
            .expect("a writer must commit while an explicit checkpoint is queued");
    }
    writer.join().unwrap();
    // The checkpoint was still queued for the whole run of commits.
    assert_eq!(governor.snapshot().queued_admission_waiters, 1);
    assert!(checkpointed_rx.try_recv().is_err());
    drop(held);
    checkpointed_rx
        .recv_timeout(PROMPT)
        .expect("the queued checkpoint completes once capacity frees")
        .unwrap();
    checkpoint.join().unwrap();
    assert_idle(&governor);
    let rows = db
        .query("MATCH (n:Memory) WHERE n.id >= 20000 RETURN count(n) AS c")
        .unwrap()
        .rows;
    assert_eq!(rows[0]["c"], crate::Value::Int(COMMITS as i64));
}

#[test]
fn concurrent_mid_checkpoint_charge_refusal_stays_typed() {
    let fixture = Fixture::new();
    let rows = 512;
    let peak = measured_peak(&Fixture::new(), rows);
    let governor = pinned_governor(4, peak * 3);
    let mut db = seeded(&fixture, rows);
    db.set_runtime_governor(governor.clone());
    let db = db.into_concurrent();
    let other = hold_cpu(&governor);
    let error = db.checkpoint_context(&refuse()).unwrap_err();
    let HawDBError::ResourceBudgetExceeded(budget_error) = &error else {
        panic!("expected a typed budget refusal, got {error:?}");
    };
    assert_eq!(budget_error.memory_class, Some("checkpoint_working_memory"));
    assert_eq!(error.code(), "resource_budget_exceeded");
    assert!(!error.is_retryable());
    // An up-front refusal is the retryable typed admission refusal.
    let hog = governor
        .try_admit(RuntimeWorkRequest::foreground_query(peak * 3 / 4, 0).with_blocking(false))
        .unwrap();
    let error = db.checkpoint_context(&refuse()).unwrap_err();
    assert_eq!(error.code(), "runtime_admission_refused");
    assert!(error.is_retryable());
    drop(hog);
    drop(other);
    db.checkpoint_context(&refuse()).unwrap();
    assert_idle(&governor);
}
