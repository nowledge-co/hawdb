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

/// An 8 GiB host with `available` free and `cpus` CPU slots: capacity is
/// 2 GiB and the dynamic budget a quarter of `available`.
fn pinned_resources(cpus: usize, available: u64) -> RuntimeResourceSnapshot {
    RuntimeResourceSnapshot::from_parts(
        RuntimeResourceBudget::from_limits(NonZeroUsize::new(cpus).unwrap(), None, None),
        RuntimeMemorySnapshot::from_limits(Some(8 * GIB), Some(available), None, None, None),
    )
}

/// A governor pinned to [`pinned_resources`].
fn pinned_governor(cpus: usize, available: u64) -> RuntimeGovernor {
    let governor = RuntimeGovernor::new(
        RuntimeGovernorConfig::shared_host(),
        pinned_resources(cpus, available),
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

/// An oversized node exercises canonical writing before row-page planning.
/// Each value stays just below the spill threshold.
const OVERSIZED_PROPERTIES: usize = 200;
const OVERSIZED_VALUE_BYTES: usize = 60_000;

fn add_oversized_node(db: &mut Database) {
    let properties = (0..OVERSIZED_PROPERTIES)
        .map(|index| format!("p{index}: $value"))
        .collect::<Vec<_>>()
        .join(", ");
    db.query_with_params(
        &format!("CREATE (:Oversized {{{properties}}})"),
        &std::collections::BTreeMap::from([(
            "value".into(),
            crate::Value::String("o".repeat(OVERSIZED_VALUE_BYTES)),
        )]),
    )
    .unwrap();
}

/// Available memory whose dynamic budget is the checkpoint working-memory
/// floor plus `margin`: explicit work admits the floor up front (#2070).
fn floor_plus(margin: u64) -> u64 {
    4 * (CHECKPOINT_WORKING_MEMORY_FLOOR_BYTES + margin)
}

#[test]
fn checkpoint_below_budget_with_another_permit_is_refused_by_admission() {
    let fixture = Fixture::new();
    let mut db = seeded(&fixture, 64);
    // A dynamic budget of the floor plus 1 MiB (explicit work admits the
    // floor up front, #2070; this was 1 MiB before), nearly all held by
    // another permit.
    let governor = pinned_governor(4, floor_plus(MIB));
    let budget = CHECKPOINT_WORKING_MEMORY_FLOOR_BYTES + MIB;
    assert_eq!(governor.snapshot().limits.memory_budget_bytes, budget);
    db.set_runtime_governor(governor.clone());
    let held = governor
        .try_admit(RuntimeWorkRequest::foreground_query(budget - 16 * KIB, 0).with_blocking(false))
        .unwrap();
    let before = checkpointed(&db);

    let refused = refusal(db.checkpoint_context(&refuse()).unwrap_err());
    assert_eq!(refused.code, "memory_saturated");
    assert!(refused.retryable);
    assert_eq!(refused.waited, None);
    assert!(!db.storage_handle_poisoned().unwrap());
    assert_eq!(checkpointed(&db), before);
    assert_eq!(governor.snapshot().admitted_memory_bytes, budget - 16 * KIB);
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
    // Explicit work admits the working-memory floor up front (#2070), which
    // covers this checkpoint's peak. The dynamic budget (a quarter of
    // availability) is below that up-front admission; capacity and
    // availability are not. (Before the floor this compared the budget with
    // the peak alone, at an availability of three peaks.)
    assert!(peak <= CHECKPOINT_WORKING_MEMORY_FLOOR_BYTES, "{peak}");
    let available = CHECKPOINT_WORKING_MEMORY_FLOOR_BYTES * 3;
    let governor = pinned_governor(4, available);
    let budget = governor.snapshot().limits.memory_budget_bytes;
    assert!(
        budget < CHECKPOINT_WORKING_MEMORY_FLOOR_BYTES,
        "budget {budget} must be below the up-front floor"
    );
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
    let mut db = seeded(&fixture, 8);
    crate::test_checkpoint_fixture::add_checkpoint_key_delta(&mut db);
    add_oversized_node(&mut db);
    // The floor fits up front; captured and planned row keys require an
    // additional charge that competing work prevents from being admitted.
    let governor = pinned_governor(4, floor_plus(256 * KIB));
    db.set_runtime_governor(governor.clone());
    // Another active task keeps the progress floor off.
    let other = hold_cpu(&governor);
    let before = checkpointed(&db);
    let error = db.checkpoint_context(&refuse()).unwrap_err();
    let HawDBError::ResourceBudgetExceeded(budget_error) = &error else {
        panic!("expected a typed budget refusal, got {error:?}");
    };
    assert_eq!(
        budget_error.memory_class,
        Some(hawdb_core::MemoryClass::CheckpointWorkingMemory)
    );
    assert_eq!(error.code(), "resource_budget_exceeded");
    // The charge fits the governor's capacity; other work holds the memory,
    // so the governor's decision is retryable (#2091).
    assert!(budget_error.retryable, "{budget_error:?}");
    assert!(error.is_retryable());
    assert!(!db.storage_handle_poisoned().unwrap());
    assert_eq!(checkpointed(&db), before);
    assert_eq!(governor.snapshot().admitted_memory_bytes, 0);
    drop(other);
    // With the memory it needs, the same checkpoint completes.
    assert!(governor.update_resources(pinned_resources(4, floor_plus(64 * MIB))));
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
    let mut db = seeded(&fixture, 8);
    crate::test_checkpoint_fixture::add_checkpoint_key_delta(&mut db);
    add_oversized_node(&mut db);
    // As above, the row-key charges exceed the admitted floor.
    let governor = pinned_governor(4, floor_plus(256 * KIB));
    db.set_runtime_governor(governor.clone());
    let db = db.into_concurrent();
    let other = hold_cpu(&governor);
    let error = db.checkpoint_context(&refuse()).unwrap_err();
    let HawDBError::ResourceBudgetExceeded(budget_error) = &error else {
        panic!("expected a typed budget refusal, got {error:?}");
    };
    assert_eq!(
        budget_error.memory_class,
        Some(hawdb_core::MemoryClass::CheckpointWorkingMemory)
    );
    assert_eq!(error.code(), "resource_budget_exceeded");
    assert!(error.is_retryable(), "the governor's decision (#2091)");
    // An up-front refusal is the retryable typed admission refusal.
    let hog = governor
        .try_admit(RuntimeWorkRequest::foreground_query(8 * MIB, 0).with_blocking(false))
        .unwrap();
    let error = db.checkpoint_context(&refuse()).unwrap_err();
    assert_eq!(error.code(), "runtime_admission_refused");
    assert!(error.is_retryable());
    drop(hog);
    drop(other);
    assert!(governor.update_resources(pinned_resources(4, floor_plus(64 * MIB))));
    db.checkpoint_context(&refuse()).unwrap();
    assert_idle(&governor);
}

/// A pinned four-CPU host whose memory capacity and dynamic budget are both
/// `capacity`.
fn capacity_governor(capacity: u64) -> RuntimeGovernor {
    let governor = RuntimeGovernor::new(
        RuntimeGovernorConfig::shared_host(),
        tight_resources(capacity),
        IoConcurrencyBudget::new(4, 1),
    );
    governor.pin_resources();
    assert_eq!(governor.snapshot().limits.memory_capacity_bytes, capacity);
    assert_eq!(governor.snapshot().limits.memory_budget_bytes, capacity);
    governor
}

/// The immediate refusal of explicit work on a governor below the
/// checkpoint working-memory floor (#2070): typed, not retryable, never
/// queued.
fn assert_below_floor_refusal(error: HawDBError, capacity: u64) -> u64 {
    let refused = refusal(error);
    assert_eq!(refused.code, "memory_saturated");
    assert!(!refused.retryable, "{refused:?}");
    assert_eq!(refused.waited, None);
    assert_eq!(refused.available, capacity);
    assert!(
        refused.requested >= CHECKPOINT_WORKING_MEMORY_FLOOR_BYTES,
        "{refused:?}"
    );
    refused.requested
}

#[test]
fn explicit_work_below_the_floor_is_refused_at_once_not_retryable_holding_nothing() {
    let fixture = Fixture::new();
    let mut db = seeded(&fixture, 8);
    // Empty-table DDL leaves a schema checkpoint pending (no automatic
    // owner here), so settle reaches its admission.
    db.query_sql("CREATE TABLE t (id BIGINT PRIMARY KEY, body TEXT)")
        .unwrap();
    assert!(db.relational_row_schema_checkpoint_required().unwrap());
    let capacity = CHECKPOINT_WORKING_MEMORY_FLOOR_BYTES - MIB;
    let governor = capacity_governor(capacity);
    db.set_runtime_governor(governor.clone());
    let before = checkpointed(&db);
    let backup = fixture.0.with_extension("backup-below-floor");
    // Even the default (5 s) and unbounded waits are not used: the floor
    // can never fit, so every call returns at once.
    let started = Instant::now();
    let unbounded =
        RuntimeTaskContext::default().with_admission_wait_policy(RuntimeAdmissionWait::Unbounded);
    assert_eq!(
        assert_below_floor_refusal(db.checkpoint().unwrap_err(), capacity),
        CHECKPOINT_WORKING_MEMORY_FLOOR_BYTES
    );
    assert_below_floor_refusal(db.checkpoint_context(&unbounded).unwrap_err(), capacity);
    assert_below_floor_refusal(
        db.settle_pending_schema_checkpoints_context(&RuntimeTaskContext::default())
            .unwrap_err(),
        capacity,
    );
    assert_eq!(
        assert_below_floor_refusal(
            db.backup_to_context(&backup, &RuntimeTaskContext::default())
                .unwrap_err(),
            capacity
        ),
        CHECKPOINT_WORKING_MEMORY_FLOOR_BYTES
    );
    assert_below_floor_refusal(
        db.compact_relational_row_pages_context(Default::default(), &unbounded)
            .unwrap_err(),
        capacity,
    );
    assert_below_floor_refusal(
        db.compact_relational_overflow_context(Default::default(), &unbounded)
            .unwrap_err(),
        capacity,
    );
    assert!(
        started.elapsed() < hawdb_core::DEFAULT_MAINTENANCE_ADMISSION_WAIT,
        "{:?}",
        started.elapsed()
    );
    // Nothing was admitted, not even a planning scan, and nothing is held.
    assert_eq!(governor.snapshot().admissions, 0);
    assert_idle(&governor);
    assert!(!db.storage_handle_poisoned().unwrap());
    assert_eq!(checkpointed(&db), before);
    assert!(db.relational_row_schema_checkpoint_required().unwrap());
    assert!(!backup.exists());

    let db = db.into_concurrent();
    let started = Instant::now();
    assert_below_floor_refusal(db.checkpoint().unwrap_err(), capacity);
    assert_below_floor_refusal(
        db.settle_pending_schema_checkpoints_context(&unbounded)
            .unwrap_err(),
        capacity,
    );
    assert!(started.elapsed() < hawdb_core::DEFAULT_MAINTENANCE_ADMISSION_WAIT);
    assert_eq!(governor.snapshot().admissions, 0);
    assert_idle(&governor);
}

#[test]
fn crowded_explicit_work_above_the_floor_is_refused_retryably_then_completes() {
    let fixture = Fixture::new();
    let mut db = seeded(&fixture, 64);
    db.query_sql("CREATE TABLE t (id BIGINT PRIMARY KEY, body TEXT)")
        .unwrap();
    db.query_sql("INSERT INTO t VALUES (1, 'one')").unwrap();
    // Capacity fits the largest owner charge (overflow compaction's unhydrated
    // closure scan allowance; row-page compaction uses the shared 64 KiB owner
    // charge, #2099) plus the floor and a margin, so no refusal below is
    // permanent.
    let largest_owner = hawdb_storage::background::EXPLICIT_CHECKPOINT_OWNER_MEMORY_BYTES.max(
        crate::store::RelationalOverflowCompactionConfig::default()
            .admission_bytes()
            .unwrap(),
    );
    assert!(largest_owner + CHECKPOINT_WORKING_MEMORY_FLOOR_BYTES <= 128 * MIB);
    let capacity = largest_owner + CHECKPOINT_WORKING_MEMORY_FLOOR_BYTES + 8 * MIB;
    let governor = capacity_governor(capacity);
    db.set_runtime_governor(governor.clone());
    // Another task holds all but 16 KiB: owner + floor no longer fit, and
    // the progress floor does not apply beside it.
    let held = governor
        .try_admit(
            RuntimeWorkRequest::foreground_query(capacity - 16 * KIB, 0).with_blocking(false),
        )
        .unwrap();
    let baseline = governor.snapshot().admitted_memory_bytes;
    let before = checkpointed(&db);
    let backup = fixture.0.with_extension("backup-crowded");
    for error in [
        db.checkpoint_context(&refuse()).unwrap_err(),
        db.backup_to_context(&backup, &refuse()).unwrap_err(),
        db.compact_relational_row_pages_context(Default::default(), &refuse())
            .unwrap_err(),
        db.compact_relational_overflow_context(Default::default(), &refuse())
            .unwrap_err(),
    ] {
        let refused = refusal(error);
        assert_eq!(refused.code, "memory_saturated");
        assert!(refused.retryable, "{refused:?}");
        assert_eq!(refused.waited, None);
    }
    // A deadline queues for owner + floor, then refuses retryably.
    let waited = refusal(
        db.checkpoint_context(
            &RuntimeTaskContext::default().with_admission_wait(Duration::from_millis(50)),
        )
        .unwrap_err(),
    );
    assert!(waited.retryable);
    assert!(waited.waited.is_some());
    assert_eq!(governor.snapshot().admitted_memory_bytes, baseline);
    assert_eq!(governor.snapshot().queued_admission_waiters, 0);
    assert!(!db.storage_handle_poisoned().unwrap());
    assert_eq!(checkpointed(&db), before);

    // The default wait is admitted once the memory frees, and completes.
    std::thread::scope(|scope| {
        scope.spawn(move || {
            std::thread::sleep(Duration::from_millis(200));
            drop(held);
        });
        let started = Instant::now();
        db.checkpoint().unwrap();
        assert!(started.elapsed() >= Duration::from_millis(150));
    });
    assert!(checkpointed(&db) > before);
    // Owner, floor and leases are all returned.
    assert_idle(&governor);
    db.query_sql("INSERT INTO t VALUES (2, 'two')").unwrap();
    db.backup_to_context(&backup, &refuse()).unwrap();
    assert_idle(&governor);
    db.compact_relational_row_pages_context(Default::default(), &refuse())
        .unwrap();
    assert_idle(&governor);
    drop(db);
    let _ = std::fs::remove_dir_all(&backup);
}

#[test]
fn the_unused_floor_is_released_once_the_checkpoint_is_published() {
    use hawdb_storage::background::EXPLICIT_CHECKPOINT_OWNER_MEMORY_BYTES as OWNER;

    let fixture = Fixture::new();
    let mut db = seeded(&fixture, 64);
    let governor = pinned_governor(4, 8 * GIB);
    db.set_runtime_governor(governor.clone());
    let snapshot = db.explicit_checkpoint_plan_source().unwrap();
    let mut admission =
        crate::api::admit_explicit_checkpoint(&snapshot, &governor, &refuse(), OWNER, false, true)
            .unwrap();
    drop(snapshot);
    // Owner charge and floor are admitted together, before any work.
    let report = admission.memory_report();
    assert_eq!(report.upfront_reserved_bytes, OWNER);
    assert_eq!(
        report.upfront_floor_bytes,
        CHECKPOINT_WORKING_MEMORY_FLOOR_BYTES - OWNER
    );
    assert_eq!(
        governor.snapshot().admitted_memory_bytes,
        CHECKPOINT_WORKING_MEMORY_FLOOR_BYTES
    );
    db.checkpoint_internal(
        None,
        crate::api::CheckpointAdmission::Admitted(&mut admission),
    )
    .unwrap();
    assert!(checkpointed(&db).is_some());
    // Published, with the admission still alive: the floor keeps only what
    // live allocations hold, so the governor holds the owner charge plus
    // those allocations.
    let report = admission.memory_report();
    assert!(
        report.upfront_floor_bytes <= report.live_accounted_bytes,
        "{report:?}"
    );
    assert_eq!(
        governor.snapshot().admitted_memory_bytes,
        OWNER + report.live_accounted_bytes,
        "{report:?}"
    );
    assert!(governor.snapshot().admitted_memory_bytes < CHECKPOINT_WORKING_MEMORY_FLOOR_BYTES);
    drop(admission);
    assert_idle(&governor);
}

/// Every file under `root` with its length: unchanged means nothing was
/// written (no WAL record, no checkpoint generation, no staging file).
fn files_and_lengths(root: &std::path::Path) -> Vec<(std::path::PathBuf, u64)> {
    let mut files = Vec::new();
    let mut pending = vec![root.to_path_buf()];
    while let Some(dir) = pending.pop() {
        for entry in std::fs::read_dir(&dir).unwrap() {
            let entry = entry.unwrap();
            let metadata = entry.metadata().unwrap();
            if metadata.is_dir() {
                pending.push(entry.path());
            } else {
                files.push((entry.path(), metadata.len()));
            }
        }
    }
    files.sort();
    files
}

/// The task of an admitted query permit reserving `memory_bytes`.
fn query_permit(
    governor: &RuntimeGovernor,
    memory_bytes: u64,
) -> (hawdb_qos::RuntimePermit, RuntimeTaskContext) {
    let permit = governor
        .try_admit(RuntimeWorkRequest::foreground_query(memory_bytes, 0))
        .unwrap();
    let task = permit.bind_task_context(RuntimeTaskContext::default());
    assert!(task.has_resource_controllers());
    (permit, task)
}

/// The refusal of Cypher `CHECKPOINT` under a permit of `has` bytes (#2070):
/// typed, query-scoped, not retryable, stating the rule and the size needed.
fn assert_permit_below_floor_refusal(error: HawDBError, has: u64) {
    assert_eq!(error.code(), "resource_budget_exceeded");
    assert!(!error.is_retryable(), "{error:?}");
    let HawDBError::ResourceBudgetExceeded(refused) = &error else {
        panic!("expected a typed budget refusal, got {error:?}");
    };
    assert!(!refused.retryable);
    assert_eq!(
        refused.resource,
        hawdb_core::ResourceBudgetKind::MemoryBytes
    );
    assert_eq!(refused.scope, hawdb_core::ResourceBudgetScope::Query);
    assert_eq!(refused.requested, CHECKPOINT_WORKING_MEMORY_FLOOR_BYTES);
    assert_eq!(refused.budget, has);
    assert_eq!(
        refused.budget_option,
        hawdb_core::ResourceBudgetOption::RuntimeTaskContextMemoryReservationMemoryBytes
    );
    let expected = format!(
        "a query that runs CHECKPOINT needs a permit with at least \
         {CHECKPOINT_WORKING_MEMORY_FLOOR_BYTES} bytes of memory (has {has})"
    );
    assert!(refused.message.contains(&expected), "{}", refused.message);
    assert!(error.to_string().contains(&expected), "{error}");
}

#[derive(Debug)]
struct NoopMemoryTarget;

impl hawdb_core::RuntimeMemoryTarget for NoopMemoryTarget {
    fn target_bytes(&self, hard_limit: u64) -> u64 {
        hard_limit
    }
}

#[test]
fn cypher_checkpoint_under_a_permit_below_the_floor_is_refused_before_any_work() {
    // #2070: Cypher CHECKPOINT in an admitted query runs under the query's
    // permit with no nested admission, so the permit must cover the floor.
    // Below it the query is refused before any checkpoint work starts.
    let fixture = Fixture::new();
    let mut db = seeded(&fixture, 8);
    let governor = pinned_governor(4, 4 * GIB);
    db.set_runtime_governor(governor.clone());
    let checkpoint = crate::QueryRequest::new("CHECKPOINT");
    let before = checkpointed(&db);
    let epoch = db.commit_epoch().unwrap();
    let files = files_and_lengths(&fixture.0);

    let below = CHECKPOINT_WORKING_MEMORY_FLOOR_BYTES - 1;
    let (permit, task) = query_permit(&governor, below);
    let admissions = governor.snapshot().admissions;
    assert_permit_below_floor_refusal(
        db.query_request(checkpoint.with_task_context(&task))
            .unwrap_err(),
        below,
    );
    drop(permit);
    // A governed context that reserves no memory (only a memory target)
    // funds nothing: its permit size is 0.
    let target_only = RuntimeTaskContext::default().with_memory_target(Arc::new(NoopMemoryTarget));
    assert!(target_only.memory_reservation().is_none());
    assert_permit_below_floor_refusal(
        db.query_request(checkpoint.with_task_context(&target_only))
            .unwrap_err(),
        0,
    );
    // Nothing ran: no admission beyond the caller's permit, no checkpoint,
    // no commit, no file written, nothing held, not poisoned.
    assert_eq!(governor.snapshot().admissions, admissions);
    assert_idle(&governor);
    assert_eq!(checkpointed(&db), before);
    assert_eq!(db.commit_epoch().unwrap(), epoch);
    assert_eq!(files_and_lengths(&fixture.0), files);
    assert!(!db.storage_handle_poisoned().unwrap());
    assert_eq!(
        db.synchronous_schema_checkpoint_memory_report().runs,
        0,
        "no checkpoint work was measured"
    );

    // A permit of exactly the floor checkpoints under that permit.
    let (permit, task) = query_permit(&governor, CHECKPOINT_WORKING_MEMORY_FLOOR_BYTES);
    let admissions = governor.snapshot().admissions;
    db.query_request(checkpoint.with_task_context(&task))
        .unwrap();
    assert_eq!(governor.snapshot().admissions, admissions);
    assert!(checkpointed(&db) > before, "{before:?}");
    drop(permit);
    assert_idle(&governor);

    // ConcurrentDatabase routes CHECKPOINT to the same execution path.
    let db = db.into_concurrent();
    db.query("CREATE (:Memory {id: 'after-checkpoint'})")
        .unwrap();
    let epoch = db.commit_epoch().unwrap();
    let files = files_and_lengths(&fixture.0);
    let (permit, task) = query_permit(&governor, below);
    assert_permit_below_floor_refusal(
        db.query_request(checkpoint.with_task_context(&task))
            .unwrap_err(),
        below,
    );
    drop(permit);
    assert_idle(&governor);
    assert_eq!(db.commit_epoch().unwrap(), epoch);
    assert_eq!(files_and_lengths(&fixture.0), files);
    // Still usable: a floor-sized permit checkpoints (a new generation is
    // written).
    let (permit, task) = query_permit(&governor, CHECKPOINT_WORKING_MEMORY_FLOOR_BYTES);
    db.query_request(checkpoint.with_task_context(&task))
        .unwrap();
    assert_ne!(files_and_lengths(&fixture.0), files);
    drop(permit);
    assert_idle(&governor);
}

#[test]
fn explicit_checkpoint_requirement_is_the_refusal_line() {
    // #2070: the exposed requirement is the automatic owner's floor and the
    // exact capacity at which explicit checkpoint and settle are admitted.
    let fixture = Fixture::new();
    let mut db = seeded(&fixture, 8);
    let required = db.explicit_checkpoint_capacity_required_bytes();
    assert_eq!(required, CHECKPOINT_WORKING_MEMORY_FLOOR_BYTES);
    // One byte short: refused at once, not retryable, nothing admitted.
    let governor = capacity_governor(required - 1);
    db.set_runtime_governor(governor.clone());
    assert_eq!(
        assert_below_floor_refusal(db.checkpoint().unwrap_err(), required - 1),
        required
    );
    assert_eq!(governor.snapshot().admissions, 0);
    // Exactly the requirement: admitted and published.
    let governor = capacity_governor(required);
    db.set_runtime_governor(governor.clone());
    let before = checkpointed(&db);
    db.checkpoint().unwrap();
    assert!(checkpointed(&db) > before);
    assert_idle(&governor);

    let governor = capacity_governor(required - 1);
    db.set_runtime_governor(governor.clone());
    let db = db.into_concurrent();
    assert_eq!(db.explicit_checkpoint_capacity_required_bytes(), required);
    db.query("CREATE (:Memory {id: 'concurrent'})").unwrap();
    let files = files_and_lengths(&fixture.0);
    assert_eq!(
        assert_below_floor_refusal(db.checkpoint().unwrap_err(), required - 1),
        required
    );
    assert_eq!(governor.snapshot().admissions, 0);
    assert_eq!(files_and_lengths(&fixture.0), files);
    assert!(governor.update_resources(tight_resources(required)));
    assert_eq!(governor.snapshot().limits.memory_capacity_bytes, required);
    db.checkpoint().unwrap();
    assert_ne!(files_and_lengths(&fixture.0), files);
    assert_idle(&governor);
}

#[test]
fn cypher_checkpoint_under_caller_permit_accounts_memory_cumulatively_without_double_charging() {
    // #2078: Cypher CHECKPOINT inside an admitted query must account every
    // working-memory allocation cumulatively against the caller permit's
    // reservation and governor ledger without a second admission or
    // double-charging `admitted_memory_bytes`.
    let fixture = Fixture::new();
    let mut db = seeded(&fixture, 16);
    let floor = CHECKPOINT_WORKING_MEMORY_FLOOR_BYTES;
    let governor = capacity_governor(floor);
    db.set_runtime_governor(governor.clone());
    let checkpoint = crate::QueryRequest::new("CHECKPOINT");

    // Exact-capacity governor: the permit already holds `floor`, so running
    // CHECKPOINT must not double-charge `admitted_memory_bytes` or fail with
    // MemorySaturated.
    let (permit, task) = query_permit(&governor, floor);
    assert!(task.memory_controller().is_none());
    let before = governor.snapshot();
    assert_eq!(before.admitted_memory_bytes, floor);
    db.query_request(checkpoint.with_task_context(&task))
        .unwrap();
    let during = governor.snapshot();
    assert_eq!(during.admissions, before.admissions);
    assert_eq!(during.admitted_memory_bytes, floor);
    let report = db.synchronous_schema_checkpoint_memory_report();
    assert_eq!(report.runs, 0);
    assert_eq!(report.explicit_runs, 1);
    assert_eq!(report.explicit_last_planned_ceiling_bytes, floor);
    assert_eq!(report.explicit_last_working_ceiling_bytes, floor);
    assert!(report.explicit_last_peak_bytes > 0, "{report:?}");
    assert!(!db.storage_handle_poisoned().unwrap());
    drop(permit);
    assert_idle(&governor);

    // ConcurrentDatabase routes Cypher CHECKPOINT through the same path.
    let db = db.into_concurrent();
    db.query("CREATE (:Memory {id: 'concurrent-ledger'})")
        .unwrap();
    let (permit, task) = query_permit(&governor, floor);
    let before = governor.snapshot();
    db.query_request(checkpoint.with_task_context(&task))
        .unwrap();
    let after = governor.snapshot();
    assert_eq!(after.admissions, before.admissions);
    assert_eq!(after.admitted_memory_bytes, floor);
    let report = db.synchronous_schema_checkpoint_memory_report().unwrap();
    assert_eq!(report.explicit_runs, 2);
    assert!(report.explicit_last_peak_bytes > 0, "{report:?}");
    drop(permit);
    assert_idle(&governor);

    // Cumulative enforcement on a governor-backed caller permit: 40 MiB + 40 MiB
    // exceeds a 64 MiB reservation even though each single request fits.
    let (permit, task) = query_permit(&governor, floor);
    let caller = hawdb_storage::background::CallerPermitCheckpointWork::new(&task);
    let work_task = caller.task();
    let epoch_before = work_task
        .memory_controller()
        .unwrap()
        .pooled_admission()
        .unwrap();
    let first = work_task
        .reserve_working_memory(40 * MIB)
        .unwrap()
        .expect("caller permit attaches a cumulative controller");
    let refused = hawdb_storage::background::classify_explicit_checkpoint(
        caller.work(),
        "explicit checkpoint",
        |_| {
            work_task.reserve_working_memory(40 * MIB).map_err(|error| {
                hawdb_storage::background::checkpoint_memory_refusal(
                    &hawdb_storage::background::CheckpointWorkError::Memory(error),
                    "explicit checkpoint",
                )
            })
        },
    )
    .unwrap_err();
    assert_eq!(refused.code(), "resource_budget_exceeded");
    assert!(!refused.is_retryable(), "{refused:?}");
    let HawDBError::ResourceBudgetExceeded(budget_error) = &refused else {
        panic!("expected typed ResourceBudgetExceeded, got {refused:?}");
    };
    assert_eq!(
        budget_error.memory_class,
        Some(hawdb_core::MemoryClass::CheckpointWorkingMemory)
    );
    assert!(
        work_task
            .memory_controller()
            .unwrap()
            .pooled_admission()
            .unwrap()
            > epoch_before,
        "overflow must notify the governor refusal epoch"
    );
    drop(first);
    let second = work_task.reserve_working_memory(40 * MIB).unwrap().unwrap();
    drop(second);
    let (ceiling, peak) = caller.measured_memory().unwrap();
    assert_eq!(ceiling, floor);
    assert_eq!(peak, 40 * MIB);
    caller.close();
    assert!(matches!(
        work_task.reserve_working_memory(1),
        Err(hawdb_core::RuntimeMemoryError::Closed)
    ));
    drop(permit);
    assert_idle(&governor);

    // Synthetic governed task without a governor target still enforces
    // cumulative limits via the standalone fallback.
    let synthetic = RuntimeTaskContext::default()
        .with_memory_target(Arc::new(NoopMemoryTarget))
        .with_memory_reservation(hawdb_core::RuntimeMemoryReservation::new(floor, 0));
    let caller = hawdb_storage::background::CallerPermitCheckpointWork::new(&synthetic);
    let first = caller
        .task()
        .reserve_working_memory(40 * MIB)
        .unwrap()
        .unwrap();
    assert!(matches!(
        caller.task().reserve_working_memory(40 * MIB),
        Err(hawdb_core::RuntimeMemoryError::ReservationExceeded { .. })
    ));
    drop(first);
    let second = caller
        .task()
        .reserve_working_memory(40 * MIB)
        .unwrap()
        .unwrap();
    drop(second);
    assert_eq!(caller.measured_memory().unwrap().0, floor);
    caller.close();

    // A caller-supplied controller is preserved unchanged.
    #[derive(Debug)]
    struct PassThroughController;
    impl hawdb_core::RuntimeMemoryController for PassThroughController {
        fn reserve(
            &self,
            _bytes: u64,
            _ceiling: u64,
        ) -> std::result::Result<
            Box<dyn hawdb_core::RuntimeMemoryPermit>,
            hawdb_core::RuntimeMemoryError,
        > {
            Err(hawdb_core::RuntimeMemoryError::Closed)
        }
    }
    let custom = Arc::new(PassThroughController);
    let with_controller = RuntimeTaskContext::default()
        .with_memory_reservation(hawdb_core::RuntimeMemoryReservation::new(floor, 0))
        .with_memory_controller(custom.clone());
    let caller = hawdb_storage::background::CallerPermitCheckpointWork::new(&with_controller);
    assert!(caller.measured_memory().is_none());
    assert!(matches!(
        caller.task().reserve_working_memory(1),
        Err(hawdb_core::RuntimeMemoryError::Closed)
    ));
}

#[test]
fn default_relational_compactions_are_admitted_on_256_mib_governor() {
    use std::num::NonZeroU64;

    let fixture = Fixture::new();
    let seed_db_dir = fixture.0.with_extension("seed-256m");
    {
        let mut seed = Database::open_with_config(
            &seed_db_dir,
            DatabaseConfig {
                relational_index_mode: crate::RelationalIndexMode::Shadow,
                ..DatabaseConfig::default()
            },
        )
        .unwrap();
        seed.query_sql("CREATE TABLE docs (id BIGINT PRIMARY KEY, body TEXT)")
            .unwrap();
        let body = format!("overflow-{}", "x".repeat(8 * 1024));
        seed.query_sql(&format!("INSERT INTO docs VALUES (1, '{body}')"))
            .unwrap();
        seed.checkpoint().unwrap();
    }
    let mut db = Database::open_with_config(
        &seed_db_dir,
        DatabaseConfig {
            storage_residency_mode: crate::StorageResidencyMode::OutOfCore,
            relational_index_mode: crate::RelationalIndexMode::Authoritative,
            ..DatabaseConfig::default()
        },
    )
    .unwrap();
    let row_requirement = db
        .runtime
        .get()
        .unwrap()
        .store
        .relational_row_page_compaction_admission_bytes(Default::default())
        .unwrap();
    let overflow_allowance = crate::store::RelationalOverflowCompactionConfig::default()
        .admission_bytes()
        .unwrap();
    assert_eq!(row_requirement, CHECKPOINT_WORKING_MEMORY_FLOOR_BYTES);
    assert!(row_requirement <= 128 * MIB);
    assert!(overflow_allowance + CHECKPOINT_WORKING_MEMORY_FLOOR_BYTES <= 128 * MIB);

    let governor = capacity_governor(256 * MIB);
    db.set_runtime_governor(governor.clone());

    let row_report = db
        .compact_relational_row_pages_context(Default::default(), &refuse())
        .unwrap();
    assert_eq!(
        row_report.admitted_memory_bytes,
        CHECKPOINT_WORKING_MEMORY_FLOOR_BYTES
    );
    assert_idle(&governor);

    let overflow_report = db
        .compact_relational_overflow_context(Default::default(), &refuse())
        .unwrap();
    assert_eq!(overflow_report.admitted_memory_bytes, overflow_allowance);
    assert_idle(&governor);

    drop(db);
    let _ = std::fs::remove_dir_all(&seed_db_dir);
    // Keep materialized-allowance refusal typed and non-retryable (#2099).
    let mut mat_db = seeded(&fixture, 8);
    mat_db
        .query_sql("CREATE TABLE docs (id BIGINT PRIMARY KEY, body TEXT)")
        .unwrap();
    mat_db
        .query_sql("INSERT INTO docs VALUES (1, 'hello')")
        .unwrap();
    mat_db.set_runtime_governor(governor.clone());
    let err = mat_db
        .compact_relational_row_pages_context(
            crate::store::RelationalRowPageCompactionConfig {
                max_materialized_checkpoint_bytes: NonZeroU64::new(1).unwrap(),
                ..Default::default()
            },
            &refuse(),
        )
        .unwrap_err();
    match err {
        HawDBError::ResourceBudgetExceeded(budget) => {
            assert!(!budget.retryable, "{budget:?}");
            assert_eq!(budget.resource, hawdb_core::ResourceBudgetKind::MemoryBytes);
            assert_eq!(budget.scope, hawdb_core::ResourceBudgetScope::Operator);
            assert_eq!(budget.budget, 1);
            assert!(budget.requested > budget.budget, "{budget:?}");
            assert_eq!(
                budget.budget_option,
                hawdb_core::ResourceBudgetOption::RelationalRowPageCompactionConfigMaxMaterializedCheckpointBytes
            );
            assert!(
                budget.message.contains("materialized checkpoint allowance"),
                "{}",
                budget.message
            );
        }
        other => panic!("expected typed ResourceBudgetExceeded, got {other:?}"),
    }
    assert!(!mat_db.storage_handle_poisoned().unwrap());
    assert_idle(&governor);
}
