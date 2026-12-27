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

use super::*;
use crate::api::Database;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};

static TEMP_SEQ: AtomicU64 = AtomicU64::new(0);

struct TempDir(std::path::PathBuf);

impl TempDir {
    fn new(prefix: &str) -> Self {
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let seq = TEMP_SEQ.fetch_add(1, Ordering::Relaxed);
        let dir =
            std::env::temp_dir().join(format!("{prefix}-{}-{nanos}-{seq}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        Self(dir)
    }

    fn path(&self) -> &std::path::Path {
        &self.0
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn setup_events_db() -> Database {
    let mut db = Database::new();
    db.query_sql("CREATE TABLE events (id BIGINT PRIMARY KEY, state TEXT, payload TEXT)")
        .unwrap();
    db.query_sql("INSERT INTO events (id, state, payload) VALUES (1, 'expired', 'old-a')")
        .unwrap();
    db.query_sql("INSERT INTO events (id, state, payload) VALUES (2, 'active', 'keep-b')")
        .unwrap();
    db.query_sql("INSERT INTO events (id, state, payload) VALUES (3, 'expired', 'old-c')")
        .unwrap();
    db.query_sql("INSERT INTO events (id, state, payload) VALUES (4, 'pending', 'defer-d')")
        .unwrap();
    db
}

fn state_evaluator() -> Arc<dyn RetentionRuleEvaluator> {
    Arc::new(|row: &RetentionCandidateRow| {
        let state = match row.values.get("state") {
            Some(Value::String(s)) => s.as_str(),
            _ => {
                return Ok(RetentionDecisionOutcome::defer(
                    RetentionReasonCode::custom("missing_state"),
                ))
            }
        };
        match state {
            "expired" => Ok(RetentionDecisionOutcome::eligible()),
            "active" => Ok(RetentionDecisionOutcome::retain()),
            _ => Ok(RetentionDecisionOutcome::defer(
                RetentionReasonCode::custom("pending"),
            )),
        }
    })
}

fn count_rows(db: &mut Database, table: &str) -> i64 {
    let out = db
        .query_sql(&format!(
            "SELECT COUNT(*) AS cnt FROM {}",
            quote_sql_ident(table)
        ))
        .unwrap();
    match out.rows.iter().next().unwrap().values().next().unwrap() {
        Value::Int(n) => *n,
        other => panic!("expected Int count, got {other:?}"),
    }
}

#[test]
fn enforces_one_active_rule_per_table_and_monotonic_generations() {
    let db = setup_events_db();
    let mut registry = TableRetentionRegistry::new();
    registry
        .register_evaluator("expire_events", state_evaluator())
        .unwrap();

    let gen1 = registry
        .register_rule(&db, RetentionRuleDescriptor::new("events", "expire_events"))
        .unwrap();
    assert_eq!(gen1, 1);
    assert_eq!(registry.active_rule_count(), 1);

    // Duplicate registration on same table is rejected.
    let dup = registry.register_rule(&db, RetentionRuleDescriptor::new("events", "expire_events"));
    assert!(dup.is_err());

    // Replace requires exact generation.
    assert!(registry
        .replace_rule(
            &db,
            gen1 + 1,
            RetentionRuleDescriptor::new("events", "expire_events"),
        )
        .is_err());
    let gen2 = registry
        .replace_rule(
            &db,
            gen1,
            RetentionRuleDescriptor::new("events", "expire_events").with_description("v2"),
        )
        .unwrap();
    assert_eq!(gen2, 2);

    // Remove requires exact generation and never resets the counter.
    assert!(registry.remove_rule("events", gen1).is_err());
    let removed = registry.remove_rule("events", gen2).unwrap();
    assert_eq!(removed.rule_generation, 2);
    assert_eq!(registry.active_rule_count(), 0);

    let gen3 = registry
        .register_rule(&db, RetentionRuleDescriptor::new("events", "expire_events"))
        .unwrap();
    assert_eq!(gen3, 3);
}

#[test]
fn dry_run_and_apply_report_distinguish_logical_delete_from_physical_reclaim() {
    let mut db = setup_events_db();
    let mut registry = TableRetentionRegistry::new();
    registry
        .register_evaluator("expire_events", state_evaluator())
        .unwrap();
    let generation = registry
        .register_rule(&db, RetentionRuleDescriptor::new("events", "expire_events"))
        .unwrap();
    let task = RuntimeTaskContext::default();

    let dry = registry.run(
        &mut db,
        RetentionRunRequest::new("events", generation, RetentionRunMode::DryRun, &task),
    );
    assert!(!dry.aborted);
    assert_eq!(dry.scanned_rows, 4);
    assert_eq!(dry.eligible, 2);
    assert_eq!(dry.retained, 1);
    assert_eq!(dry.deferred, 1);
    assert_eq!(dry.deleted, 0);
    assert_eq!(dry.physical_reclaimed_bytes, 0);
    assert_eq!(count_rows(&mut db, "events"), 4);

    let applied = registry.run(
        &mut db,
        RetentionRunRequest::new("events", generation, RetentionRunMode::Apply, &task),
    );
    assert!(!applied.aborted);
    assert_eq!(applied.scanned_rows, 4);
    assert_eq!(applied.eligible, 2);
    assert_eq!(applied.deleted, 2);
    assert_eq!(applied.retained, 1);
    assert_eq!(applied.deferred, 1);
    assert_eq!(applied.invalidated_on_revalidate, 0);
    assert_eq!(applied.physical_reclaimed_bytes, 0);
    assert_eq!(count_rows(&mut db, "events"), 2);
}

#[test]
fn two_tables_stay_independent_and_unregistered_tables_are_untouched() {
    let mut db = Database::new();
    db.query_sql("CREATE TABLE logs_a (id BIGINT PRIMARY KEY, state TEXT)")
        .unwrap();
    db.query_sql("CREATE TABLE logs_b (id BIGINT PRIMARY KEY, state TEXT)")
        .unwrap();
    db.query_sql("CREATE TABLE unmanaged (id BIGINT PRIMARY KEY, state TEXT)")
        .unwrap();
    for table in ["logs_a", "logs_b", "unmanaged"] {
        db.query_sql(&format!(
            "INSERT INTO {table} (id, state) VALUES (1, 'expired')"
        ))
        .unwrap();
        db.query_sql(&format!(
            "INSERT INTO {table} (id, state) VALUES (2, 'active')"
        ))
        .unwrap();
    }

    let mut registry = TableRetentionRegistry::new();
    registry
        .register_evaluator("expire", state_evaluator())
        .unwrap();
    let gen_a = registry
        .register_rule(&db, RetentionRuleDescriptor::new("logs_a", "expire"))
        .unwrap();
    let _gen_b = registry
        .register_rule(&db, RetentionRuleDescriptor::new("logs_b", "expire"))
        .unwrap();
    let task = RuntimeTaskContext::default();

    let report = registry.run(
        &mut db,
        RetentionRunRequest::new("logs_a", gen_a, RetentionRunMode::Apply, &task),
    );
    assert!(!report.aborted);
    assert_eq!(report.deleted, 1);
    assert_eq!(count_rows(&mut db, "logs_a"), 1);
    assert_eq!(count_rows(&mut db, "logs_b"), 2);
    assert_eq!(count_rows(&mut db, "unmanaged"), 2);
}

#[test]
fn alter_drop_recreate_and_reopen_invalidate_stale_authority() {
    let task = RuntimeTaskContext::default();

    // 1. Missing table check fails closed with TableMissing (covers future DROP/RENAME DDL).
    let mut db = setup_events_db();
    let mut registry = TableRetentionRegistry::new();
    registry
        .register_evaluator("expire_events", state_evaluator())
        .unwrap();
    let generation = registry
        .register_rule(&db, RetentionRuleDescriptor::new("events", "expire_events"))
        .unwrap();
    let mut missing = registry.rule_for("events").unwrap().clone();
    missing.descriptor.table = "events_renamed_or_dropped".into();
    assert_eq!(
        verify_live_binding(&db, &missing).err(),
        Some(RetentionReasonCode::TableMissing)
    );

    // 2. Schema alteration (ALTER TABLE ... ADD COLUMN) invalidates stale rule.
    db.query_sql("ALTER TABLE events ADD COLUMN extra TEXT")
        .unwrap();
    let report = registry.run(
        &mut db,
        RetentionRunRequest::new("events", generation, RetentionRunMode::Apply, &task),
    );
    assert!(report.aborted);
    assert_eq!(report.deleted, 0);
    assert!(report
        .reason_codes
        .contains(&RetentionReasonCode::SchemaEpochChanged));
    assert_eq!(count_rows(&mut db, "events"), 4);

    // 3. Intervening DDL (e.g., CREATE TABLE / drop+recreate) bumps schema_epoch and fails closed.
    let mut db = setup_events_db();
    let mut registry = TableRetentionRegistry::new();
    registry
        .register_evaluator("expire_events", state_evaluator())
        .unwrap();
    let generation = registry
        .register_rule(&db, RetentionRuleDescriptor::new("events", "expire_events"))
        .unwrap();
    db.query_sql("CREATE TABLE other_table (id BIGINT PRIMARY KEY)")
        .unwrap();
    let report = registry.run(
        &mut db,
        RetentionRunRequest::new("events", generation, RetentionRunMode::Apply, &task),
    );
    assert!(report.aborted);
    assert_eq!(report.deleted, 0);
    assert!(report
        .reason_codes
        .contains(&RetentionReasonCode::SchemaEpochChanged));
    assert_eq!(count_rows(&mut db, "events"), 4);

    // 4. Schema digest mismatch check also fails closed even if schema_epoch matches.
    let mut digest_mismatch = registry.rule_for("events").unwrap().clone();
    digest_mismatch.identity.schema_epoch = db
        .runtime
        .get()
        .unwrap()
        .store
        .relational_state()
        .schema_epoch();
    digest_mismatch.identity.schema_digest[0] ^= 0xff;
    assert_eq!(
        verify_live_binding(&db, &digest_mismatch).err(),
        Some(RetentionReasonCode::SchemaDigestMismatch)
    );

    // 5. Reopen durable DB invalidates stale in-memory authority.
    let tmp = TempDir::new("hawdb-retention-reopen");
    let db_path = tmp.path().join("db");
    let mut registry = TableRetentionRegistry::new();
    registry
        .register_evaluator("expire_events", state_evaluator())
        .unwrap();
    let generation = {
        let mut db = Database::open(&db_path).unwrap();
        db.query_sql("CREATE TABLE events (id BIGINT PRIMARY KEY, state TEXT)")
            .unwrap();
        db.query_sql("INSERT INTO events (id, state) VALUES (1, 'expired')")
            .unwrap();
        let generation = registry
            .register_rule(&db, RetentionRuleDescriptor::new("events", "expire_events"))
            .unwrap();
        db.checkpoint().unwrap();
        generation
    };
    let mut reopened = Database::open(&db_path).unwrap();
    let report = registry.run(
        &mut reopened,
        RetentionRunRequest::new("events", generation, RetentionRunMode::Apply, &task),
    );
    assert!(report.aborted);
    assert_eq!(report.deleted, 0);
    assert!(report
        .reason_codes
        .contains(&RetentionReasonCode::DatabaseIdentityMismatch));
    assert_eq!(count_rows(&mut reopened, "events"), 1);
}

#[test]
fn pre_commit_revalidation_blocks_concurrent_update_new_dependency_and_rule_replace() {
    // 1. Concurrent UPDATE between eval and apply invalidates that row only.
    let mut db = setup_events_db();
    let mut registry = TableRetentionRegistry::new();
    registry
        .register_evaluator("expire_events", state_evaluator())
        .unwrap();
    let generation = registry
        .register_rule(&db, RetentionRuleDescriptor::new("events", "expire_events"))
        .unwrap();
    let task = RuntimeTaskContext::default();
    let report = registry.run_with_before_apply_hook(
        &mut db,
        RetentionRunRequest::new("events", generation, RetentionRunMode::Apply, &task),
        |_, db| {
            db.query_sql("UPDATE events SET state = 'active' WHERE id = 1")
                .unwrap();
        },
    );
    assert!(!report.aborted);
    assert_eq!(report.eligible, 2);
    assert_eq!(report.deleted, 1);
    assert_eq!(report.invalidated_on_revalidate, 1);
    assert!(report
        .reason_codes
        .contains(&RetentionReasonCode::RowChangedSinceEval));
    assert_eq!(count_rows(&mut db, "events"), 3);

    // 2. Concurrent child row INSERT blocks deletion via dependency revalidation.
    let mut db = Database::new();
    db.query_sql("CREATE TABLE parents (id BIGINT PRIMARY KEY, state TEXT)")
        .unwrap();
    db.query_sql("CREATE TABLE children (id BIGINT PRIMARY KEY, parent_id BIGINT)")
        .unwrap();
    db.query_sql("INSERT INTO parents (id, state) VALUES (1, 'expired')")
        .unwrap();
    db.query_sql("INSERT INTO parents (id, state) VALUES (2, 'expired')")
        .unwrap();
    let mut registry = TableRetentionRegistry::new();
    registry
        .register_evaluator("expire_parents", state_evaluator())
        .unwrap();
    let desc = RetentionRuleDescriptor::new("parents", "expire_parents")
        .with_dependency(RetentionDependencyCheck::new("children", "parent_id", "id"));
    let generation = registry.register_rule(&db, desc).unwrap();
    let report = registry.run_with_before_apply_hook(
        &mut db,
        RetentionRunRequest::new("parents", generation, RetentionRunMode::Apply, &task),
        |_, db| {
            db.query_sql("INSERT INTO children (id, parent_id) VALUES (10, 1)")
                .unwrap();
        },
    );
    assert!(!report.aborted);
    assert_eq!(report.eligible, 2);
    assert_eq!(report.deleted, 1);
    assert_eq!(report.invalidated_on_revalidate, 1);
    assert!(report
        .reason_codes
        .contains(&RetentionReasonCode::DependencyReferenced));
    assert_eq!(count_rows(&mut db, "parents"), 1);

    // 3. Concurrent rule replacement aborts apply with zero deletes.
    let mut db = setup_events_db();
    let mut registry = TableRetentionRegistry::new();
    registry
        .register_evaluator("expire_events", state_evaluator())
        .unwrap();
    let generation = registry
        .register_rule(&db, RetentionRuleDescriptor::new("events", "expire_events"))
        .unwrap();
    let report = registry.run_with_before_apply_hook(
        &mut db,
        RetentionRunRequest::new("events", generation, RetentionRunMode::Apply, &task),
        |reg, db| {
            reg.replace_rule(
                db,
                generation,
                RetentionRuleDescriptor::new("events", "expire_events"),
            )
            .unwrap();
        },
    );
    assert!(report.aborted);
    assert_eq!(report.deleted, 0);
    assert!(report
        .reason_codes
        .contains(&RetentionReasonCode::RuleGenerationMismatch));
    assert_eq!(count_rows(&mut db, "events"), 4);
}

#[test]
fn active_reader_snapshot_remains_intact_across_logical_delete() {
    let mut db = setup_events_db();
    let mut registry = TableRetentionRegistry::new();
    registry
        .register_evaluator("expire_events", state_evaluator())
        .unwrap();
    let generation = registry
        .register_rule(&db, RetentionRuleDescriptor::new("events", "expire_events"))
        .unwrap();
    let reader = db.begin_read_transaction().unwrap();
    let task = RuntimeTaskContext::default();

    let report = registry.run(
        &mut db,
        RetentionRunRequest::new("events", generation, RetentionRunMode::Apply, &task),
    );
    assert!(!report.aborted);
    assert_eq!(report.deleted, 2);
    assert_eq!(report.physical_reclaimed_bytes, 0);
    assert!(report.active_reader_snapshots >= 1);
    assert!(report
        .reason_codes
        .contains(&RetentionReasonCode::ActiveReaderSnapshotsPresent));

    // Active MVCC snapshot still observes all 4 rows.
    let snap = reader
        .query_sql("SELECT COUNT(*) AS cnt FROM events")
        .unwrap();
    let snap_count = match snap.rows.iter().next().unwrap().values().next().unwrap() {
        Value::Int(n) => *n,
        other => panic!("expected Int, got {other:?}"),
    };
    assert_eq!(snap_count, 4);
    drop(reader);
    assert_eq!(count_rows(&mut db, "events"), 2);
}

#[test]
fn fails_closed_on_missing_impl_unknown_generation_error_cancel_and_budgets() {
    let mut db = setup_events_db();
    let mut registry = TableRetentionRegistry::new();
    let generation = registry
        .register_rule(&db, RetentionRuleDescriptor::new("events", "missing_impl"))
        .unwrap();
    let task = RuntimeTaskContext::default();

    // Missing evaluator implementation -> zero deletes.
    let report = registry.run(
        &mut db,
        RetentionRunRequest::new("events", generation, RetentionRunMode::Apply, &task),
    );
    assert!(report.aborted);
    assert_eq!(report.deleted, 0);
    assert!(report
        .reason_codes
        .contains(&RetentionReasonCode::MissingRuleImplementation));

    // Unknown generation / unregistered table -> zero deletes.
    let report = registry.run(
        &mut db,
        RetentionRunRequest::new("unknown_tbl", 99, RetentionRunMode::Apply, &task),
    );
    assert!(report.aborted);
    assert_eq!(report.deleted, 0);
    assert!(report
        .reason_codes
        .contains(&RetentionReasonCode::UnknownRuleGeneration));

    // Callback error -> zero deletes.
    registry
        .register_evaluator(
            "failing_impl",
            Arc::new(|row: &RetentionCandidateRow| {
                if row.values.get("id") == Some(&Value::Int(2)) {
                    Err("boom".into())
                } else {
                    Ok(RetentionDecisionOutcome::eligible())
                }
            }),
        )
        .unwrap();
    let generation = registry
        .replace_rule(
            &db,
            generation,
            RetentionRuleDescriptor::new("events", "failing_impl"),
        )
        .unwrap();
    let report = registry.run(
        &mut db,
        RetentionRunRequest::new("events", generation, RetentionRunMode::Apply, &task),
    );
    assert!(report.aborted);
    assert_eq!(report.deleted, 0);
    assert!(report
        .reason_codes
        .contains(&RetentionReasonCode::EvaluatorError));
    assert_eq!(count_rows(&mut db, "events"), 4);

    // Cancellation -> zero deletes.
    registry
        .register_evaluator("expire_events", state_evaluator())
        .unwrap();
    let generation = registry
        .replace_rule(
            &db,
            generation,
            RetentionRuleDescriptor::new("events", "expire_events"),
        )
        .unwrap();
    let cancelled_token = hawdb_core::RuntimeCancellationToken::new();
    cancelled_token.cancel();
    let cancelled = RuntimeTaskContext::without_deadline(cancelled_token);
    let report = registry.run(
        &mut db,
        RetentionRunRequest::new("events", generation, RetentionRunMode::Apply, &cancelled),
    );
    assert!(report.aborted);
    assert_eq!(report.deleted, 0);
    assert!(report
        .reason_codes
        .contains(&RetentionReasonCode::TaskStopped));
    assert_eq!(count_rows(&mut db, "events"), 4);

    // Budget exceeded (max_rows) -> incomplete read, zero deletes.
    let report = registry.run(
        &mut db,
        RetentionRunRequest::new("events", generation, RetentionRunMode::Apply, &task)
            .with_budgets(RetentionRunBudgets {
                max_rows: 2,
                ..Default::default()
            }),
    );
    assert!(report.aborted);
    assert_eq!(report.deleted, 0);
    assert!(report
        .reason_codes
        .contains(&RetentionReasonCode::BudgetExceeded));
    assert!(report
        .reason_codes
        .contains(&RetentionReasonCode::IncompleteRead));
    assert_eq!(count_rows(&mut db, "events"), 4);

    // Budget exceeded (max_delete_rows) -> zero deletes.
    let report = registry.run(
        &mut db,
        RetentionRunRequest::new("events", generation, RetentionRunMode::Apply, &task)
            .with_budgets(RetentionRunBudgets {
                max_delete_rows: 1,
                ..Default::default()
            }),
    );
    assert!(report.aborted);
    assert_eq!(report.deleted, 0);
    assert!(report
        .reason_codes
        .contains(&RetentionReasonCode::BudgetExceeded));
    assert_eq!(count_rows(&mut db, "events"), 4);

    // Budget exceeded (max_payload_bytes) -> zero deletes.
    let report = registry.run(
        &mut db,
        RetentionRunRequest::new("events", generation, RetentionRunMode::Apply, &task)
            .with_budgets(RetentionRunBudgets {
                max_payload_bytes: 4,
                ..Default::default()
            }),
    );
    assert!(report.aborted);
    assert_eq!(report.deleted, 0);
    assert!(report
        .reason_codes
        .contains(&RetentionReasonCode::BudgetExceeded));
    assert_eq!(count_rows(&mut db, "events"), 4);
}

#[test]
fn explicit_time_budget_aborts_conservatively_with_zero_deletes() {
    let mut db = setup_events_db();
    let mut registry = TableRetentionRegistry::new();
    let task = RuntimeTaskContext::default();

    // Zero duration aborts immediately in preflight with zero deletes.
    registry
        .register_evaluator("expire_events", state_evaluator())
        .unwrap();
    let generation = registry
        .register_rule(&db, RetentionRuleDescriptor::new("events", "expire_events"))
        .unwrap();
    let zero_budget = registry.run(
        &mut db,
        RetentionRunRequest::new("events", generation, RetentionRunMode::Apply, &task)
            .with_budgets(RetentionRunBudgets {
                max_duration: Some(Duration::ZERO),
                ..Default::default()
            }),
    );
    assert!(zero_budget.aborted);
    assert_eq!(zero_budget.deleted, 0);
    assert!(zero_budget
        .reason_codes
        .contains(&RetentionReasonCode::BudgetExceeded));
    assert_eq!(count_rows(&mut db, "events"), 4);

    // Slow evaluator exceeding max_duration mid-run aborts with zero deletes.
    let slow_calls = Arc::new(AtomicU64::new(0));
    let slow_calls_clone = slow_calls.clone();
    registry
        .register_evaluator(
            "slow_expire",
            Arc::new(move |_row: &RetentionCandidateRow| {
                let n = slow_calls_clone.fetch_add(1, Ordering::Relaxed);
                if n == 1 {
                    std::thread::sleep(std::time::Duration::from_millis(25));
                }
                Ok(RetentionDecisionOutcome::eligible())
            }),
        )
        .unwrap();
    let gen2 = registry
        .replace_rule(
            &db,
            generation,
            RetentionRuleDescriptor::new("events", "slow_expire"),
        )
        .unwrap();
    let slow_report = registry.run(
        &mut db,
        RetentionRunRequest::new("events", gen2, RetentionRunMode::Apply, &task).with_budgets(
            RetentionRunBudgets {
                max_duration: Some(Duration::from_millis(10)),
                ..Default::default()
            },
        ),
    );
    assert!(slow_report.aborted);
    assert_eq!(slow_report.deleted, 0);
    assert!(slow_report
        .reason_codes
        .contains(&RetentionReasonCode::BudgetExceeded));
    assert_eq!(count_rows(&mut db, "events"), 4);
}

fn make_test_governor(
    memory_budget_bytes: u64,
    cpu_slots: usize,
    background_tasks: usize,
) -> hawdb_qos::RuntimeGovernor {
    use hawdb_qos::{
        IoConcurrencyBudget, RuntimeGovernor, RuntimeGovernorConfig, RuntimeMemorySnapshot,
        RuntimeResourceBudget, RuntimeResourceSnapshot,
    };
    use std::num::NonZeroUsize;

    RuntimeGovernor::new(
        RuntimeGovernorConfig {
            cpu_slot_limit: NonZeroUsize::new(cpu_slots),
            background_task_limit: NonZeroUsize::new(background_tasks),
            memory_budget_bytes: Some(memory_budget_bytes),
            ..RuntimeGovernorConfig::shared_host()
        },
        RuntimeResourceSnapshot::from_parts(
            RuntimeResourceBudget::from_limits(
                NonZeroUsize::new(cpu_slots.max(1)).unwrap(),
                None,
                None,
            ),
            RuntimeMemorySnapshot::from_limits(
                Some(1024 * 1024 * 1024),
                Some(1024 * 1024 * 1024),
                None,
                None,
                None,
            ),
        ),
        IoConcurrencyBudget::new(2, 1),
    )
}

#[test]
fn runtime_governor_admission_is_enforced_and_released_on_all_outcomes() {
    let task = RuntimeTaskContext::default();
    let mut db = setup_events_db();
    let mut registry = TableRetentionRegistry::new();
    registry
        .register_evaluator("expire_events", state_evaluator())
        .unwrap();
    let generation = registry
        .register_rule(&db, RetentionRuleDescriptor::new("events", "expire_events"))
        .unwrap();

    // 1. Undersized explicit governor denies admission with zero deletes.
    let tight = make_test_governor(1024, 2, 2);
    let denied = registry.run(
        &mut db,
        RetentionRunRequest::new("events", generation, RetentionRunMode::Apply, &task)
            .with_governor(&tight),
    );
    assert!(denied.aborted);
    assert!(!denied.governor_admitted);
    assert_eq!(denied.deleted, 0);
    assert!(denied
        .reason_codes
        .contains(&RetentionReasonCode::AdmissionDenied));
    assert_eq!(count_rows(&mut db, "events"), 4);
    assert_eq!(tight.snapshot().active_background_tasks, 0);
    assert_eq!(tight.snapshot().active_cpu_slots, 0);
    assert_eq!(tight.snapshot().admitted_memory_bytes, 0);

    // 2. Saturated background slot denies admission without bypassing cap.
    let one_slot = make_test_governor(64 << 20, 1, 1);
    let held = one_slot
        .try_admit(RuntimeWorkRequest {
            priority: RuntimeWorkPriority::Background,
            kind: RuntimeWorkKind::Maintenance,
            cpu_slots: 1,
            memory_bytes: 64,
            retained_memory_bytes: 0,
            io_slots: 0,
            io_reservation_scope: RuntimeIoReservationScope::Task,
            result_bytes: 0,
            blocking: false,
            label: Some("blocker"),
        })
        .unwrap();
    let busy = registry.run(
        &mut db,
        RetentionRunRequest::new("events", generation, RetentionRunMode::Apply, &task)
            .with_governor(&one_slot),
    );
    assert!(busy.aborted);
    assert!(!busy.governor_admitted);
    assert!(busy
        .reason_codes
        .contains(&RetentionReasonCode::AdmissionDenied));
    assert_eq!(count_rows(&mut db, "events"), 4);
    drop(held);

    // 3. Healthy governor admits with label "table_retention" and releases on error.
    let saw_task = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let saw_task_clone = saw_task.clone();
    let gov_for_eval = one_slot.clone();
    registry
        .register_evaluator(
            "check_and_fail",
            Arc::new(move |_row: &RetentionCandidateRow| {
                if gov_for_eval
                    .active_background_tasks()
                    .iter()
                    .any(|t| t.label == "table_retention")
                {
                    saw_task_clone.store(true, Ordering::Relaxed);
                }
                Err("injected_eval_failure".into())
            }),
        )
        .unwrap();
    let gen_err = registry
        .replace_rule(
            &db,
            generation,
            RetentionRuleDescriptor::new("events", "check_and_fail"),
        )
        .unwrap();
    let failed = registry.run(
        &mut db,
        RetentionRunRequest::new("events", gen_err, RetentionRunMode::Apply, &task)
            .with_governor(&one_slot),
    );
    assert!(failed.aborted);
    assert!(failed.governor_admitted);
    assert!(saw_task.load(Ordering::Relaxed));
    assert_eq!(failed.deleted, 0);
    assert_eq!(one_slot.snapshot().active_background_tasks, 0);
    assert_eq!(one_slot.snapshot().active_cpu_slots, 0);
    assert_eq!(one_slot.snapshot().admitted_memory_bytes, 0);

    // 4. DB-configured governor is enforced automatically when request.governor is None.
    let db_tight = make_test_governor(512, 2, 2);
    db.set_runtime_governor(db_tight);
    let gen_ok = registry
        .replace_rule(
            &db,
            gen_err,
            RetentionRuleDescriptor::new("events", "expire_events"),
        )
        .unwrap();
    let db_denied = registry.run(
        &mut db,
        RetentionRunRequest::new("events", gen_ok, RetentionRunMode::Apply, &task),
    );
    assert!(db_denied.aborted);
    assert!(!db_denied.governor_admitted);
    assert!(db_denied
        .reason_codes
        .contains(&RetentionReasonCode::AdmissionDenied));
    assert_eq!(count_rows(&mut db, "events"), 4);

    // 5. Replacing DB governor with adequate capacity allows clean apply and release.
    let healthy = make_test_governor(64 << 20, 2, 2);
    db.set_runtime_governor(healthy.clone());
    let ok = registry.run(
        &mut db,
        RetentionRunRequest::new("events", gen_ok, RetentionRunMode::Apply, &task),
    );
    assert!(!ok.aborted);
    assert!(ok.governor_admitted);
    assert_eq!(ok.deleted, 2);
    assert_eq!(count_rows(&mut db, "events"), 2);
    assert_eq!(healthy.snapshot().active_background_tasks, 0);
    assert_eq!(healthy.snapshot().active_cpu_slots, 0);
    assert_eq!(healthy.snapshot().admitted_memory_bytes, 0);
}

#[test]
fn multi_table_batch_isolates_failures_and_rotates_fairly() {
    let mut db = Database::new();
    for tbl in ["a_fail", "b_ok", "c_ok"] {
        db.query_sql(&format!(
            "CREATE TABLE {tbl} (id BIGINT PRIMARY KEY, state TEXT)"
        ))
        .unwrap();
        db.query_sql(&format!(
            "INSERT INTO {tbl} (id, state) VALUES (1, 'expired'), (2, 'active')"
        ))
        .unwrap();
    }
    let mut registry = TableRetentionRegistry::new();
    registry
        .register_evaluator("expire", state_evaluator())
        .unwrap();
    registry
        .register_evaluator(
            "always_fail",
            Arc::new(|_: &RetentionCandidateRow| Err("table_a_failed".into())),
        )
        .unwrap();
    registry
        .register_rule(&db, RetentionRuleDescriptor::new("a_fail", "always_fail"))
        .unwrap();
    registry
        .register_rule(&db, RetentionRuleDescriptor::new("b_ok", "expire"))
        .unwrap();
    registry
        .register_rule(&db, RetentionRuleDescriptor::new("c_ok", "expire"))
        .unwrap();

    let task = RuntimeTaskContext::default();
    let batch = registry.run_all(
        &mut db,
        RetentionBatchRequest::new(RetentionRunMode::Apply, &task),
    );
    assert!(!batch.stopped_early);
    assert_eq!(batch.skipped_tables, 0);
    assert_eq!(batch.reports.len(), 3);
    assert_eq!(batch.total_aborted, 1);
    assert_eq!(batch.total_deleted, 2);
    assert_eq!(batch.physical_reclaimed_bytes, 0);
    assert_eq!(count_rows(&mut db, "a_fail"), 2);
    assert_eq!(count_rows(&mut db, "b_ok"), 1);
    assert_eq!(count_rows(&mut db, "c_ok"), 1);

    // Round-robin fairness with max_tables = 1 visits every table in rotation.
    let mut visited = Vec::new();
    for _ in 0..3 {
        let step = registry.run_all(
            &mut db,
            RetentionBatchRequest::new(RetentionRunMode::DryRun, &task).with_max_tables(1),
        );
        assert!(step.stopped_early);
        assert_eq!(step.skipped_tables, 2);
        assert_eq!(step.reports.len(), 1);
        visited.push(step.reports[0].table.clone());
    }
    assert_eq!(visited, vec!["a_fail", "b_ok", "c_ok"]);

    // Batch duration budget stops starting new tables without touching already-finished ones.
    let stopped = registry.run_all(
        &mut db,
        RetentionBatchRequest::new(RetentionRunMode::DryRun, &task)
            .with_batch_max_duration(Duration::ZERO),
    );
    assert!(stopped.stopped_early);
    assert_eq!(stopped.skipped_tables, 3);
    assert!(stopped.reports.is_empty());
}

#[test]
fn durable_branch_snapshot_checkpoint_retry_and_reopen_qualification() {
    use crate::{BranchCreateRequest, BranchSelector};

    let tmp = TempDir::new("hawdb-retention-slice2-lifecycle");
    let db_path = tmp.path().join("db");
    let task = RuntimeTaskContext::default();
    let mut registry = TableRetentionRegistry::new();
    registry
        .register_evaluator("expire_events", state_evaluator())
        .unwrap();
    registry
        .register_evaluator(
            "transient_err",
            Arc::new(|_: &RetentionCandidateRow| Err("transient".into())),
        )
        .unwrap();

    let (stale_gen, child_branch_id) = {
        let mut db = Database::open(&db_path).unwrap();
        db.query_sql("CREATE TABLE events (id BIGINT PRIMARY KEY, state TEXT, payload TEXT)")
            .unwrap();
        db.query_sql("INSERT INTO events (id, state, payload) VALUES (1, 'expired', 'a'), (2, 'active', 'b'), (3, 'expired', 'c')")
            .unwrap();
        db.checkpoint().unwrap();

        let main = db
            .describe_branch(BranchSelector::Name("main".into()))
            .unwrap();
        let current = db.current_branch().unwrap().unwrap();
        let child = db
            .create_branch(BranchCreateRequest {
                name: Some("retention_keep".into()),
                parent: BranchSelector::Id(main.id),
                expected_source_commit_epoch: current.commit_epoch,
                owner: None,
                idempotency_key: "retention-slice2-child".into(),
            })
            .unwrap();

        // Inject transient evaluator failure first -> 0 deletes, safe retry after replace.
        let gen1 = registry
            .register_rule(&db, RetentionRuleDescriptor::new("events", "transient_err"))
            .unwrap();
        let fail_report = registry.run(
            &mut db,
            RetentionRunRequest::new("events", gen1, RetentionRunMode::Apply, &task),
        );
        assert!(fail_report.aborted);
        assert_eq!(fail_report.deleted, 0);
        assert_eq!(count_rows(&mut db, "events"), 3);

        // Retry with healthy evaluator while an active read snapshot is pinned.
        let gen2 = registry
            .replace_rule(
                &db,
                gen1,
                RetentionRuleDescriptor::new("events", "expire_events"),
            )
            .unwrap();
        let reader = db.begin_read_transaction().unwrap();
        let ok_report = registry.run(
            &mut db,
            RetentionRunRequest::new("events", gen2, RetentionRunMode::Apply, &task),
        );
        assert!(!ok_report.aborted);
        assert_eq!(ok_report.deleted, 2);
        assert_eq!(ok_report.physical_reclaimed_bytes, 0);
        assert!(ok_report.active_reader_snapshots >= 1);

        // Active snapshot still observes all 3 pre-delete rows.
        let snap = reader
            .query_sql("SELECT COUNT(*) AS cnt FROM events")
            .unwrap();
        let snap_count = match snap.rows.iter().next().unwrap().values().next().unwrap() {
            Value::Int(n) => *n,
            other => panic!("expected Int, got {other:?}"),
        };
        assert_eq!(snap_count, 3);
        drop(reader);

        // Physical checkpoint after logical delete succeeds without disturbing branch root.
        db.checkpoint().unwrap();
        let child_after = db.describe_branch(BranchSelector::Id(child.id)).unwrap();
        assert_eq!(child_after.id, child.id);
        assert_eq!(count_rows(&mut db, "events"), 1);
        (gen2, child.id)
    };

    // Reopen: logical deletes persisted, durable branch intact, stale rule fails closed.
    let mut reopened = Database::open(&db_path).unwrap();
    assert_eq!(count_rows(&mut reopened, "events"), 1);
    let child_reopened = reopened
        .describe_branch(BranchSelector::Id(child_branch_id))
        .unwrap();
    assert_eq!(child_reopened.id, child_branch_id);

    let stale = registry.run(
        &mut reopened,
        RetentionRunRequest::new("events", stale_gen, RetentionRunMode::Apply, &task),
    );
    assert!(stale.aborted);
    assert_eq!(stale.deleted, 0);
    assert!(stale
        .reason_codes
        .contains(&RetentionReasonCode::DatabaseIdentityMismatch));

    // Re-registering fresh authority after reopen works cleanly.
    registry.remove_rule("events", stale_gen).unwrap();
    let fresh_gen = registry
        .register_rule(
            &reopened,
            RetentionRuleDescriptor::new("events", "expire_events"),
        )
        .unwrap();
    let fresh = registry.run(
        &mut reopened,
        RetentionRunRequest::new("events", fresh_gen, RetentionRunMode::Apply, &task),
    );
    assert!(!fresh.aborted);
    assert_eq!(fresh.scanned_rows, 1);
    assert_eq!(fresh.deleted, 0);
    assert_eq!(fresh.retained, 1);
}
