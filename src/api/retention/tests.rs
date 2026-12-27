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
