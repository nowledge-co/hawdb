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

use super::preparation::prepare_syntax_access_plan;
use super::*;
use crate::compile_relational_statement_sql;
use crate::physical_plan::planned_operator_cardinality_profiles;
use hawdb_core::Value;
use hawdb_optimizer::{
    estimate_relational_access_path_cost, estimate_relational_join_cost, RelationalJoinCardinality,
    RelationalJoinPlanningAttempt, RelationalJoinPlanningStrategy, RelationalJoinRightInput,
    RelationalJoinSelectivity, RelationalOperatorKind,
};
use hawdb_storage::relational::{RelationalMutationLimits, RelationalOverflowConfig};
use std::num::{NonZeroU64, NonZeroUsize};

mod aggregate_memory;
mod authoritative_nested_index;
mod bound_plan_and_pushdown;
mod columnar_aggregate;
mod compound_queries;
mod cross_join;
mod decimal;
mod distinct_output;
mod exact_count_planning;
mod having;
mod octet_length;
mod ordinary_aggregate;
mod projection_admission;
mod text_search_admission;

fn assert_intermediate_work_refusal(error: &HawDBError) {
    let HawDBError::ResourceBudgetExceeded(cause) = error else {
        panic!("aggregate lost its typed work refusal: {error}");
    };
    assert_eq!(cause.resource, hawdb_core::ResourceBudgetKind::WorkUnits);
    assert_eq!(cause.scope, hawdb_core::ResourceBudgetScope::Query);
    assert_eq!(cause.owner, "relational SQL");
    assert_eq!(
        cause.budget_option,
        hawdb_core::ResourceBudgetOption::MaxIntermediateRows
    );
    assert_eq!(cause.budget, 1);
    assert!(cause.used.saturating_add(cause.requested) > cause.budget);
}

fn assert_blocking_memory_refusal(error: &HawDBError, owner: &str) {
    let HawDBError::ResourceBudgetExceeded(cause) = error else {
        panic!("blocking operator lost its typed memory refusal: {error}");
    };
    assert_eq!(cause.resource, hawdb_core::ResourceBudgetKind::MemoryBytes);
    assert_eq!(cause.scope, hawdb_core::ResourceBudgetScope::Operator);
    assert_eq!(cause.owner, owner);
    assert_eq!(
        cause.memory_class,
        Some(hawdb_core::MemoryClass::BlockingState)
    );
    assert_eq!(cause.budget, 1);
    assert_eq!(cause.used, 0);
    assert!(cause.requested > cause.budget);
    assert_eq!(
        cause.budget_option,
        hawdb_core::ResourceBudgetOption::OperatorMemoryTrackerWithAccountBudgetBytes
    );
}

#[test]
fn candidate_work_has_an_independent_budget_and_checkpoint() {
    let limits = RelationalQueryLimits {
        max_output_rows: 1,
        max_output_payload_bytes: 1,
        max_intermediate_rows: 1,
        max_candidate_work: 1,
        hydration: RelationalHydrationBudget::default(),
        index_read: hawdb_storage::relational::RelationalIndexReadLimits::default(),
        row_read: hawdb_storage::relational::RelationalRowPageSnapshotReadLimits::default(),
    };
    let cancellation = hawdb_core::RuntimeCancellationToken::new();
    let task_context = hawdb_core::RuntimeTaskContext::without_deadline(cancellation.clone());
    let mut pipeline =
        RelationalPipelineState::new(Some(&task_context), limits, NonZeroUsize::MIN, Vec::new());

    pipeline
        .account_candidate_work()
        .expect("first candidate fits");
    let error = pipeline
        .account_candidate_work()
        .expect_err("second candidate exceeds its separate budget");
    assert!(error.to_string().contains("max_candidate_work 1"));
    assert!(matches!(&error, HawDBError::ResourceBudgetExceeded(cause)
        if cause.resource == hawdb_core::ResourceBudgetKind::WorkUnits
            && cause.budget_option == hawdb_core::ResourceBudgetOption::MaxCandidateWork
            && cause.used == 1 && cause.requested == 1 && cause.budget == 1));

    let mut rows = 1;
    let error = account_intermediate(&mut rows, 1, 1).unwrap_err();
    assert!(matches!(&error, HawDBError::ResourceBudgetExceeded(cause)
        if cause.resource == hawdb_core::ResourceBudgetKind::WorkUnits
            && cause.budget_option == hawdb_core::ResourceBudgetOption::MaxIntermediateRows
            && cause.used == 1 && cause.requested == 1 && cause.budget == 1));

    let mut cancellable = RelationalPipelineState::new(
        Some(&task_context),
        RelationalQueryLimits {
            max_candidate_work: 2,
            ..limits
        },
        NonZeroUsize::MIN,
        Vec::new(),
    );
    cancellation.cancel();
    let error = cancellable
        .account_candidate_work()
        .expect_err("candidate work must reach a runtime checkpoint");
    assert!(error
        .to_string()
        .contains("runtime task stopped: cancelled"));
}

fn batched_index_join_state() -> RelationalState {
    let mut state = RelationalState::default();
    for sql in [
            "CREATE TABLE batch_outer (id TEXT PRIMARY KEY, join_key TEXT)",
            "CREATE TABLE batch_inner (id TEXT PRIMARY KEY, join_key TEXT NOT NULL, value TEXT NOT NULL)",
            "CREATE INDEX idx_batch_inner_join_key ON batch_inner (join_key)",
            "INSERT INTO batch_outer (id, join_key) VALUES ('outer-1', 'shared'), ('outer-2', 'shared'), ('outer-3', 'solo'), ('outer-4', NULL)",
            "INSERT INTO batch_inner (id, join_key, value) VALUES ('inner-1', 'shared', 'first'), ('inner-2', 'shared', 'second'), ('inner-3', 'solo', 'only')",
        ] {
            let transaction = compile_relational_statement_sql(sql, &[], &state)
                .unwrap_or_else(|error| panic!("failed to compile SQL '{sql}': {error}"));
            state = state
                .stage_transaction(
                    transaction,
                    RelationalMutationLimits::default(),
                    RelationalOverflowConfig::default(),
                )
                .unwrap_or_else(|error| panic!("failed to apply SQL '{sql}': {error}"));
        }
    state
}

fn batched_index_join_limits() -> RelationalQueryLimits {
    RelationalQueryLimits {
        max_output_rows: 16,
        max_output_payload_bytes: 64 * 1024,
        max_intermediate_rows: 128,
        max_candidate_work: 128,
        hydration: RelationalHydrationBudget::default(),
        index_read: hawdb_storage::relational::RelationalIndexReadLimits::default(),
        row_read: hawdb_storage::relational::RelationalRowPageSnapshotReadLimits::default(),
    }
}

fn prepare_batched_index_join(state: &RelationalState) -> PreparedRelationalSelect {
    let prepared_sql = hawdb_sql::prepare_postgres_sql(
        "SELECT o.id AS outer_id, i.id AS inner_id \
             FROM batch_outer AS o \
             LEFT JOIN batch_inner AS i \
             ON i.join_key = o.join_key AND o.id <> 'outer-2'",
    )
    .expect("valid batched index join SELECT");
    let SqlStatement::Select(select) = prepared_sql.statement else {
        panic!("expected SELECT statement");
    };
    prepare_relational_select(
        select,
        &[],
        state,
        RelationalQueryReadModes::new(
            RelationalIndexReadMode::<crate::RelationalMaterializedReader>::Materialized,
            RelationalRowReadMode::<crate::RelationalMaterializedReader>::CanonicalMemory,
        ),
        batched_index_join_limits(),
        RelationalJoinPlanningContext::default(),
        RelationalSqlStageTimings::default(),
    )
    .expect("prepare batched index join")
}

fn merge_join_state() -> RelationalState {
    let mut state = RelationalState::default();
    for sql in [
            "CREATE TABLE merge_left (id TEXT PRIMARY KEY, tenant TEXT NOT NULL, join_key TEXT NOT NULL)",
            "CREATE TABLE merge_right (id TEXT PRIMARY KEY, join_key TEXT NOT NULL, value TEXT NOT NULL)",
            "CREATE INDEX idx_merge_left_tenant_key ON merge_left (tenant, join_key)",
            "CREATE INDEX idx_merge_right_key ON merge_right (join_key)",
            "INSERT INTO merge_left (id, tenant, join_key) VALUES ('left-b', 'tenant-1', 'b'), ('left-a', 'tenant-1', 'a'), ('left-other', 'tenant-2', 'a')",
            "INSERT INTO merge_right (id, join_key, value) VALUES ('right-a', 'a', 'first'), ('right-b-1', 'b', 'second'), ('right-b-2', 'b', 'third')",
        ] {
            let transaction = compile_relational_statement_sql(sql, &[], &state)
                .unwrap_or_else(|error| panic!("failed to compile SQL '{sql}': {error}"));
            state = state
                .stage_transaction(
                    transaction,
                    RelationalMutationLimits::default(),
                    RelationalOverflowConfig::default(),
                )
                .unwrap_or_else(|error| panic!("failed to apply SQL '{sql}': {error}"));
        }
    state
}

fn prepare_merge_join(state: &RelationalState) -> PreparedRelationalSelect {
    prepare_merge_join_with_index_read_mode(
        state,
        RelationalIndexReadMode::<crate::RelationalMaterializedReader>::Materialized,
    )
}

fn prepare_merge_join_with_index_read_mode(
    state: &RelationalState,
    index_read_mode: RelationalIndexReadMode<'_, crate::RelationalMaterializedReader>,
) -> PreparedRelationalSelect {
    let prepared_sql = hawdb_sql::prepare_postgres_sql(
        "SELECT l.id AS left_id, r.id AS right_id \
             FROM merge_left AS l \
             INNER JOIN merge_right AS r ON r.join_key = l.join_key \
             WHERE l.tenant = 'tenant-1'",
    )
    .expect("valid merge join SELECT");
    let SqlStatement::Select(select) = prepared_sql.statement else {
        panic!("expected SELECT statement");
    };
    prepare_relational_select(
        select,
        &[],
        state,
        RelationalQueryReadModes::new(
            index_read_mode,
            RelationalRowReadMode::<crate::RelationalMaterializedReader>::CanonicalMemory,
        ),
        batched_index_join_limits(),
        RelationalJoinPlanningContext::new(
            RelationalJoinEnumerationConfig::default(),
            RelationalJoinPlanningDirective::SyntaxOrder,
        ),
        RelationalSqlStageTimings::default(),
    )
    .expect("prepare merge join")
}

fn hash_join_state() -> RelationalState {
    let mut state = RelationalState::default();
    for sql in [
            "CREATE TABLE hash_left (id TEXT PRIMARY KEY, tenant TEXT NOT NULL, join_key TEXT, tag TEXT NOT NULL)",
            "CREATE TABLE hash_right (id TEXT PRIMARY KEY, join_key TEXT, tag TEXT NOT NULL, value TEXT NOT NULL)",
            "CREATE INDEX idx_hash_left_tenant ON hash_left (tenant)",
            "INSERT INTO hash_left (id, tenant, join_key, tag) VALUES ('left-b', 'tenant-1', 'b', 'gold'), ('left-a', 'tenant-1', 'a', 'silver'), ('left-null', 'tenant-1', NULL, 'silver'), ('left-other', 'tenant-2', 'a', 'silver')",
            "INSERT INTO hash_right (id, join_key, tag, value) VALUES ('right-a', 'a', 'silver', 'keep'), ('right-b-1', 'b', 'gold', 'keep'), ('right-b-2', 'b', 'gold', 'keep'), ('right-b-skip', 'b', 'gold', 'skip'), ('right-null', NULL, 'silver', 'keep')",
        ] {
            let transaction = compile_relational_statement_sql(sql, &[], &state)
                .unwrap_or_else(|error| panic!("failed to compile SQL '{sql}': {error}"));
            state = state
                .stage_transaction(
                    transaction,
                    RelationalMutationLimits::default(),
                    RelationalOverflowConfig::default(),
                )
                .unwrap_or_else(|error| panic!("failed to apply SQL '{sql}': {error}"));
        }
    // Keep this execution-algorithm fixture selective under descriptor costing.
    for i in 0..16 {
        let sql = format!("INSERT INTO hash_left (id, tenant, join_key, tag) VALUES ('unused-{i}', 'other-tenant-{i}', 'unused-{i}', 'unused')");
        let transaction = compile_relational_statement_sql(&sql, &[], &state).unwrap();
        state = state
            .stage_transaction(transaction, Default::default(), Default::default())
            .unwrap();
    }
    state
}

fn prepare_hash_join(state: &RelationalState) -> PreparedRelationalSelect {
    let prepared_sql = hawdb_sql::prepare_postgres_sql(
        "SELECT l.id AS left_id, r.id AS right_id \
             FROM hash_left AS l \
             INNER JOIN hash_right AS r \
             ON r.join_key = l.join_key AND r.tag = l.tag AND r.value = 'keep' \
             WHERE l.tenant = 'tenant-1'",
    )
    .expect("valid hash join SELECT");
    let SqlStatement::Select(select) = prepared_sql.statement else {
        panic!("expected SELECT statement");
    };
    prepare_relational_select(
        select,
        &[],
        state,
        RelationalQueryReadModes::new(
            RelationalIndexReadMode::<crate::RelationalMaterializedReader>::Materialized,
            RelationalRowReadMode::<crate::RelationalMaterializedReader>::CanonicalMemory,
        ),
        batched_index_join_limits(),
        RelationalJoinPlanningContext::default(),
        RelationalSqlStageTimings::default(),
    )
    .expect("prepare hash join")
}

fn prepare_hash_left_join(state: &RelationalState) -> PreparedRelationalSelect {
    let prepared_sql = hawdb_sql::prepare_postgres_sql(
        "SELECT l.id AS left_id, r.id AS right_id \
             FROM hash_left AS l \
             LEFT JOIN hash_right AS r \
             ON r.join_key = l.join_key AND r.tag = l.tag AND r.value = 'keep' \
             WHERE l.tenant = 'tenant-1'",
    )
    .expect("valid hash left join SELECT");
    let SqlStatement::Select(select) = prepared_sql.statement else {
        panic!("expected SELECT statement");
    };
    prepare_relational_select(
        select,
        &[],
        state,
        RelationalQueryReadModes::new(
            RelationalIndexReadMode::<crate::RelationalMaterializedReader>::Materialized,
            RelationalRowReadMode::<crate::RelationalMaterializedReader>::CanonicalMemory,
        ),
        batched_index_join_limits(),
        RelationalJoinPlanningContext::default(),
        RelationalSqlStageTimings::default(),
    )
    .expect("prepare hash left join")
}

fn prepare_hash_left_join_with_rejected_residual(
    state: &RelationalState,
) -> PreparedRelationalSelect {
    let prepared_sql = hawdb_sql::prepare_postgres_sql(
        "SELECT l.id AS left_id, r.id AS right_id \
             FROM hash_left AS l \
             LEFT JOIN hash_right AS r \
             ON r.join_key = l.join_key AND r.tag = l.tag AND r.value = 'never' \
             WHERE l.tenant = 'tenant-1'",
    )
    .expect("valid residual-rejecting hash left join SELECT");
    let SqlStatement::Select(select) = prepared_sql.statement else {
        panic!("expected SELECT statement");
    };
    prepare_relational_select(
        select,
        &[],
        state,
        RelationalQueryReadModes::new(
            RelationalIndexReadMode::<crate::RelationalMaterializedReader>::Materialized,
            RelationalRowReadMode::<crate::RelationalMaterializedReader>::CanonicalMemory,
        ),
        batched_index_join_limits(),
        RelationalJoinPlanningContext::default(),
        RelationalSqlStageTimings::default(),
    )
    .expect("prepare residual-rejecting hash left join")
}

fn constrained_hash_join_memory() -> hawdb_executor::ExecutionMemoryConfig {
    hawdb_executor::ExecutionMemoryConfig {
        // Account for the live table, replay record, run metadata, and the
        // executor's real 8 KiB buffered spill I/O at the same time.
        blocking_operator_bytes: NonZeroUsize::new(128 * 1024).expect("non-zero blocking budget"),
        max_spill_bytes: NonZeroU64::new(4 * 1024 * 1024).expect("non-zero spill budget"),
        max_spill_runs: NonZeroUsize::new(16).expect("non-zero spill run budget"),
        min_spill_free_bytes: NonZeroU64::MIN,
        spill_directory: std::env::temp_dir().join(format!(
            "hawdb-hash-join-spill-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .expect("system clock")
                .as_nanos()
        )),
        ..hawdb_executor::ExecutionMemoryConfig::default()
    }
}

fn extend_hash_join_hot_build(mut state: RelationalState, rows: usize) -> RelationalState {
    for i in 0..rows {
        let sql = format!(
            "INSERT INTO hash_right (id, join_key, tag, value) VALUES ('right-fill-{i}', 'b', 'gold', 'skip')"
        );
        let transaction = compile_relational_statement_sql(&sql, &[], &state)
            .expect("compile hot hash-join build row");
        state = state
            .stage_transaction(
                transaction,
                RelationalMutationLimits::default(),
                RelationalOverflowConfig::default(),
            )
            .expect("apply hot hash-join build row");
    }
    state
}

#[test]
fn relational_ledger_uses_admitted_memory_with_configured_fallback() {
    let state = RelationalState::default();
    let memory = hawdb_executor::ExecutionMemoryConfig::default();
    let descriptor = PreparedRelationalExecutionDescriptor {
        mode: PreparedRelationalExecutionMode::StreamingProjection,
        memory_shape: RelationalExecutionMemoryShape {
            pipeline_batch_count: 1,
            blocking_operator_count: 0,
        },
    };
    let admitted_bytes = 32 * 1024 * 1024;
    let task_context = hawdb_core::RuntimeTaskContext::default().with_memory_reservation(
        hawdb_core::RuntimeMemoryReservation::new(admitted_bytes, 1024),
    );
    let read_modes = RelationalQueryReadModes::new(
        RelationalIndexReadMode::<crate::RelationalMaterializedReader>::Materialized,
        RelationalRowReadMode::<crate::RelationalMaterializedReader>::CanonicalMemory,
    );

    let governed = descriptor
        .admit(
            &state,
            read_modes,
            RelationalQueryResourceContext::new(
                RelationalJoinEnumerationConfig::default(),
                batched_index_join_limits(),
                &memory,
                Some(&task_context),
            ),
        )
        .unwrap();
    let ungoverned = descriptor
        .admit(
            &state,
            read_modes,
            RelationalQueryResourceContext::new(
                RelationalJoinEnumerationConfig::default(),
                batched_index_join_limits(),
                &memory,
                None,
            ),
        )
        .unwrap();

    assert_eq!(
        governed.memory_ledger.snapshot().budget_bytes,
        usize::try_from(admitted_bytes).unwrap()
    );
    assert_eq!(
        ungoverned.memory_ledger.snapshot().budget_bytes,
        memory.query_memory_bytes.get()
    );

    let undersized_context = hawdb_core::RuntimeTaskContext::default()
        .with_memory_reservation(hawdb_core::RuntimeMemoryReservation::new(1, 1));
    let error = descriptor
        .admit(
            &state,
            read_modes,
            RelationalQueryResourceContext::new(
                RelationalJoinEnumerationConfig::default(),
                batched_index_join_limits(),
                &memory,
                Some(&undersized_context),
            ),
        )
        .err()
        .expect("undersized runtime admission must fail closed");
    assert!(
        error.to_string().contains("exceeding query_memory_bytes 1"),
        "{error}"
    );
}

#[test]
fn prepared_index_join_uses_batched_physical_operator_and_profile() {
    let state = batched_index_join_state();
    let prepared = prepare_batched_index_join(&state);
    let RelationalPhysicalJoinNode::Join { algorithm, .. } = &prepared
        .access_plan
        .physical_join_plan()
        .expect("physical join plan")
        .root
    else {
        panic!("expected physical join root");
    };
    assert_eq!(*algorithm, RelationalPhysicalJoinAlgorithm::BatchedIndex);
    let profiles =
        planned_operator_cardinality_profiles(&prepared).expect("physical operator profiles");
    assert_eq!(
        profiles[1].operator,
        RelationalOperatorKind::BatchedIndexNestedLoopLeftJoin
    );
}

#[test]
fn batched_index_join_preserves_duplicate_probe_keys_and_left_join_nulls() {
    let state = batched_index_join_state();
    let prepared = prepare_batched_index_join(&state);
    let memory = hawdb_executor::ExecutionMemoryConfig::default();
    let execution = prepared
        .execution
        .admit(
            &state,
            RelationalQueryReadModes::new(
                RelationalIndexReadMode::<crate::RelationalMaterializedReader>::Materialized,
                RelationalRowReadMode::<crate::RelationalMaterializedReader>::CanonicalMemory,
            ),
            RelationalQueryResourceContext::new(
                RelationalJoinEnumerationConfig::default(),
                batched_index_join_limits(),
                &memory,
                None,
            ),
        )
        .expect("admit batched index join");
    let output = execute_select(&prepared, &[], execution).expect("execute batched index join");

    assert_eq!(output.rows.len(), 5);
    assert_eq!(
        output.rows[0]["outer_id"],
        Value::String("outer-1".to_string())
    );
    assert_eq!(
        output.rows[0]["inner_id"],
        Value::String("inner-1".to_string())
    );
    assert_eq!(
        output.rows[1]["outer_id"],
        Value::String("outer-1".to_string())
    );
    assert_eq!(
        output.rows[1]["inner_id"],
        Value::String("inner-2".to_string())
    );
    assert_eq!(
        output.rows[2]["outer_id"],
        Value::String("outer-2".to_string())
    );
    assert_eq!(output.rows[2]["inner_id"], Value::Null);
    assert_eq!(
        output.rows[3]["outer_id"],
        Value::String("outer-3".to_string())
    );
    assert_eq!(
        output.rows[3]["inner_id"],
        Value::String("inner-3".to_string())
    );
    assert_eq!(
        output.rows[4]["outer_id"],
        Value::String("outer-4".to_string())
    );
    assert_eq!(output.rows[4]["inner_id"], Value::Null);
    assert_eq!(
        output.operator_cardinality_profiles[1].operator,
        RelationalOperatorKind::BatchedIndexNestedLoopLeftJoin
    );
    assert_eq!(output.operator_cardinality_profiles[1].actual_rows, Some(5));
}

#[test]
fn batched_index_join_rejects_an_input_row_larger_than_its_batch_budget() {
    let state = batched_index_join_state();
    let prepared = prepare_batched_index_join(&state);
    let memory = hawdb_executor::ExecutionMemoryConfig {
        batch_payload_bytes: NonZeroUsize::new(1).expect("non-zero batch budget"),
        ..hawdb_executor::ExecutionMemoryConfig::default()
    };
    let execution = prepared
        .execution
        .admit(
            &state,
            RelationalQueryReadModes::new(
                RelationalIndexReadMode::<crate::RelationalMaterializedReader>::Materialized,
                RelationalRowReadMode::<crate::RelationalMaterializedReader>::CanonicalMemory,
            ),
            RelationalQueryResourceContext::new(
                RelationalJoinEnumerationConfig::default(),
                batched_index_join_limits(),
                &memory,
                None,
            ),
        )
        .expect("admit constrained batched index join");
    let error = execute_select(&prepared, &[], execution)
        .expect_err("batched index join must enforce its batch budget");
    assert!(error
        .to_string()
        .contains("RelationalBatchedIndexJoin input row exceeds batch_payload_bytes 1"));
}

#[test]
fn prepared_index_ordered_join_uses_merge_operator_and_profile() {
    let state = merge_join_state();
    let prepared = prepare_merge_join(&state);
    let RelationalPhysicalJoinNode::Join {
        algorithm,
        equi_join_keys,
        ..
    } = &prepared
        .access_plan
        .physical_join_plan()
        .expect("physical join plan")
        .root
    else {
        panic!("expected physical join root");
    };
    assert_eq!(*algorithm, RelationalPhysicalJoinAlgorithm::Merge);
    assert_eq!(
        equi_join_keys
            .as_ref()
            .expect("merge key contract")
            .columns
            .iter()
            .map(|(right, left)| (right.as_str(), left.name.as_str()))
            .collect::<Vec<_>>(),
        [("join_key", "join_key")]
    );
    let profiles =
        planned_operator_cardinality_profiles(&prepared).expect("physical operator profiles");
    assert_eq!(profiles[1].operator, RelationalOperatorKind::MergeJoin);
}

#[test]
fn transaction_workspace_join_keeps_the_batched_index_probe_plan() {
    let state = merge_join_state();
    let prepared = prepare_merge_join_with_index_read_mode(
        &state,
        RelationalIndexReadMode::<crate::RelationalMaterializedReader>::TransactionWorkspace,
    );
    let RelationalPhysicalJoinNode::Join { algorithm, .. } = &prepared
        .access_plan
        .physical_join_plan()
        .expect("physical join plan")
        .root
    else {
        panic!("expected physical join root");
    };
    assert_eq!(*algorithm, RelationalPhysicalJoinAlgorithm::BatchedIndex);
}

#[test]
fn merge_join_reuses_right_key_groups_and_preserves_left_index_order() {
    let state = merge_join_state();
    let prepared = prepare_merge_join(&state);
    let memory = hawdb_executor::ExecutionMemoryConfig::default();
    let execution = prepared
        .execution
        .admit(
            &state,
            RelationalQueryReadModes::new(
                RelationalIndexReadMode::<crate::RelationalMaterializedReader>::Materialized,
                RelationalRowReadMode::<crate::RelationalMaterializedReader>::CanonicalMemory,
            ),
            RelationalQueryResourceContext::new(
                RelationalJoinEnumerationConfig::default(),
                batched_index_join_limits(),
                &memory,
                None,
            ),
        )
        .expect("admit merge join");
    let output = execute_select(&prepared, &[], execution).expect("execute merge join");

    assert_eq!(output.rows.len(), 3);
    assert_eq!(
        output.rows[0]["left_id"],
        Value::String("left-a".to_string())
    );
    assert_eq!(
        output.rows[0]["right_id"],
        Value::String("right-a".to_string())
    );
    assert_eq!(
        output.rows[1]["left_id"],
        Value::String("left-b".to_string())
    );
    assert_eq!(
        output.rows[1]["right_id"],
        Value::String("right-b-1".to_string())
    );
    assert_eq!(
        output.rows[2]["left_id"],
        Value::String("left-b".to_string())
    );
    assert_eq!(
        output.rows[2]["right_id"],
        Value::String("right-b-2".to_string())
    );
    assert_eq!(
        output.operator_cardinality_profiles[1].operator,
        RelationalOperatorKind::MergeJoin
    );
    assert_eq!(output.operator_cardinality_profiles[1].actual_rows, Some(3));
    assert!(output
        .blocking_operator_memory_reports
        .iter()
        .any(|report| report.operator == "RelationalMergeJoinRightInput"));
}

#[test]
fn merge_join_rejects_right_input_that_exceeds_its_blocking_budget() {
    let state = merge_join_state();
    let prepared = prepare_merge_join(&state);
    let memory = hawdb_executor::ExecutionMemoryConfig {
        blocking_operator_bytes: NonZeroUsize::new(1).expect("non-zero blocking budget"),
        ..hawdb_executor::ExecutionMemoryConfig::default()
    };
    let execution = prepared
        .execution
        .admit(
            &state,
            RelationalQueryReadModes::new(
                RelationalIndexReadMode::<crate::RelationalMaterializedReader>::Materialized,
                RelationalRowReadMode::<crate::RelationalMaterializedReader>::CanonicalMemory,
            ),
            RelationalQueryResourceContext::new(
                RelationalJoinEnumerationConfig::default(),
                batched_index_join_limits(),
                &memory,
                None,
            ),
        )
        .expect("admit constrained merge join");
    let error = execute_select(&prepared, &[], execution)
        .expect_err("merge join must enforce its blocking budget");
    assert!(error
        .to_string()
        .contains("RelationalMergeJoinRightInput state exceeds blocking_operator_bytes 1"));
}

#[test]
fn prepared_full_scan_equi_join_uses_hash_operator_and_profile() {
    let state = hash_join_state();
    let prepared = prepare_hash_join(&state);
    let RelationalPhysicalJoinNode::Join {
        algorithm,
        equi_join_keys,
        ..
    } = &prepared
        .access_plan
        .physical_join_plan()
        .expect("physical join plan")
        .root
    else {
        panic!("expected physical join root");
    };
    assert_eq!(*algorithm, RelationalPhysicalJoinAlgorithm::Hash);
    assert_eq!(
        equi_join_keys
            .as_ref()
            .expect("hash key contract")
            .columns
            .iter()
            .map(|(right, left)| (right.as_str(), left.name.as_str()))
            .collect::<Vec<_>>(),
        [("join_key", "join_key"), ("tag", "tag")]
    );
    let profiles =
        planned_operator_cardinality_profiles(&prepared).expect("physical operator profiles");
    assert_eq!(profiles[1].operator, RelationalOperatorKind::HashJoin);
    assert_eq!(
        profiles[1].access_path.kind,
        RelationalAccessPathKind::FullScan
    );
}

#[test]
fn hash_join_preserves_duplicate_build_rows_and_evaluates_full_on_predicates() {
    let state = hash_join_state();
    let prepared = prepare_hash_join(&state);
    let memory = hawdb_executor::ExecutionMemoryConfig::default();
    let execution = prepared
        .execution
        .admit(
            &state,
            RelationalQueryReadModes::new(
                RelationalIndexReadMode::<crate::RelationalMaterializedReader>::Materialized,
                RelationalRowReadMode::<crate::RelationalMaterializedReader>::CanonicalMemory,
            ),
            RelationalQueryResourceContext::new(
                RelationalJoinEnumerationConfig::default(),
                batched_index_join_limits(),
                &memory,
                None,
            ),
        )
        .expect("admit hash join");
    let output = execute_select(&prepared, &[], execution).expect("execute hash join");

    assert_eq!(output.rows.len(), 3);
    assert_eq!(
        output.rows[0]["left_id"],
        Value::String("left-a".to_string())
    );
    assert_eq!(
        output.rows[0]["right_id"],
        Value::String("right-a".to_string())
    );
    assert_eq!(
        output.rows[1]["left_id"],
        Value::String("left-b".to_string())
    );
    assert_eq!(
        output.rows[1]["right_id"],
        Value::String("right-b-1".to_string())
    );
    assert_eq!(
        output.rows[2]["right_id"],
        Value::String("right-b-2".to_string())
    );
    assert_eq!(
        output.operator_cardinality_profiles[1].operator,
        RelationalOperatorKind::HashJoin
    );
    assert_eq!(output.operator_cardinality_profiles[1].actual_rows, Some(3));
    assert!(output
        .blocking_operator_memory_reports
        .iter()
        .any(|report| {
            report.operator == "RelationalHashJoin"
                && report.candidate_rows >= 3
                && report.replay_rows == 0
        }));
}

#[test]
fn hash_join_spills_and_falls_back_for_a_hot_partition() {
    let state = extend_hash_join_hot_build(hash_join_state(), 512);
    let prepared = prepare_hash_join(&state);
    let memory = constrained_hash_join_memory();
    let limits = RelationalQueryLimits {
        max_intermediate_rows: 16 * 1024,
        max_candidate_work: 16 * 1024,
        ..batched_index_join_limits()
    };
    let execution = prepared
        .execution
        .admit(
            &state,
            RelationalQueryReadModes::new(
                RelationalIndexReadMode::<crate::RelationalMaterializedReader>::Materialized,
                RelationalRowReadMode::<crate::RelationalMaterializedReader>::CanonicalMemory,
            ),
            RelationalQueryResourceContext::new(
                RelationalJoinEnumerationConfig::default(),
                limits,
                &memory,
                None,
            ),
        )
        .expect("admit constrained hash join");
    let output = execute_select(&prepared, &[], execution).expect("spill-backed hash join");
    let mut rows = output
        .rows
        .iter()
        .map(|row| (row["left_id"].clone(), row["right_id"].clone()))
        .collect::<Vec<_>>();
    rows.sort();
    assert_eq!(
        rows,
        vec![
            (
                Value::String("left-a".to_string()),
                Value::String("right-a".to_string()),
            ),
            (
                Value::String("left-b".to_string()),
                Value::String("right-b-1".to_string()),
            ),
            (
                Value::String("left-b".to_string()),
                Value::String("right-b-2".to_string()),
            ),
        ]
    );
    assert!(output
        .blocking_operator_memory_reports
        .iter()
        .any(|report| {
            report.operator == "RelationalHashJoin"
                && report.spilled_rows > 0
                && report.spill_run_count > 0
                && report.candidate_rows > 0
                && report.replay_rows > 0
        }));
    std::fs::remove_dir_all(&memory.spill_directory).expect("remove hash join spill fixture");
}

#[test]
fn hash_join_rejects_spill_when_state_is_not_admitted() {
    let state = hash_join_state();
    let prepared = prepare_hash_join(&state);
    let mut memory = constrained_hash_join_memory();
    memory.blocking_operator_bytes = NonZeroUsize::new(512).expect("non-zero under-budget");
    let execution = prepared
        .execution
        .admit(
            &state,
            RelationalQueryReadModes::new(
                RelationalIndexReadMode::<crate::RelationalMaterializedReader>::Materialized,
                RelationalRowReadMode::<crate::RelationalMaterializedReader>::CanonicalMemory,
            ),
            RelationalQueryResourceContext::new(
                RelationalJoinEnumerationConfig::default(),
                batched_index_join_limits(),
                &memory,
                None,
            ),
        )
        .expect("admit under-budget hash join");
    let error = execute_select(&prepared, &[], execution)
        .expect_err("spill state must be admitted before writing a run");
    let message = error.to_string();
    assert!(
        message.contains("RelationalHashJoin (blocking_state)")
            && message.contains("would use")
            && message.contains("budget"),
        "expected a blocking-state admission failure, got: {message}"
    );
    let _ = std::fs::remove_dir_all(&memory.spill_directory);
}

#[test]
fn hash_left_join_null_extends_unmatched_and_null_keys() {
    let state = hash_join_state();
    let prepared = prepare_hash_left_join(&state);
    let RelationalPhysicalJoinNode::Join {
        algorithm, kind, ..
    } = &prepared
        .access_plan
        .physical_join_plan()
        .expect("physical join plan")
        .root
    else {
        panic!("expected physical join root");
    };
    assert_eq!(*algorithm, RelationalPhysicalJoinAlgorithm::Hash);
    assert_eq!(*kind, SqlJoinKind::Left);

    let memory = hawdb_executor::ExecutionMemoryConfig::default();
    let execution = prepared
        .execution
        .admit(
            &state,
            RelationalQueryReadModes::new(
                RelationalIndexReadMode::<crate::RelationalMaterializedReader>::Materialized,
                RelationalRowReadMode::<crate::RelationalMaterializedReader>::CanonicalMemory,
            ),
            RelationalQueryResourceContext::new(
                RelationalJoinEnumerationConfig::default(),
                batched_index_join_limits(),
                &memory,
                None,
            ),
        )
        .expect("admit hash left join");
    let output = execute_select(&prepared, &[], execution).expect("execute hash left join");
    let mut rows = output
        .rows
        .iter()
        .map(|row| (row["left_id"].clone(), row["right_id"].clone()))
        .collect::<Vec<_>>();
    rows.sort();
    assert_eq!(
        rows,
        vec![
            (
                Value::String("left-a".to_string()),
                Value::String("right-a".to_string()),
            ),
            (
                Value::String("left-b".to_string()),
                Value::String("right-b-1".to_string()),
            ),
            (
                Value::String("left-b".to_string()),
                Value::String("right-b-2".to_string()),
            ),
            (Value::String("left-null".to_string()), Value::Null),
        ]
    );
    assert_eq!(
        output.operator_cardinality_profiles[1].operator,
        RelationalOperatorKind::HashJoin
    );
}

#[test]
fn hash_left_join_defers_unmatched_rows_across_hot_build_chunks() {
    let state = extend_hash_join_hot_build(hash_join_state(), 512);
    let prepared = prepare_hash_left_join_with_rejected_residual(&state);
    let memory = constrained_hash_join_memory();
    let limits = RelationalQueryLimits {
        max_intermediate_rows: 16 * 1024,
        max_candidate_work: 16 * 1024,
        ..batched_index_join_limits()
    };
    let execution = prepared
        .execution
        .admit(
            &state,
            RelationalQueryReadModes::new(
                RelationalIndexReadMode::<crate::RelationalMaterializedReader>::Materialized,
                RelationalRowReadMode::<crate::RelationalMaterializedReader>::CanonicalMemory,
            ),
            RelationalQueryResourceContext::new(
                RelationalJoinEnumerationConfig::default(),
                limits,
                &memory,
                None,
            ),
        )
        .expect("admit residual-rejecting spill-backed hash left join");
    let output = execute_select(&prepared, &[], execution)
        .expect("execute residual-rejecting spill-backed hash left join");
    let mut rows = output
        .rows
        .iter()
        .map(|row| (row["left_id"].clone(), row["right_id"].clone()))
        .collect::<Vec<_>>();
    rows.sort();
    assert_eq!(
        rows,
        vec![
            (Value::String("left-a".to_string()), Value::Null),
            (Value::String("left-b".to_string()), Value::Null),
            (Value::String("left-null".to_string()), Value::Null),
        ]
    );
    assert!(output
        .blocking_operator_memory_reports
        .iter()
        .any(|report| {
            report.operator == "RelationalHashJoin"
                && report.spilled_rows > 0
                && report.replay_rows > 0
                && report.candidate_rows > 512
        }));
    std::fs::remove_dir_all(&memory.spill_directory)
        .expect("remove residual-rejecting hash join spill fixture");
}

#[test]
fn hash_join_observes_cancellation_after_admission() {
    let state = hash_join_state();
    let prepared = prepare_hash_join(&state);
    let memory = hawdb_executor::ExecutionMemoryConfig {
        batch_rows: NonZeroUsize::MIN,
        ..hawdb_executor::ExecutionMemoryConfig::default()
    };
    let cancellation = hawdb_core::RuntimeCancellationToken::new();
    let task_context = hawdb_core::RuntimeTaskContext::without_deadline(cancellation.clone());
    let execution = prepared
        .execution
        .admit(
            &state,
            RelationalQueryReadModes::new(
                RelationalIndexReadMode::<crate::RelationalMaterializedReader>::Materialized,
                RelationalRowReadMode::<crate::RelationalMaterializedReader>::CanonicalMemory,
            ),
            RelationalQueryResourceContext::new(
                RelationalJoinEnumerationConfig::default(),
                batched_index_join_limits(),
                &memory,
                Some(&task_context),
            ),
        )
        .expect("admit hash join before cancellation");
    assert!(cancellation.cancel());
    let error = execute_select(&prepared, &[], execution)
        .expect_err("cancelled hash join must stop at a bounded checkpoint");
    assert!(error
        .to_string()
        .contains("runtime task stopped: cancelled"));
}

#[test]
fn prepared_bushy_physical_join_plan_materializes_the_composite_right_input_once() {
    const SQL: &str = "SELECT a.id AS a_id, d.id AS d_id \
            FROM bushy_a AS a \
            INNER JOIN bushy_b AS b ON b.a_id = a.id \
            INNER JOIN bushy_c AS c ON c.bridge = b.bridge \
            INNER JOIN bushy_d AS d ON d.c_id = c.id \
            ORDER BY a.id ASC, d.id ASC";

    let mut state = RelationalState::default();
    for sql in [
        "CREATE TABLE bushy_a (id TEXT PRIMARY KEY)",
        "CREATE TABLE bushy_b (id TEXT PRIMARY KEY, a_id TEXT NOT NULL, bridge TEXT NOT NULL)",
        "CREATE TABLE bushy_c (id TEXT PRIMARY KEY, bridge TEXT NOT NULL)",
        "CREATE TABLE bushy_d (id TEXT PRIMARY KEY, c_id TEXT NOT NULL)",
        "INSERT INTO bushy_a (id) VALUES ('a-1'), ('a-2')",
        "INSERT INTO bushy_b (id, a_id, bridge) VALUES ('b-1', 'a-1', 'x'), ('b-2', 'a-2', 'y')",
        "INSERT INTO bushy_c (id, bridge) VALUES ('c-1', 'x'), ('c-2', 'y')",
        "INSERT INTO bushy_d (id, c_id) VALUES ('d-1', 'c-1'), ('d-2', 'c-2')",
    ] {
        let transaction = compile_relational_statement_sql(sql, &[], &state)
            .unwrap_or_else(|error| panic!("failed to compile SQL '{sql}': {error}"));
        state = state
            .stage_transaction(
                transaction,
                RelationalMutationLimits::default(),
                RelationalOverflowConfig::default(),
            )
            .unwrap_or_else(|error| panic!("failed to apply SQL '{sql}': {error}"));
    }

    let prepared_sql = hawdb_sql::prepare_postgres_sql(SQL).expect("valid bushy SELECT");
    let SqlStatement::Select(select) = prepared_sql.statement else {
        panic!("expected SELECT statement");
    };
    let limits = RelationalQueryLimits {
        max_output_rows: 8,
        max_output_payload_bytes: 64 * 1024,
        max_intermediate_rows: 128,
        max_candidate_work: 128,
        hydration: RelationalHydrationBudget::default(),
        index_read: hawdb_storage::relational::RelationalIndexReadLimits::default(),
        row_read: hawdb_storage::relational::RelationalRowPageSnapshotReadLimits::default(),
    };
    let mut binding_nanos = 0;
    let planned = join_order::plan_select_join_order(
        select.clone(),
        &[],
        &state,
        RelationalQueryReadModes::new(
            RelationalIndexReadMode::<crate::RelationalMaterializedReader>::Materialized,
            RelationalRowReadMode::<crate::RelationalMaterializedReader>::CanonicalMemory,
        ),
        limits,
        RelationalJoinPlanningContext::default(),
        &mut binding_nanos,
    )
    .expect("plan bushy candidate with bounded materialization enabled");
    let access_plan = planned
        .access_plan
        .expect("eligible bushy candidate retains an access plan");
    assert_eq!(
        access_plan
            .physical_join_plan()
            .expect("eligible bushy candidate has a physical join plan")
            .root
            .materialized_right_count(),
        1
    );

    let mut syntax_plan = prepare_syntax_access_plan(
        &select,
        &[],
        &state,
        RelationalQueryReadModes::new(
            RelationalIndexReadMode::<crate::RelationalMaterializedReader>::Materialized,
            RelationalRowReadMode::<crate::RelationalMaterializedReader>::CanonicalMemory,
        ),
        limits,
    )
    .expect("prepare syntax access plan");
    syntax_plan
        .finalize_physical_join_plan(
            &select,
            &state,
            RelationalIndexReadMode::<crate::RelationalMaterializedReader>::Materialized,
        )
        .expect("finalize syntax physical join plan");
    let syntax_physical_plan = syntax_plan
        .physical_join_plan()
        .expect("syntax physical join plan");
    assert_eq!(syntax_physical_plan.root.materialized_right_count(), 0);
    assert!(matches!(
        syntax_physical_plan.root,
        RelationalPhysicalJoinNode::Join {
            algorithm: RelationalPhysicalJoinAlgorithm::Probe,
            ..
        }
    ));
    assert_eq!(
        syntax_physical_plan
            .output_schema
            .bindings
            .iter()
            .map(|binding| (
                binding.binding.get(),
                binding.table.as_str(),
                binding.qualifier.as_str()
            ))
            .collect::<Vec<_>>(),
        [
            (0, "bushy_a", "a"),
            (1, "bushy_b", "b"),
            (2, "bushy_c", "c"),
            (3, "bushy_d", "d"),
        ]
    );
    let c_schema = state.table_schema("bushy_c").expect("bushy_c schema");
    let fields = plan_relational_field_plan(&select, &state).unwrap();
    let c_base = choose_base_access(RelationalBaseAccessPlanning {
        cost_context: RelationalAccessCostContext::default(),
        index_read_mode:
            RelationalIndexReadMode::<crate::RelationalMaterializedReader>::Materialized,
        index_runtime: None,
        fields: &fields,
        predicate: None,
        order_by: &[],
        prefer_ordered_access: false,
        parameters: &[],
        state: &state,
        schema: c_schema,
        table: "bushy_c",
        qualifier: "c",
        cardinality_limit: limits.max_intermediate_rows.saturating_add(1),
        projection: RelationalProjectionAccessPlanning::default(),
    })
    .expect("prepare bushy_c materialized base access");

    let relation =
        |binding: u32, table: &str, qualifier: &str, access: RelationalPhysicalAccess| {
            RelationalPhysicalJoinNode::relation(
                BindingId::new(binding),
                table.to_string(),
                qualifier.to_string(),
                access,
            )
        };
    let left = RelationalPhysicalJoinNode::join(
        RelationalOperatorId::from_plan_index(1),
        SqlJoinKind::Inner,
        vec![select.joins[0].on.clone()],
        relation(
            0,
            "bushy_a",
            "a",
            RelationalPhysicalAccess::Base(syntax_plan.base_access.clone()),
        ),
        relation(
            1,
            "bushy_b",
            "b",
            RelationalPhysicalAccess::Probe(syntax_plan.join_accesses[0].clone()),
        ),
    )
    .expect("build left physical join");
    let right = RelationalPhysicalJoinNode::join(
        RelationalOperatorId::from_plan_index(2),
        SqlJoinKind::Inner,
        vec![select.joins[2].on.clone()],
        relation(2, "bushy_c", "c", RelationalPhysicalAccess::Base(c_base)),
        relation(
            3,
            "bushy_d",
            "d",
            RelationalPhysicalAccess::Probe(syntax_plan.join_accesses[2].clone()),
        ),
    )
    .expect("build right physical join");
    let left_cost = estimate_relational_join_cost(
        estimate_relational_access_path_cost(&syntax_plan.base_access.descriptor),
        estimate_relational_access_path_cost(&syntax_plan.join_accesses[0].descriptor),
        RelationalJoinCardinality::Inner,
        RelationalJoinRightInput::Probe,
        RelationalJoinSelectivity::Unknown,
    );
    let right_cost = estimate_relational_join_cost(
        estimate_relational_access_path_cost(right.first_relation().access.descriptor()),
        estimate_relational_access_path_cost(&syntax_plan.join_accesses[2].descriptor),
        RelationalJoinCardinality::Inner,
        RelationalJoinRightInput::Probe,
        RelationalJoinSelectivity::Unknown,
    );
    let cost = estimate_relational_join_cost(
        left_cost,
        right_cost,
        RelationalJoinCardinality::Inner,
        RelationalJoinRightInput::Materialized,
        RelationalJoinSelectivity::Unknown,
    );
    let root = RelationalPhysicalJoinNode::join(
        RelationalOperatorId::from_plan_index(3),
        SqlJoinKind::Inner,
        vec![select.joins[1].on.clone()],
        left,
        right,
    )
    .expect("build materialized physical join");
    let mut access_plan = syntax_plan;
    access_plan.join_selection = None;
    access_plan.physical_join_plan = Some(RelationalPhysicalJoinPlan::new(root, cost));
    let execution = PreparedRelationalExecutionDescriptor::prepare(&select, &access_plan)
        .expect("prepare relational execution descriptor");
    let prepared = PreparedRelationalSelect {
        output_schema: select_output_schema(&select, &state).expect("name bushy plan output"),
        statement: select,
        access_plan,
        join_planning: RelationalJoinPlanningOutcome::selected(
            RelationalJoinPlanningAttempt::selected(
                RelationalJoinPlanningStrategy::CsgCmpMemo,
                true,
                7,
                8,
                cost,
            ),
            vec!["a".into(), "b".into(), "c".into(), "d".into()],
            RelationalJoinEnumerationConfig::default(),
            Vec::new(),
        ),
        execution,
        stage_timings: RelationalSqlStageTimings::default(),
    };
    prepared.validate().expect("validate prepared bushy plan");
    let physical_plan = prepared
        .access_plan
        .physical_join_plan()
        .expect("materialized physical join plan");
    assert_eq!(physical_plan.root.materialized_right_count(), 1);
    assert!(matches!(
        physical_plan.root,
        RelationalPhysicalJoinNode::Join {
            algorithm: RelationalPhysicalJoinAlgorithm::Materialized,
            ..
        }
    ));
    assert_eq!(
        physical_plan
            .output_schema
            .bindings
            .iter()
            .map(|binding| (binding.binding.get(), binding.qualifier.as_str()))
            .collect::<Vec<_>>(),
        [(0, "a"), (1, "b"), (2, "c"), (3, "d")]
    );

    let memory = hawdb_executor::ExecutionMemoryConfig::default();
    let resources = RelationalQueryResourceContext::new(
        RelationalJoinEnumerationConfig::default(),
        limits,
        &memory,
        None,
    );
    let admitted = prepared
        .execution
        .admit(
            &state,
            RelationalQueryReadModes::new(
                RelationalIndexReadMode::<crate::RelationalMaterializedReader>::Materialized,
                RelationalRowReadMode::<crate::RelationalMaterializedReader>::CanonicalMemory,
            ),
            resources,
        )
        .expect("admit prepared bushy plan");
    let output = execute_select(&prepared, &[], admitted).expect("execute prepared bushy plan");

    assert_eq!(output.rows.len(), 2);
    assert_eq!(output.rows[0]["a_id"], Value::String("a-1".to_string()));
    assert_eq!(output.rows[1]["d_id"], Value::String("d-2".to_string()));
    assert_eq!(
        output.join_planning.strategy,
        RelationalJoinPlanningStrategy::CsgCmpMemo
    );
    assert!(output
        .blocking_operator_memory_reports
        .iter()
        .any(|report| {
            report.operator == "RelationalBushyJoinMaterialize"
                && report.input_rows == 2
                && report.peak_tracked_bytes > 0
        }));

    let constrained_memory = hawdb_executor::ExecutionMemoryConfig {
        blocking_operator_bytes: NonZeroUsize::new(64).expect("non-zero memory budget"),
        ..hawdb_executor::ExecutionMemoryConfig::default()
    };
    let constrained_resources = RelationalQueryResourceContext::new(
        RelationalJoinEnumerationConfig::default(),
        limits,
        &constrained_memory,
        None,
    );
    let constrained_execution = prepared
        .execution
        .admit(
            &state,
            RelationalQueryReadModes::new(
                RelationalIndexReadMode::<crate::RelationalMaterializedReader>::Materialized,
                RelationalRowReadMode::<crate::RelationalMaterializedReader>::CanonicalMemory,
            ),
            constrained_resources,
        )
        .expect("admit constrained bushy plan");
    let error = execute_select(&prepared, &[], constrained_execution)
        .expect_err("bushy materialization must honor its memory budget");
    assert!(error
        .to_string()
        .contains("RelationalBushyJoinMaterialize state exceeds blocking_operator_bytes"));
}

#[test]
fn physical_schema_adapter_keeps_null_extended_binding_identity_without_hydration() {
    let state = batched_index_join_state();
    let metas = [
        BindingMeta {
            binding: BindingId::new(0),
            qualifier: "o",
            schema: state.table_schema("batch_outer").unwrap(),
        },
        BindingMeta {
            binding: BindingId::new(1),
            qualifier: "i",
            schema: state.table_schema("batch_inner").unwrap(),
        },
    ];
    let mut bindings = BoundRowBindings::new();
    bindings.push(Binding::new(&metas[0], None));
    bindings.push(Binding::new(&metas[1], None));
    let row = BoundRow { bindings };
    let schema = RelationalPhysicalOutputSchema::join(
        &RelationalPhysicalOutputSchema::relation(BindingId::new(0), "batch_outer", "o"),
        &RelationalPhysicalOutputSchema::relation(BindingId::new(1), "batch_inner", "i"),
    )
    .unwrap();
    schema.ensure_matches(row.schema_bindings()).unwrap();
    assert_eq!(row.bindings[1].value(0).unwrap(), &RelationalValue::Null);
    let mut reversed = row.clone();
    reversed.bindings.reverse();
    assert!(schema
        .ensure_matches(reversed.schema_bindings())
        .unwrap_err()
        .to_string()
        .contains("schema binding 0"));
    let wrong_meta = BindingMeta {
        binding: BindingId::new(1),
        qualifier: "wrong",
        schema: metas[1].schema,
    };
    let mut renamed = row.clone();
    renamed.bindings[1] = Binding::new(&wrong_meta, None);
    assert!(schema
        .ensure_matches(renamed.schema_bindings())
        .unwrap_err()
        .to_string()
        .contains("executor produced wrong"));
    let mut missing = row;
    missing.bindings.pop();
    assert!(schema
        .ensure_matches(missing.schema_bindings())
        .unwrap_err()
        .to_string()
        .contains("has 2 bindings but executor produced 1"));
}

#[test]
fn migrated_plan_admission_retains_cancellation_before_memory_error() {
    let state = batched_index_join_state();
    let prepared = prepare_batched_index_join(&state);
    let memory = hawdb_executor::ExecutionMemoryConfig {
        query_memory_bytes: NonZeroUsize::MIN,
        ..Default::default()
    };
    let cancellation = hawdb_core::RuntimeCancellationToken::new();
    let context = hawdb_core::RuntimeTaskContext::without_deadline(cancellation.clone());
    cancellation.cancel();
    let error = prepared
        .execution
        .admit(
            &state,
            RelationalQueryReadModes::new(
                RelationalIndexReadMode::<crate::RelationalMaterializedReader>::Materialized,
                RelationalRowReadMode::<crate::RelationalMaterializedReader>::CanonicalMemory,
            ),
            RelationalQueryResourceContext::new(
                Default::default(),
                batched_index_join_limits(),
                &memory,
                Some(&context),
            ),
        )
        .err()
        .expect("cancelled admission must fail");
    assert!(error.to_string().contains("cancelled"), "{error}");
    let error = prepared
        .execution
        .admit(
            &state,
            RelationalQueryReadModes::new(
                RelationalIndexReadMode::<crate::RelationalMaterializedReader>::Materialized,
                RelationalRowReadMode::<crate::RelationalMaterializedReader>::CanonicalMemory,
            ),
            RelationalQueryResourceContext::new(
                Default::default(),
                batched_index_join_limits(),
                &memory,
                None,
            ),
        )
        .err()
        .expect("undersized admission must fail");
    assert!(
        error.to_string().contains("exceeding query_memory_bytes 1"),
        "{error}"
    );
}

#[test]
fn complete_key_uses_exact_capacity_and_short_circuits_missing_columns() {
    let cols = vec!["d_w_id".to_string(), "d_id".to_string()];
    let mut bound = std::collections::BTreeMap::new();
    assert!(super::access::complete_key(&[], &bound).is_none());
    bound.insert("d_w_id", RelationalValue::BigInt(1));
    assert!(super::access::complete_key(&cols, &bound).is_none());
    bound.insert("d_id", RelationalValue::BigInt(2));
    let key = super::access::complete_key(&cols, &bound).expect("complete primary key");
    assert_eq!(
        key.0,
        vec![RelationalValue::BigInt(1), RelationalValue::BigInt(2)]
    );
    assert_eq!(key.0.capacity(), cols.len());
}

#[test]
fn primary_key_fast_path_preserves_first_write_wins_errors_and_cached_field_plan() {
    let mut state = RelationalState::default();
    let ddl = "CREATE TABLE district (d_w_id BIGINT NOT NULL, d_id BIGINT NOT NULL, d_tax DOUBLE PRECISION NOT NULL, PRIMARY KEY (d_w_id, d_id))";
    let transaction =
        compile_relational_statement_sql(ddl, &[], &state).expect("compile CREATE TABLE district");
    state = state
        .stage_transaction(
            transaction,
            RelationalMutationLimits::default(),
            RelationalOverflowConfig::default(),
        )
        .expect("apply CREATE TABLE district");

    let parse_select = |sql: &str| match hawdb_sql::prepare_postgres_sql(sql)
        .expect("parse SELECT")
        .statement
    {
        SqlStatement::Select(select) => select,
        other => panic!("expected SELECT, got {other:?}"),
    };

    let read_modes = RelationalQueryReadModes::new(
        RelationalIndexReadMode::<crate::RelationalMaterializedReader>::Materialized,
        RelationalRowReadMode::<crate::RelationalMaterializedReader>::CanonicalMemory,
    );
    let limits = batched_index_join_limits();

    // Duplicate PK equality preserves first-write-wins key binding and exact cached field-plan parity.
    let select_dup =
        parse_select("SELECT d_tax FROM district WHERE d_w_id = 1 AND d_id = 2 AND d_w_id = 99");
    let fields = plan_relational_field_plan(&select_dup, &state).expect("plan fields");
    let uncached = super::preparation::prepare_syntax_access_plan(
        &select_dup,
        &[],
        &state,
        read_modes,
        limits,
    )
    .expect("uncached access plan");
    let cached = super::preparation::prepare_syntax_access_plan_with_field_plan(
        &select_dup,
        &[],
        &state,
        read_modes,
        limits,
        Some(&fields),
    )
    .expect("cached field-plan access plan");
    assert_eq!(
        uncached.base_access.descriptor,
        cached.base_access.descriptor
    );
    match cached.base_access.access {
        RelationalBaseAccess::PrimaryKey(key) => {
            assert_eq!(
                key.0,
                vec![RelationalValue::BigInt(1), RelationalValue::BigInt(2)]
            );
            assert_eq!(key.0.capacity(), 2);
        }
        other => panic!("expected PrimaryKey fast-path access, got {other:?}"),
    }

    // Complete PK still propagates literal binding errors on trailing non-PK equalities.
    let select_bad_param =
        parse_select("SELECT d_tax FROM district WHERE d_w_id = 1 AND d_id = 2 AND d_tax = $1");
    let err = super::preparation::prepare_syntax_access_plan(
        &select_bad_param,
        &[],
        &state,
        read_modes,
        limits,
    )
    .unwrap_err();
    assert!(!err.to_string().is_empty());

    // Partial PK falls back to PrimaryKeyRange cleanly.
    let select_partial = parse_select("SELECT d_tax FROM district WHERE d_w_id = 1");
    let partial = super::preparation::prepare_syntax_access_plan(
        &select_partial,
        &[],
        &state,
        read_modes,
        limits,
    )
    .expect("partial PK access plan");
    assert_eq!(
        partial.base_access.descriptor.kind,
        RelationalAccessPathKind::PrimaryKeyRange
    );

    // NULL PK equality falls back cleanly rather than selecting PrimaryKey.
    let select_null = parse_select("SELECT d_tax FROM district WHERE d_w_id = 1 AND d_id = NULL");
    let null_plan = super::preparation::prepare_syntax_access_plan(
        &select_null,
        &[],
        &state,
        read_modes,
        limits,
    )
    .expect("null PK access plan");
    assert_ne!(
        null_plan.base_access.descriptor.kind,
        RelationalAccessPathKind::PrimaryKey
    );
}

#[test]
fn cached_bound_select_caches_streaming_projection_for_single_table_paths() {
    let mut state = RelationalState::default();
    let ddl = "CREATE TABLE district (d_w_id BIGINT NOT NULL, d_id BIGINT NOT NULL, d_tax DOUBLE PRECISION NOT NULL, d_next_o_id BIGINT NOT NULL, PRIMARY KEY (d_w_id, d_id))";
    let transaction =
        compile_relational_statement_sql(ddl, &[], &state).expect("compile CREATE TABLE district");
    state = state
        .stage_transaction(
            transaction,
            RelationalMutationLimits::default(),
            RelationalOverflowConfig::default(),
        )
        .expect("apply CREATE TABLE district");
    let insert = compile_relational_statement_sql(
        "INSERT INTO district VALUES (1, 1, 0.08, 100)",
        &[],
        &state,
    )
    .expect("compile INSERT district");
    state = state
        .stage_transaction(
            insert,
            RelationalMutationLimits::default(),
            RelationalOverflowConfig::default(),
        )
        .expect("apply INSERT district");

    let read_modes = RelationalQueryReadModes::new(
        RelationalIndexReadMode::<crate::RelationalMaterializedReader>::Materialized,
        RelationalRowReadMode::<crate::RelationalMaterializedReader>::CanonicalMemory,
    );
    let limits = batched_index_join_limits();
    let memory = hawdb_executor::ExecutionMemoryConfig::default();
    let resources = RelationalQueryResourceContext::new(
        RelationalJoinEnumerationConfig::default(),
        limits,
        &memory,
        None,
    );

    for (sql, params) in [
        (
            "SELECT d_tax, d_next_o_id FROM district WHERE d_w_id = $1 AND d_id = $2",
            vec![Value::Int(1), Value::Int(1)],
        ),
        ("SELECT d_tax, d_next_o_id FROM district", vec![]),
        (
            "SELECT d_tax, d_next_o_id FROM district ORDER BY d_w_id, d_id",
            vec![],
        ),
    ] {
        let prepared_sql = hawdb_sql::prepare_postgres_sql(sql).expect("parse SELECT");
        let SqlStatement::Select(raw_select) = &prepared_sql.statement else {
            panic!("expected SELECT");
        };
        let slot = hawdb_sql::BoundRelationalPlanSlot::default();
        let (first, first_snap) = super::preparation::prepare_cached_bound_select_with_snapshot(
            raw_select,
            &slot,
            &params,
            &state,
            read_modes,
            resources,
            RelationalSqlStageTimings::default(),
        )
        .expect("first prepare");
        assert!(first.bound.streaming_projection.is_some());
        let first_ptr = std::sync::Arc::as_ptr(&first.bound);
        let mut first_exec = first
            .execution
            .admit(&state, read_modes, resources)
            .unwrap();
        first_exec.planning_snapshot = Some(first_snap);
        let first_out =
            super::execution::execute_borrowed_select_timed(first, &params, first_exec).unwrap();

        let (second, second_snap) = super::preparation::prepare_cached_bound_select_with_snapshot(
            raw_select,
            &slot,
            &params,
            &state,
            read_modes,
            resources,
            RelationalSqlStageTimings::default(),
        )
        .expect("second prepare");
        assert!(std::ptr::eq(
            first_ptr,
            std::sync::Arc::as_ptr(&second.bound)
        ));
        let mut second_exec = second
            .execution
            .admit(&state, read_modes, resources)
            .unwrap();
        second_exec.planning_snapshot = Some(second_snap);
        let second_out =
            super::execution::execute_borrowed_select_timed(second, &params, second_exec).unwrap();

        assert_eq!(second_out.rows, first_out.rows);
        assert_eq!(second_out.rows.len(), 1);
    }
}

#[test]
fn inline_bound_row_bindings_preserve_overflow_order_accounting_and_three_way_joins() {
    let mut state = RelationalState::default();
    for ddl in [
        "CREATE TABLE t0 (id BIGINT PRIMARY KEY, k BIGINT, v0 TEXT)",
        "CREATE TABLE t1 (id BIGINT PRIMARY KEY, k BIGINT, v1 TEXT)",
        "CREATE TABLE t2 (id BIGINT PRIMARY KEY, k BIGINT, v2 TEXT)",
    ] {
        let tx = crate::compile_relational_statement_sql(ddl, &[], &state).unwrap();
        state = state
            .stage_transaction(
                tx,
                hawdb_storage::relational::RelationalMutationLimits::default(),
                hawdb_storage::relational::RelationalOverflowConfig::default(),
            )
            .unwrap();
    }
    let schemas = [
        state.table_schema("t0").unwrap(),
        state.table_schema("t1").unwrap(),
        state.table_schema("t2").unwrap(),
    ];
    let metas: Vec<BindingMeta<'_>> = (0..=5usize)
        .map(|idx| BindingMeta {
            binding: BindingId::new(idx as u32),
            qualifier: ["a", "b", "c", "d"][idx % 4],
            schema: schemas[idx % 3],
        })
        .collect();

    // 1. Overflow boundary for 0..=5 bindings: exact order, ExactSizeIterator,
    //    reverse/pop, zero heap spill for 0..=2, heap accounting for 3..=5.
    assert!(std::mem::size_of::<BindingMeta<'_>>() <= 32);
    assert!(std::mem::size_of::<Binding<'_>>() <= 48);
    assert!(std::mem::size_of::<BoundRowBindings<'_>>() <= 120);
    assert_eq!(
        std::mem::size_of::<BoundRow<'_>>(),
        2 * std::mem::size_of::<Option<Binding<'_>>>() + std::mem::size_of::<Vec<Binding<'_>>>()
    );
    for count in 0..=5usize {
        let mut bindings = BoundRowBindings::with_capacity(count);
        for meta in metas.iter().take(count) {
            bindings.push(Binding::new(meta, None));
        }
        assert_eq!(bindings.len(), count);
        if count <= 2 {
            assert_eq!(bindings.extra_capacity(), 0);
        } else {
            assert!(bindings.extra_capacity() >= count - 2);
        }
        let iter = bindings.iter();
        assert_eq!(iter.len(), count);
        let ids: Vec<_> = iter.map(Binding::binding).collect();
        let expected_ids: Vec<_> = (0..count).map(|i| BindingId::new(i as u32)).collect();
        assert_eq!(ids, expected_ids);
        for idx in 0..count {
            assert_eq!(bindings[idx].binding(), BindingId::new(idx as u32));
        }
        let row = BoundRow {
            bindings: bindings.clone(),
        };
        let expected_resident = std::mem::size_of::<BoundRow<'_>>()
            + row.bindings.extra_capacity() * std::mem::size_of::<Binding<'_>>();
        assert_eq!(bound_row_resident_bytes(&row), expected_resident);

        let mut rev = bindings.clone();
        rev.reverse();
        assert_eq!(
            rev.iter().map(Binding::binding).collect::<Vec<_>>(),
            expected_ids.iter().copied().rev().collect::<Vec<_>>()
        );
        let mut popped = Vec::new();
        while let Some(b) = rev.pop() {
            popped.push(b.binding());
        }
        assert_eq!(popped, expected_ids);
        let moved: Vec<_> = bindings.into_iter().map(|b| b.binding()).collect();
        assert_eq!(moved, expected_ids);
    }

    // 2. Three-table INNER and LEFT hash joins preserve exact binding order and null extension.
    for insert in [
        "INSERT INTO t0 (id, k, v0) VALUES (1, 10, 'a1'), (2, 20, 'a2'), (3, 30, 'a3')",
        "INSERT INTO t1 (id, k, v1) VALUES (1, 10, 'b1'), (2, 20, 'b2')",
        "INSERT INTO t2 (id, k, v2) VALUES (1, 10, 'c1')",
    ] {
        let tx = crate::compile_relational_statement_sql(insert, &[], &state).unwrap();
        state = state
            .stage_transaction(
                tx,
                hawdb_storage::relational::RelationalMutationLimits::default(),
                hawdb_storage::relational::RelationalOverflowConfig::default(),
            )
            .unwrap();
    }
    let limits = RelationalQueryLimits {
        max_output_rows: 1_000,
        max_output_payload_bytes: 1024 * 1024,
        max_intermediate_rows: 1_000,
        max_candidate_work: 10_000,
        hydration: hawdb_storage::relational::RelationalHydrationBudget::default(),
        index_read: hawdb_storage::relational::RelationalIndexReadLimits::default(),
        row_read: hawdb_storage::relational::RelationalRowPageSnapshotReadLimits::default(),
    };
    let memory = hawdb_executor::ExecutionMemoryConfig::default();
    let read_modes = RelationalQueryReadModes::new(
        crate::index_access::RelationalIndexReadMode::Materialized,
        crate::row_access::RelationalRowReadMode::CanonicalMemory,
    );
    let left_sql = "SELECT t0.id AS i0, t1.v1 AS v1, t2.v2 AS v2 FROM t0 LEFT JOIN t1 ON t0.k = t1.k LEFT JOIN t2 ON t1.k = t2.k ORDER BY t0.id";
    let prepared_left = prepare_relational_select(
        match hawdb_sql::prepare_postgres_sql(left_sql).unwrap().statement {
            hawdb_sql::SqlStatement::Select(select) => select,
            other => panic!("expected SELECT, got {other:?}"),
        },
        &[],
        &state,
        read_modes,
        limits,
        RelationalJoinPlanningContext::default(),
        RelationalSqlStageTimings::default(),
    )
    .unwrap();
    let left_plan = prepared_left.access_plan.physical_join_plan().unwrap();
    let mut tree_metas = BindingMetaTable::new();
    left_plan.root.visit_relations(&mut |relation| {
        tree_metas.push(BindingMeta {
            binding: relation.binding,
            qualifier: relation.qualifier.as_str(),
            schema: state.table_schema(&relation.table).unwrap(),
        });
    });
    let null_row = null_extended_tree_row(&left_plan.root, &state, &tree_metas).unwrap();
    assert_eq!(null_row.bindings.len(), 3);
    assert!(null_row.bindings.extra_capacity() >= 1);
    let expected_tree_ids: Vec<_> = left_plan
        .root
        .output_schema()
        .bindings
        .iter()
        .map(|binding| binding.binding)
        .collect();
    assert_eq!(
        null_row
            .bindings
            .iter()
            .map(Binding::binding)
            .collect::<Vec<_>>(),
        expected_tree_ids
    );
    assert_eq!(
        null_row.bindings[2].value(0).unwrap(),
        &RelationalValue::Null
    );

    let inner = super::execute_relational_query_sql_with_runtime(
        "SELECT t0.id AS i0, t1.v1 AS v1, t2.v2 AS v2 FROM t0 INNER JOIN t1 ON t0.k = t1.k INNER JOIN t2 ON t1.k = t2.k ORDER BY t0.id",
        &[],
        &state,
        read_modes,
        limits,
        &memory,
        None,
    )
    .unwrap();
    assert_eq!(inner.rows.len(), 1);
    assert_eq!(inner.rows[0].get("i0"), Some(&Value::Int(1)));
    assert_eq!(inner.rows[0].get("v1"), Some(&Value::String("b1".into())));
    assert_eq!(inner.rows[0].get("v2"), Some(&Value::String("c1".into())));

    let left = super::execute_relational_query_sql_with_runtime(
        left_sql,
        &[],
        &state,
        read_modes,
        limits,
        &memory,
        None,
    )
    .unwrap();
    assert_eq!(left.rows.len(), 3);
    assert_eq!(left.rows[0].get("v2"), Some(&Value::String("c1".into())));
    assert_eq!(left.rows[1].get("v1"), Some(&Value::String("b2".into())));
    assert_eq!(left.rows[1].get("v2"), Some(&Value::Null));
    assert_eq!(left.rows[2].get("v1"), Some(&Value::Null));
    assert_eq!(left.rows[2].get("v2"), Some(&Value::Null));
}
