// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

//! Verifies that in-memory relational hash joins store projected `BoundRow`s
//! directly without locator encode/decode or storage re-fetch, while preserving
//! exact INNER/LEFT join semantics, duplicate multiplicity, NULL key handling,
//! residual predicates, LIMIT early-stop, and seamless spill fallback (#2205).

use crate::query::{
    execute_relational_query_sql_with_runtime, RelationalIndexReadMode, RelationalQueryLimits,
    RelationalQueryReadModes, RelationalRowReadMode,
};
use crate::{compile_relational_statement_sql, RelationalMaterializedReader};
use hawdb_core::Value;
use hawdb_executor::ExecutionMemoryConfig;
use hawdb_optimizer::RelationalOperatorKind;
use hawdb_storage::relational::{
    RelationalHydrationBudget, RelationalIndexReadLimits, RelationalMutationLimits,
    RelationalOverflowConfig, RelationalRowPageSnapshotReadLimits, RelationalState,
};
use std::num::NonZeroUsize;

fn apply_sql(state: RelationalState, sql: &str) -> RelationalState {
    let tx = compile_relational_statement_sql(sql, &[], &state).unwrap();
    state
        .stage_transaction(
            tx,
            RelationalMutationLimits::default(),
            RelationalOverflowConfig::default(),
        )
        .unwrap()
}

fn build_join_state() -> RelationalState {
    let mut state = RelationalState::default();
    state = apply_sql(
        state,
        "CREATE TABLE hj_left (id BIGINT PRIMARY KEY, k BIGINT, tag TEXT NOT NULL)",
    );
    state = apply_sql(
        state,
        "CREATE TABLE hj_right (id BIGINT PRIMARY KEY, k BIGINT, tag TEXT NOT NULL, flag TEXT NOT NULL)",
    );

    let mut left_vals = Vec::new();
    for i in 0..200_i64 {
        let k = if i % 20 == 0 {
            "NULL".to_string()
        } else {
            (i % 80).to_string()
        };
        let tag = if i % 2 == 0 { "even" } else { "odd" };
        left_vals.push(format!("({i}, {k}, '{tag}')"));
    }
    state = apply_sql(
        state,
        &format!(
            "INSERT INTO hj_left (id, k, tag) VALUES {}",
            left_vals.join(", ")
        ),
    );

    let mut right_vals = Vec::new();
    for j in 0..160_i64 {
        let k = if j % 25 == 0 {
            "NULL".to_string()
        } else {
            (j % 60).to_string()
        };
        let tag = if j % 2 == 0 { "even" } else { "odd" };
        let flag = if j % 3 == 0 { "skip" } else { "keep" };
        right_vals.push(format!("({j}, {k}, '{tag}', '{flag}')"));
    }
    state = apply_sql(
        state,
        &format!(
            "INSERT INTO hj_right (id, k, tag, flag) VALUES {}",
            right_vals.join(", ")
        ),
    );
    state
}

fn run_join(
    state: &RelationalState,
    sql: &str,
    memory: &ExecutionMemoryConfig,
) -> crate::query::RelationalQueryOutput {
    let limits = RelationalQueryLimits {
        max_output_rows: 100_000,
        max_output_payload_bytes: 64 * 1024 * 1024,
        max_intermediate_rows: 100_000,
        max_candidate_work: 100_000,
        hydration: RelationalHydrationBudget::default(),
        index_read: RelationalIndexReadLimits::default(),
        row_read: RelationalRowPageSnapshotReadLimits::default(),
    };
    execute_relational_query_sql_with_runtime(
        sql,
        &[],
        state,
        RelationalQueryReadModes::new(
            RelationalIndexReadMode::<RelationalMaterializedReader>::Materialized,
            RelationalRowReadMode::<RelationalMaterializedReader>::CanonicalMemory,
        ),
        limits,
        memory,
        None,
    )
    .unwrap()
}

fn sorted_pairs(output: &crate::query::RelationalQueryOutput) -> Vec<(Value, Value)> {
    let mut pairs: Vec<(Value, Value)> = output
        .rows
        .iter()
        .map(|row| (row["lid"].clone(), row["rid"].clone()))
        .collect();
    pairs.sort();
    pairs
}

#[test]
fn in_memory_hash_join_matches_spilled_hash_join_for_inner_and_left_joins() {
    let state = build_join_state();
    let in_memory_cfg = ExecutionMemoryConfig::default();

    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let spill_dir = std::env::temp_dir().join(format!(
        "hawdb-hj-2205-parity-{}-{nanos}",
        std::process::id()
    ));
    let spilled_cfg = ExecutionMemoryConfig {
        blocking_operator_bytes: NonZeroUsize::new(24 * 1024).unwrap(),
        min_spill_free_bytes: std::num::NonZeroU64::MIN,
        spill_directory: spill_dir.clone(),
        ..ExecutionMemoryConfig::default()
    };

    for sql in [
        "SELECT l.id AS lid, r.id AS rid FROM hj_left AS l INNER JOIN hj_right AS r ON r.k = l.k AND r.tag = l.tag AND r.flag = 'keep'",
        "SELECT l.id AS lid, r.id AS rid FROM hj_left AS l LEFT JOIN hj_right AS r ON r.k = l.k AND r.tag = l.tag AND r.flag = 'keep'",
    ] {
        let fast = run_join(&state, sql, &in_memory_cfg);
        let spilled = run_join(&state, sql, &spilled_cfg);

        assert!(fast
            .operator_cardinality_profiles
            .iter()
            .any(|p| p.operator == RelationalOperatorKind::HashJoin));
        assert!(fast.blocking_operator_memory_reports.iter().any(|r| {
            r.operator == "RelationalHashJoin"
                && r.spilled_rows == 0
                && r.replay_rows == 0
                && r.peak_tracked_bytes > 0
                && r.candidate_rows > 0
        }));
        assert!(spilled.blocking_operator_memory_reports.iter().any(|r| {
            r.operator == "RelationalHashJoin" && r.spilled_rows > 0 && r.replay_rows > 0
        }));
        assert_eq!(sorted_pairs(&fast), sorted_pairs(&spilled));
    }

    let _ = std::fs::remove_dir_all(&spill_dir);
}

#[test]
fn in_memory_hash_join_respects_limit_early_stop() {
    let state = build_join_state();
    let output = run_join(
        &state,
        "SELECT l.id AS lid, r.id AS rid FROM hj_left AS l INNER JOIN hj_right AS r ON r.k = l.k LIMIT 7",
        &ExecutionMemoryConfig::default(),
    );
    assert_eq!(output.rows.len(), 7);
    assert!(output.blocking_operator_memory_reports.iter().any(|r| {
        r.operator == "RelationalHashJoin" && r.spilled_rows == 0 && r.replay_rows == 0
    }));
}
