// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

//! Production benchmark for #2205 measuring in-memory relational SQL hash join
//! performance (INNER, many-to-one, and LEFT JOIN with NULLs and residuals).

use hawdb_core::Value;
use hawdb_executor::ExecutionMemoryConfig;
use hawdb_optimizer::RelationalOperatorKind;
use hawdb_relational::compile_relational_statement_sql;
use hawdb_relational::index_access::RelationalIndexReadMode;
use hawdb_relational::query::{
    execute_relational_query_sql_with_runtime, RelationalQueryLimits, RelationalQueryReadModes,
};
use hawdb_relational::row_access::RelationalRowReadMode;
use hawdb_storage::relational::{
    RelationalHydrationBudget, RelationalIndexReadLimits, RelationalMutationLimits,
    RelationalOverflowConfig, RelationalRowPageSnapshotReadLimits, RelationalState,
};
use std::hint::black_box;
use std::num::NonZeroUsize;
use std::time::Instant;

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

fn build_state() -> RelationalState {
    let mut state = RelationalState::default();
    state = apply_sql(
        state,
        "CREATE TABLE orders (id BIGINT PRIMARY KEY, customer_id BIGINT, region TEXT NOT NULL, amount BIGINT NOT NULL)",
    );
    state = apply_sql(
        state,
        "CREATE TABLE customers (id BIGINT PRIMARY KEY, customer_id BIGINT, region TEXT NOT NULL, tier TEXT NOT NULL)",
    );

    // 2,000 customers (including some NULLs and duplicates on customer_id)
    for chunk in 0..20_i64 {
        let mut vals = Vec::with_capacity(100);
        for j in 0..100_i64 {
            let id = chunk * 100 + j;
            let cid = if id % 50 == 0 {
                "NULL".to_string()
            } else {
                (id % 1_500).to_string()
            };
            let region = match id % 4 {
                0 => "na",
                1 => "eu",
                2 => "ap",
                _ => "sa",
            };
            let tier = if id % 3 == 0 { "vip" } else { "std" };
            vals.push(format!("({id}, {cid}, '{region}', '{tier}')"));
        }
        state = apply_sql(
            state,
            &format!(
                "INSERT INTO customers (id, customer_id, region, tier) VALUES {}",
                vals.join(", ")
            ),
        );
    }

    // 4,000 orders joining against customers on non-indexed customer_id
    for chunk in 0..40_i64 {
        let mut vals = Vec::with_capacity(100);
        for j in 0..100_i64 {
            let id = chunk * 100 + j;
            let cid = if id % 40 == 0 {
                "NULL".to_string()
            } else {
                (id % 2_000).to_string()
            };
            let region = match id % 4 {
                0 => "na",
                1 => "eu",
                2 => "ap",
                _ => "sa",
            };
            let amount = 10 + (id * 17) % 1000;
            vals.push(format!("({id}, {cid}, '{region}', {amount})"));
        }
        state = apply_sql(
            state,
            &format!(
                "INSERT INTO orders (id, customer_id, region, amount) VALUES {}",
                vals.join(", ")
            ),
        );
    }

    state
}

fn bench_query(state: &RelationalState, name: &str, sql: &str, iters: usize) {
    let memory = ExecutionMemoryConfig::default();
    let mut row_read = RelationalRowPageSnapshotReadLimits::default();
    row_read.demand.max_rows = NonZeroUsize::new(200_000).unwrap();
    let limits = RelationalQueryLimits {
        max_output_rows: 100_000,
        max_output_payload_bytes: 64 * 1024 * 1024,
        max_intermediate_rows: 100_000,
        max_candidate_work: 200_000,
        hydration: RelationalHydrationBudget::default(),
        index_read: RelationalIndexReadLimits::default(),
        row_read,
    };
    let run = || {
        let out = execute_relational_query_sql_with_runtime(
            sql,
            &[],
            state,
            RelationalQueryReadModes::new(
                RelationalIndexReadMode::Materialized,
                RelationalRowReadMode::CanonicalMemory,
            ),
            limits,
            &memory,
            None,
        )
        .unwrap();
        assert!(out
            .operator_cardinality_profiles
            .iter()
            .any(|p| p.operator == RelationalOperatorKind::HashJoin));
        let mut sum = 0u64;
        for row in &out.rows {
            if let Some(Value::Int(oid)) = row.get("oid") {
                sum = sum.wrapping_add(*oid as u64);
            }
            if let Some(Value::Int(cid)) = row.get("cid") {
                sum = sum.wrapping_add((*cid as u64).wrapping_mul(31));
            }
        }
        (out.rows.len() as u64) ^ (sum << 1)
    };
    let expected = run();
    let t0 = Instant::now();
    let mut digest = 0u64;
    for _ in 0..iters {
        digest = run();
        black_box(digest);
    }
    let ns_per_iter = t0.elapsed().as_nanos() as f64 / iters as f64;
    assert_eq!(digest, expected);
    println!("{{\"workload\":\"{name}\",\"ns_per_iter\":{ns_per_iter:.2},\"digest\":{digest}}}");
}

fn main() {
    let state = build_state();
    bench_query(
        &state,
        "hash_join_inner_4k_x_2k",
        "SELECT o.id AS oid, c.id AS cid, o.amount FROM orders AS o INNER JOIN customers AS c ON c.customer_id = o.customer_id",
        25,
    );
    bench_query(
        &state,
        "hash_join_inner_residual_4k_x_2k",
        "SELECT o.id AS oid, c.id AS cid, c.tier FROM orders AS o INNER JOIN customers AS c ON c.customer_id = o.customer_id AND c.region = o.region AND c.tier = 'vip'",
        25,
    );
    bench_query(
        &state,
        "hash_join_left_4k_x_2k",
        "SELECT o.id AS oid, c.id AS cid FROM orders AS o LEFT JOIN customers AS c ON c.customer_id = o.customer_id AND c.region = o.region",
        25,
    );
}
