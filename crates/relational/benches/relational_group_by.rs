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

use std::hint::black_box;
use std::num::NonZeroUsize;
use std::time::Instant;

use hawdb_core::Value;
use hawdb_executor::ExecutionMemoryConfig;
use hawdb_relational::index_access::RelationalIndexReadMode;
use hawdb_relational::query::{
    execute_relational_query_sql_with_runtime, RelationalQueryLimits, RelationalQueryReadModes,
};
use hawdb_relational::row_access::RelationalRowReadMode;
use hawdb_storage::relational::{
    RelationalColumnSchema, RelationalHydrationBudget, RelationalIndexReadLimits,
    RelationalInsertMode, RelationalMutationLimits, RelationalOverflowConfig, RelationalRow,
    RelationalRowPageSnapshotReadLimits, RelationalScalarType, RelationalState,
    RelationalTableSchema, RelationalTransaction, RelationalValue, RelationalWrite,
};

fn build_dataset(row_count: i64) -> RelationalState {
    let state = RelationalState::default();
    let schema = RelationalTableSchema {
        materialized_view: None,
        name: "metrics".to_string(),
        columns: vec![
            RelationalColumnSchema {
                name: "id".to_string(),
                scalar_type: RelationalScalarType::BigInt,
                nullable: false,
                default: None,
            },
            RelationalColumnSchema {
                name: "category".to_string(),
                scalar_type: RelationalScalarType::Text,
                nullable: false,
                default: None,
            },
            RelationalColumnSchema {
                name: "region".to_string(),
                scalar_type: RelationalScalarType::BigInt,
                nullable: false,
                default: None,
            },
            RelationalColumnSchema {
                name: "amount".to_string(),
                scalar_type: RelationalScalarType::BigInt,
                nullable: false,
                default: None,
            },
            RelationalColumnSchema {
                name: "tag".to_string(),
                scalar_type: RelationalScalarType::Text,
                nullable: true,
                default: None,
            },
        ],
        primary_key: vec!["id".to_string()],
        unique_constraints: Vec::new(),
        foreign_keys: Vec::new(),
        indexes: Vec::new(),
    };
    let rows = (0..row_count)
        .map(|id| {
            RelationalRow::new(vec![
                RelationalValue::BigInt(id),
                RelationalValue::Text(format!("cat-{:03}", (id * 7) % 64)),
                RelationalValue::BigInt((id * 13) % 8),
                RelationalValue::BigInt((id * 31) % 1000),
                if id % 10 == 0 {
                    RelationalValue::Null
                } else {
                    RelationalValue::Text(format!("tag-{}", id % 16))
                },
            ])
        })
        .collect();
    state
        .stage_transaction(
            RelationalTransaction {
                writes: vec![
                    RelationalWrite::CreateTable(schema),
                    RelationalWrite::Insert {
                        table: "metrics".to_string(),
                        rows,
                        mode: RelationalInsertMode::Error,
                    },
                ],
            },
            RelationalMutationLimits::default(),
            RelationalOverflowConfig::default(),
        )
        .expect("seed metrics table")
}

fn bench_limits() -> RelationalQueryLimits {
    let mut row_read = RelationalRowPageSnapshotReadLimits::default();
    row_read.demand.max_rows = NonZeroUsize::new(200_000).expect("non-zero row demand");
    RelationalQueryLimits {
        max_output_rows: 100_000,
        max_intermediate_rows: 100_000,
        max_output_payload_bytes: 64 * 1024 * 1024,
        max_candidate_work: 200_000,
        index_read: RelationalIndexReadLimits::default(),
        row_read,
        hydration: RelationalHydrationBudget::default(),
    }
}

fn digest_rows(rows: &hawdb_executor::QueryRows) -> u64 {
    let mut acc = rows.len() as u64;
    for (idx, row) in rows.iter().enumerate() {
        let mut row_hash = (idx as u64).wrapping_mul(0x9e37_79b9_7f4a_7c15);
        for (k, v) in row.iter() {
            for b in k.as_bytes() {
                row_hash = row_hash.wrapping_mul(31).wrapping_add(u64::from(*b));
            }
            match v {
                Value::Int(n) => row_hash = row_hash.wrapping_mul(31).wrapping_add(*n as u64),
                Value::String(s) => {
                    for b in s.as_bytes() {
                        row_hash = row_hash.wrapping_mul(31).wrapping_add(u64::from(*b));
                    }
                }
                Value::Null => row_hash = row_hash.wrapping_mul(31).wrapping_add(7),
                _ => row_hash = row_hash.wrapping_mul(31).wrapping_add(13),
            }
        }
        acc ^= row_hash.rotate_left((idx % 63) as u32);
    }
    acc
}

fn run_workload(name: &str, state: &RelationalState, sql: &str, iters: usize) {
    let memory = ExecutionMemoryConfig::default();
    let limits = bench_limits();

    // Warmup
    let warm = execute_relational_query_sql_with_runtime(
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
    .expect("warmup query");
    let expected_digest = digest_rows(&warm.rows);

    let start = Instant::now();
    let mut last_digest = 0u64;
    for _ in 0..iters {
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
        .expect("bench query");
        last_digest = digest_rows(black_box(&out.rows));
        assert_eq!(last_digest, expected_digest);
    }
    let elapsed_ns = start.elapsed().as_nanos() as f64 / iters as f64;
    println!(
        "{{\"workload\":\"{name}\",\"ns_per_iter\":{elapsed_ns:.2},\"digest\":{last_digest}}}"
    );
}

fn main() {
    let state = build_dataset(20_000);
    run_workload(
        "group_by_64_groups_20k_rows",
        &state,
        "SELECT category, COUNT(*) AS cnt, SUM(amount) AS total, MIN(amount) AS lo, MAX(amount) AS hi FROM metrics GROUP BY category",
        10,
    );
    run_workload(
        "group_by_512_groups_20k_rows_having",
        &state,
        "SELECT category, region, COUNT(*) AS cnt, SUM(amount) AS total, COUNT(DISTINCT tag) AS tags FROM metrics GROUP BY category, region HAVING COUNT(*) > 10",
        10,
    );
    run_workload(
        "ungrouped_aggregate_20k_rows",
        &state,
        "SELECT COUNT(*) AS cnt, COUNT(tag) AS tagged, COUNT(DISTINCT tag) AS distinct_tags, SUM(amount) AS total FROM metrics HAVING COUNT(*) > 0",
        15,
    );
}
