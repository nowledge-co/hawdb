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
use hawdb_optimizer::RelationalJoinEnumerationConfig;
use hawdb_relational::index_access::RelationalIndexReadMode;
use hawdb_relational::query::{
    execute_prepared_relational_query_with_resources, RelationalQueryLimits,
    RelationalQueryReadModes, RelationalQueryResourceContext,
};
use hawdb_relational::row_access::RelationalRowReadMode;
use hawdb_sql::RelationalPlanTemplateCache;
use hawdb_storage::relational::{
    RelationalColumnSchema, RelationalHydrationBudget, RelationalIndexReadLimits,
    RelationalIndexSchema, RelationalInsertMode, RelationalMutationLimits,
    RelationalOverflowConfig, RelationalRow, RelationalRowPageSnapshotReadLimits,
    RelationalScalarType, RelationalState, RelationalTableSchema, RelationalTransaction,
    RelationalValue, RelationalWrite,
};

fn build_dataset() -> RelationalState {
    let items_schema = RelationalTableSchema {
        materialized_view: None,
        name: "items".to_string(),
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
                name: "amount".to_string(),
                scalar_type: RelationalScalarType::BigInt,
                nullable: false,
                default: None,
            },
            RelationalColumnSchema {
                name: "tag".to_string(),
                scalar_type: RelationalScalarType::Text,
                nullable: false,
                default: None,
            },
        ],
        primary_key: vec!["id".to_string()],
        unique_constraints: Vec::new(),
        foreign_keys: Vec::new(),
        indexes: vec![RelationalIndexSchema {
            name: "idx_items_cat_amount".to_string(),
            columns: vec!["category".to_string(), "amount".to_string()],
            unique: false,
            included_columns: Vec::new(),
            predicate: None,
        }],
    };
    let items_rows = (0..4_000i64)
        .map(|id| {
            RelationalRow::new(vec![
                RelationalValue::BigInt(id),
                RelationalValue::Text(format!("cat-{:02}", id % 16)),
                RelationalValue::BigInt((id * 37) % 10_000),
                RelationalValue::Text(format!("tag-{}", id % 32)),
            ])
        })
        .collect();

    let left_schema = RelationalTableSchema {
        materialized_view: None,
        name: "left_items".to_string(),
        columns: vec![
            RelationalColumnSchema {
                name: "id".to_string(),
                scalar_type: RelationalScalarType::BigInt,
                nullable: false,
                default: None,
            },
            RelationalColumnSchema {
                name: "join_key".to_string(),
                scalar_type: RelationalScalarType::BigInt,
                nullable: false,
                default: None,
            },
            RelationalColumnSchema {
                name: "active".to_string(),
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
        ],
        primary_key: vec!["id".to_string()],
        unique_constraints: Vec::new(),
        foreign_keys: Vec::new(),
        indexes: Vec::new(),
    };
    let left_rows = (0..3_000i64)
        .map(|id| {
            RelationalRow::new(vec![
                RelationalValue::BigInt(id),
                RelationalValue::BigInt(id % 500),
                RelationalValue::BigInt(if id % 10 == 0 { 1 } else { 0 }),
                RelationalValue::BigInt(id * 3),
            ])
        })
        .collect();

    let right_schema = RelationalTableSchema {
        materialized_view: None,
        name: "right_items".to_string(),
        columns: vec![
            RelationalColumnSchema {
                name: "id".to_string(),
                scalar_type: RelationalScalarType::BigInt,
                nullable: false,
                default: None,
            },
            RelationalColumnSchema {
                name: "join_key".to_string(),
                scalar_type: RelationalScalarType::BigInt,
                nullable: false,
                default: None,
            },
            RelationalColumnSchema {
                name: "tier".to_string(),
                scalar_type: RelationalScalarType::BigInt,
                nullable: false,
                default: None,
            },
            RelationalColumnSchema {
                name: "label".to_string(),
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
    let right_rows = (0..3_000i64)
        .map(|id| {
            RelationalRow::new(vec![
                RelationalValue::BigInt(id),
                RelationalValue::BigInt(id % 500),
                RelationalValue::BigInt(if id % 10 == 0 { 1 } else { 0 }),
                if id % 4 == 0 {
                    RelationalValue::Null
                } else {
                    RelationalValue::Text(format!("lbl-{id}"))
                },
            ])
        })
        .collect();

    RelationalState::default()
        .stage_transaction(
            RelationalTransaction {
                writes: vec![
                    RelationalWrite::CreateTable(items_schema),
                    RelationalWrite::Insert {
                        table: "items".to_string(),
                        rows: items_rows,
                        mode: RelationalInsertMode::Error,
                    },
                    RelationalWrite::CreateTable(left_schema),
                    RelationalWrite::Insert {
                        table: "left_items".to_string(),
                        rows: left_rows,
                        mode: RelationalInsertMode::Error,
                    },
                    RelationalWrite::CreateTable(right_schema),
                    RelationalWrite::Insert {
                        table: "right_items".to_string(),
                        rows: right_rows,
                        mode: RelationalInsertMode::Error,
                    },
                ],
            },
            RelationalMutationLimits::default(),
            RelationalOverflowConfig::default(),
        )
        .expect("seed benchmark dataset")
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
        let mut h = (idx as u64).wrapping_mul(0x9e37_79b9_7f4a_7c15);
        for (k, v) in row.iter() {
            for b in k.as_bytes() {
                h = h.wrapping_mul(31).wrapping_add(u64::from(*b));
            }
            match v {
                Value::Int(n) => h = h.wrapping_mul(31).wrapping_add(*n as u64),
                Value::String(s) => {
                    for b in s.as_bytes() {
                        h = h.wrapping_mul(31).wrapping_add(u64::from(*b));
                    }
                }
                Value::Null => h = h.wrapping_mul(31).wrapping_add(7),
                _ => h = h.wrapping_mul(31).wrapping_add(13),
            }
        }
        acc ^= h.rotate_left((idx % 63) as u32);
    }
    acc
}

fn run_oltp_cached(state: &RelationalState) {
    let cache = RelationalPlanTemplateCache::new(Some(32));
    let memory = ExecutionMemoryConfig::default();
    let limits = bench_limits();
    let sql = "SELECT id, category, amount, tag FROM items WHERE id = $1";

    // Warmup
    let mut expected = 0u64;
    for id in 0..200i64 {
        let prepared = cache.prepare(sql).expect("prepare");
        let out = execute_prepared_relational_query_with_resources(
            prepared,
            &[Value::Int(id)],
            state,
            RelationalQueryReadModes::new(
                RelationalIndexReadMode::Materialized,
                RelationalRowReadMode::CanonicalMemory,
            ),
            RelationalQueryResourceContext::new(
                RelationalJoinEnumerationConfig::default(),
                limits,
                &memory,
                None,
            ),
        )
        .expect("execute");
        expected ^= digest_rows(&out.rows).rotate_left((id % 63) as u32);
    }

    let iters = 10usize;
    let start = Instant::now();
    let mut last_digest = 0u64;
    for _ in 0..iters {
        let mut d = 0u64;
        for id in 0..200i64 {
            let prepared = cache.prepare(sql).expect("prepare");
            let out = execute_prepared_relational_query_with_resources(
                prepared,
                &[Value::Int(id)],
                state,
                RelationalQueryReadModes::new(
                    RelationalIndexReadMode::Materialized,
                    RelationalRowReadMode::CanonicalMemory,
                ),
                RelationalQueryResourceContext::new(
                    RelationalJoinEnumerationConfig::default(),
                    limits,
                    &memory,
                    None,
                ),
            )
            .expect("execute");
            d ^= digest_rows(black_box(&out.rows)).rotate_left((id % 63) as u32);
        }
        assert_eq!(d, expected);
        last_digest = d;
    }
    let elapsed_ns = start.elapsed().as_nanos() as f64 / iters as f64;
    println!(
        "{{\"workload\":\"oltp_pk_point_get_cached_x200\",\"ns_per_iter\":{elapsed_ns:.2},\"digest\":{last_digest}}}"
    );
}

fn run_single_sql(name: &str, state: &RelationalState, sql: &str, params: &[Value], iters: usize) {
    let cache = RelationalPlanTemplateCache::new(Some(32));
    let memory = ExecutionMemoryConfig::default();
    let limits = bench_limits();

    let warm_prepared = cache.prepare(sql).expect("prepare warm");
    let warm = execute_prepared_relational_query_with_resources(
        warm_prepared,
        params,
        state,
        RelationalQueryReadModes::new(
            RelationalIndexReadMode::Materialized,
            RelationalRowReadMode::CanonicalMemory,
        ),
        RelationalQueryResourceContext::new(
            RelationalJoinEnumerationConfig::default(),
            limits,
            &memory,
            None,
        ),
    )
    .expect("execute warm");
    let expected_digest = digest_rows(&warm.rows);

    let start = Instant::now();
    let mut last_digest = 0u64;
    for _ in 0..iters {
        let prepared = cache.prepare(sql).expect("prepare");
        let out = execute_prepared_relational_query_with_resources(
            prepared,
            params,
            state,
            RelationalQueryReadModes::new(
                RelationalIndexReadMode::Materialized,
                RelationalRowReadMode::CanonicalMemory,
            ),
            RelationalQueryResourceContext::new(
                RelationalJoinEnumerationConfig::default(),
                limits,
                &memory,
                None,
            ),
        )
        .expect("execute");
        last_digest = digest_rows(black_box(&out.rows));
        assert_eq!(last_digest, expected_digest);
    }
    let elapsed_ns = start.elapsed().as_nanos() as f64 / iters as f64;
    println!(
        "{{\"workload\":\"{name}\",\"ns_per_iter\":{elapsed_ns:.2},\"digest\":{last_digest}}}"
    );
}

fn main() {
    let state = build_dataset();
    run_oltp_cached(&state);
    run_single_sql(
        "ordered_index_projection_250_rows",
        &state,
        "SELECT id, category, amount, tag FROM items WHERE category = $1 ORDER BY amount ASC LIMIT 250",
        &[Value::String("cat-07".to_string())],
        40,
    );
    run_single_sql(
        "inner_join_where_pushdown_3k_x_3k",
        &state,
        "SELECT a.id AS aid, a.amount, b.id AS bid, b.label FROM left_items a INNER JOIN right_items b ON a.join_key = b.join_key WHERE a.active = 1 AND b.tier = 1",
        &[],
        15,
    );
    run_single_sql(
        "left_join_selective_left_filter_3k_x_3k",
        &state,
        "SELECT a.id AS aid, a.amount, b.label FROM left_items a LEFT JOIN right_items b ON a.join_key = b.join_key WHERE a.active = 1 AND b.label IS NULL",
        &[],
        15,
    );
}
