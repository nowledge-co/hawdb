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

use std::num::{NonZeroU64, NonZeroUsize};

use hawdb_core::Value;
use hawdb_executor::ExecutionMemoryConfig;
use hawdb_storage::relational::{
    RelationalColumnSchema, RelationalHydrationBudget, RelationalIndexReadLimits,
    RelationalInsertMode, RelationalMutationLimits, RelationalOverflowConfig, RelationalRow,
    RelationalRowPageSnapshotReadLimits, RelationalScalarType, RelationalState,
    RelationalTableSchema, RelationalTransaction, RelationalValue, RelationalWrite,
};

use crate::index_access::RelationalIndexReadMode;
use crate::query::{
    execute_relational_query_sql_with_runtime, RelationalQueryLimits, RelationalQueryReadModes,
};
use crate::row_access::RelationalRowReadMode;

fn grouped_fixture(row_count: i64, distinct_groups: i64) -> RelationalState {
    let state = RelationalState::default();
    let schema = RelationalTableSchema {
        materialized_view: None,
        name: "events".to_string(),
        columns: vec![
            RelationalColumnSchema {
                name: "id".to_string(),
                scalar_type: RelationalScalarType::BigInt,
                nullable: false,
                default: None,
            },
            RelationalColumnSchema {
                name: "bucket".to_string(),
                scalar_type: RelationalScalarType::Text,
                nullable: true,
                default: None,
            },
            RelationalColumnSchema {
                name: "region".to_string(),
                scalar_type: RelationalScalarType::BigInt,
                nullable: true,
                default: None,
            },
            RelationalColumnSchema {
                name: "amount".to_string(),
                scalar_type: RelationalScalarType::BigInt,
                nullable: true,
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
            let bucket = if id % 13 == 0 {
                RelationalValue::Null
            } else {
                RelationalValue::Text(format!("b-{:03}", id % distinct_groups))
            };
            let region = if id % 11 == 0 {
                RelationalValue::Null
            } else {
                RelationalValue::BigInt(id % 5)
            };
            let amount = if id % 7 == 0 {
                RelationalValue::Null
            } else {
                RelationalValue::BigInt((id * 17) % 100 - 20)
            };
            let tag = if id % 9 == 0 {
                RelationalValue::Null
            } else {
                RelationalValue::Text(format!("t-{}", id % 7))
            };
            RelationalRow::new(vec![
                RelationalValue::BigInt(id),
                bucket,
                region,
                amount,
                tag,
            ])
        })
        .collect();
    state
        .stage_transaction(
            RelationalTransaction {
                writes: vec![
                    RelationalWrite::CreateTable(schema),
                    RelationalWrite::Insert {
                        table: "events".to_string(),
                        rows,
                        mode: RelationalInsertMode::Error,
                    },
                ],
            },
            RelationalMutationLimits::default(),
            RelationalOverflowConfig::default(),
        )
        .expect("seed grouped fixture")
}

fn spill_memory_config(label: &str, blocking_bytes: usize) -> ExecutionMemoryConfig {
    let dir = std::env::temp_dir().join(format!(
        "hawdb-hash-agg-{label}-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .expect("system clock")
            .as_nanos()
    ));
    ExecutionMemoryConfig {
        blocking_operator_bytes: NonZeroUsize::new(blocking_bytes).expect("non-zero budget"),
        min_spill_free_bytes: NonZeroU64::MIN,
        spill_directory: dir,
        ..ExecutionMemoryConfig::default()
    }
}

fn wide_limits() -> RelationalQueryLimits {
    RelationalQueryLimits {
        max_output_rows: 10_000,
        max_intermediate_rows: 10_000,
        max_output_payload_bytes: 16 * 1024 * 1024,
        max_candidate_work: 50_000,
        hydration: RelationalHydrationBudget::default(),
        index_read: RelationalIndexReadLimits::default(),
        row_read: RelationalRowPageSnapshotReadLimits::default(),
    }
}

#[test]
fn in_memory_hash_aggregate_matches_spilled_sort_aggregate_order_and_values() {
    let state = grouped_fixture(320, 48);
    let in_memory_cfg = ExecutionMemoryConfig::default();
    let spilled_cfg = spill_memory_config("parity", 24 * 1024);

    let queries = [
        "SELECT bucket, COUNT(*) AS rows, COUNT(amount) AS non_null_amt, COUNT(DISTINCT tag) AS distinct_tags, SUM(amount) AS total, MIN(amount) AS lo, MAX(amount) AS hi FROM events GROUP BY bucket",
        "SELECT bucket, region, COUNT(*) AS rows, SUM(amount) AS total FROM events GROUP BY bucket, region HAVING COUNT(*) >= 2",
        "SELECT bucket, COUNT(*) AS rows FROM events GROUP BY bucket HAVING COUNT(*) > 1 LIMIT 10 OFFSET 3",
    ];

    for sql in queries {
        let in_memory = execute_relational_query_sql_with_runtime(
            sql,
            &[],
            &state,
            RelationalQueryReadModes::new(
                RelationalIndexReadMode::Materialized,
                RelationalRowReadMode::CanonicalMemory,
            ),
            wide_limits(),
            &in_memory_cfg,
            None,
        )
        .expect("in-memory hash aggregate");

        let spilled = execute_relational_query_sql_with_runtime(
            sql,
            &[],
            &state,
            RelationalQueryReadModes::new(
                RelationalIndexReadMode::Materialized,
                RelationalRowReadMode::CanonicalMemory,
            ),
            wide_limits(),
            &spilled_cfg,
            None,
        )
        .expect("spilled sort fallback aggregate");

        assert!(
            in_memory
                .blocking_operator_memory_reports
                .iter()
                .all(|report| report.operator != "SortExec"),
            "expected pure in-memory hash aggregation for {sql}"
        );
        assert!(
            spilled
                .blocking_operator_memory_reports
                .iter()
                .any(|report| report.operator == "SortExec"),
            "expected SortExec fallback under tight budget for {sql}"
        );
        assert_eq!(
            in_memory.rows.as_slice(),
            spilled.rows.as_slice(),
            "in-memory hash aggregate must match spilled sort aggregate row-for-row for {sql}"
        );
    }

    // Verify NULL group key is emitted last (NULLS LAST) matching RelationalSortKey.
    let single_key = execute_relational_query_sql_with_runtime(
        "SELECT bucket, COUNT(*) AS rows FROM events GROUP BY bucket",
        &[],
        &state,
        RelationalQueryReadModes::new(
            RelationalIndexReadMode::Materialized,
            RelationalRowReadMode::CanonicalMemory,
        ),
        wide_limits(),
        &in_memory_cfg,
        None,
    )
    .expect("single-key grouped aggregate");
    assert_eq!(
        single_key.rows.last().expect("non-empty grouped output")["bucket"],
        Value::Null
    );

    let _ = std::fs::remove_dir_all(&spilled_cfg.spill_directory);
}

#[test]
fn in_memory_hash_aggregate_handles_empty_table_and_ungrouped_fast_path() {
    let state = grouped_fixture(0, 8);
    let memory = ExecutionMemoryConfig::default();

    let empty_grouped = execute_relational_query_sql_with_runtime(
        "SELECT bucket, COUNT(*) AS rows FROM events GROUP BY bucket",
        &[],
        &state,
        RelationalQueryReadModes::new(
            RelationalIndexReadMode::Materialized,
            RelationalRowReadMode::CanonicalMemory,
        ),
        wide_limits(),
        &memory,
        None,
    )
    .expect("empty grouped aggregate");
    assert!(empty_grouped.rows.is_empty());

    let non_empty = grouped_fixture(64, 8);
    let ungrouped = execute_relational_query_sql_with_runtime(
        "SELECT COUNT(*) AS total, COUNT(tag) AS tagged, COUNT(DISTINCT tag) AS distinct_tags, SUM(amount) AS sum_amt, MIN(amount) AS min_amt, MAX(amount) AS max_amt FROM events HAVING COUNT(*) > 0",
        &[],
        &non_empty,
        RelationalQueryReadModes::new(
            RelationalIndexReadMode::Materialized,
            RelationalRowReadMode::CanonicalMemory,
        ),
        wide_limits(),
        &memory,
        None,
    )
    .expect("ungrouped aggregate");
    assert_eq!(ungrouped.rows.len(), 1);
    assert_eq!(ungrouped.rows[0]["total"], Value::Int(64));
    assert_eq!(ungrouped.rows[0]["distinct_tags"], Value::Int(7));
}

#[test]
fn in_memory_hash_aggregate_preserves_single_group_memory_refusal() {
    let state = RelationalState::default();
    let schema = RelationalTableSchema {
        materialized_view: None,
        name: "wide_group".to_string(),
        columns: vec![
            RelationalColumnSchema {
                name: "id".to_string(),
                scalar_type: RelationalScalarType::BigInt,
                nullable: false,
                default: None,
            },
            RelationalColumnSchema {
                name: "bucket".to_string(),
                scalar_type: RelationalScalarType::BigInt,
                nullable: false,
                default: None,
            },
            RelationalColumnSchema {
                name: "body".to_string(),
                scalar_type: RelationalScalarType::Text,
                nullable: false,
                default: None,
            },
        ],
        primary_key: vec!["id".to_string()],
        unique_constraints: Vec::new(),
        foreign_keys: Vec::new(),
        indexes: Vec::new(),
    };
    let rows = (0..16)
        .map(|id| {
            RelationalRow::new(vec![
                RelationalValue::BigInt(id),
                RelationalValue::BigInt(1),
                RelationalValue::Text(format!("{id:04}-{}", "x".repeat(1024))),
            ])
        })
        .collect();
    let state = state
        .stage_transaction(
            RelationalTransaction {
                writes: vec![
                    RelationalWrite::CreateTable(schema),
                    RelationalWrite::Insert {
                        table: "wide_group".to_string(),
                        rows,
                        mode: RelationalInsertMode::Error,
                    },
                ],
            },
            RelationalMutationLimits::default(),
            RelationalOverflowConfig::default(),
        )
        .expect("seed wide_group fixture");

    let memory = ExecutionMemoryConfig {
        blocking_operator_bytes: NonZeroUsize::new(4096).expect("non-zero budget"),
        ..ExecutionMemoryConfig::default()
    };
    let err = execute_relational_query_sql_with_runtime(
        "SELECT bucket, COUNT(DISTINCT body) AS distinct_bodies FROM wide_group GROUP BY bucket",
        &[],
        &state,
        RelationalQueryReadModes::new(
            RelationalIndexReadMode::Materialized,
            RelationalRowReadMode::CanonicalMemory,
        ),
        wide_limits(),
        &memory,
        None,
    )
    .expect_err("single group exceeding blocking_operator_bytes must fail");
    assert!(
        err.to_string()
            .contains("RelationalAggregateExec state exceeds blocking_operator_bytes 4096"),
        "unexpected error: {err}"
    );
}
