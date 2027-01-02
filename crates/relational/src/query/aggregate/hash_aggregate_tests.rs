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
fn hash_buckets_preserve_full_key_equality_across_collisions_and_growth() {
    use super::InMemoryHashAggregate;
    use hawdb_executor::QueryMemoryLedger;

    let memory = ExecutionMemoryConfig::default();
    let ledger = QueryMemoryLedger::new(memory.query_memory_bytes);
    // Test 1-column keys (NULL, empty text, int 0) and cross-arity rejection.
    let mut single = InMemoryHashAggregate::new(1, &[], &memory, &ledger);
    let single_keys = [
        vec![RelationalValue::Null],
        vec![RelationalValue::Text(String::new())],
        vec![RelationalValue::BigInt(0)],
    ];
    for (index, key) in single_keys.iter().enumerate() {
        let refs = key.iter().collect::<Vec<_>>();
        assert_eq!(single.find_entry(u64::MAX, &refs), None);
        let slot = single.key_arena.push_group(key.iter().cloned());
        assert_eq!(slot, index);
        single.entries.push(None);
        single.insert_bucket(u64::MAX, slot);
    }
    for (index, key) in single_keys.iter().enumerate() {
        let refs = key.iter().collect::<Vec<_>>();
        assert_eq!(single.find_entry(u64::MAX, &refs), Some(index));
    }
    assert_eq!(
        single.find_entry(u64::MAX, &[&RelationalValue::Null, &RelationalValue::Null]),
        None
    );

    // Test 2-column keys across complete hash collisions and growth.
    let mut aggregate = InMemoryHashAggregate::new(2, &[], &memory, &ledger);
    let mut keys = vec![
        vec![RelationalValue::Null, RelationalValue::Null],
        vec![
            RelationalValue::Text(String::new()),
            RelationalValue::BigInt(0),
        ],
    ];
    keys.extend((0..256).map(|index| {
        vec![
            RelationalValue::Text(format!("group-\u{e9}-{index}")),
            RelationalValue::BigInt(index),
        ]
    }));
    // Force complete hash collisions as well as distinct hashes across table
    // growth. Lookup must still distinguish NULLs, types and key arity.
    let hash_for = |index: usize| {
        if index.is_multiple_of(3) || index < 4 {
            u64::MAX
        } else {
            index as u64
        }
    };
    for (index, key) in keys.iter().enumerate() {
        let refs = key.iter().collect::<Vec<_>>();
        assert_eq!(aggregate.find_entry(hash_for(index), &refs), None);
        let slot = aggregate.key_arena.push_group(key.iter().cloned());
        assert_eq!(slot, index);
        aggregate.entries.push(None);
        aggregate.insert_bucket(hash_for(index), slot);
    }
    for (index, key) in keys.iter().enumerate() {
        let refs = key.iter().collect::<Vec<_>>();
        assert_eq!(aggregate.find_entry(hash_for(index), &refs), Some(index));
    }
    assert_eq!(
        aggregate.find_entry(u64::MAX, &[&RelationalValue::BigInt(-1)]),
        None
    );
    assert_eq!(aggregate.entries.len(), keys.len());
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

#[test]
fn in_memory_hash_aggregate_matches_spill_limit_offset_having_error_boundaries() {
    let state = RelationalState::default();
    let schema = RelationalTableSchema {
        materialized_view: None,
        name: "err_groups".to_string(),
        columns: vec![
            RelationalColumnSchema {
                name: "id".to_string(),
                scalar_type: RelationalScalarType::BigInt,
                nullable: false,
                default: None,
            },
            RelationalColumnSchema {
                name: "g".to_string(),
                scalar_type: RelationalScalarType::BigInt,
                nullable: false,
                default: None,
            },
            RelationalColumnSchema {
                name: "v".to_string(),
                scalar_type: RelationalScalarType::BigInt,
                nullable: false,
                default: None,
            },
            RelationalColumnSchema {
                name: "active".to_string(),
                scalar_type: RelationalScalarType::Boolean,
                nullable: false,
                default: None,
            },
        ],
        primary_key: vec!["id".to_string()],
        unique_constraints: Vec::new(),
        foreign_keys: Vec::new(),
        indexes: Vec::new(),
    };
    // Insert rows with group 3 first so hash insertion encounters the erroring
    // group before groups 1 and 2:
    // - group 1: valid sum = 10 (COUNT(*) = 1)
    // - group 2: valid sum = 30 (COUNT(*) = 2)
    // - group 3: overflows BIGINT sum (i64::MAX + 1)
    let mut rows = vec![
        RelationalRow::new(vec![
            RelationalValue::BigInt(1),
            RelationalValue::BigInt(3),
            RelationalValue::BigInt(i64::MAX),
            RelationalValue::Boolean(true),
        ]),
        RelationalRow::new(vec![
            RelationalValue::BigInt(2),
            RelationalValue::BigInt(3),
            RelationalValue::BigInt(1),
            RelationalValue::Boolean(true),
        ]),
        RelationalRow::new(vec![
            RelationalValue::BigInt(3),
            RelationalValue::BigInt(2),
            RelationalValue::BigInt(12),
            RelationalValue::Boolean(true),
        ]),
        RelationalRow::new(vec![
            RelationalValue::BigInt(4),
            RelationalValue::BigInt(2),
            RelationalValue::BigInt(18),
            RelationalValue::Boolean(true),
        ]),
        RelationalRow::new(vec![
            RelationalValue::BigInt(5),
            RelationalValue::BigInt(1),
            RelationalValue::BigInt(10),
            RelationalValue::Boolean(true),
        ]),
    ];
    // Add enough higher-key filler groups so the 8 KiB spill budget forces the
    // hash path to fall back to SortExec while still fitting a single group in
    // the sort-based RelationalAggregateExec.
    for extra in 0_i64..16 {
        rows.push(RelationalRow::new(vec![
            RelationalValue::BigInt(100 + extra),
            RelationalValue::BigInt(10 + extra),
            RelationalValue::BigInt(1),
            RelationalValue::Boolean(true),
        ]));
    }
    let state = state
        .stage_transaction(
            RelationalTransaction {
                writes: vec![
                    RelationalWrite::CreateTable(schema),
                    RelationalWrite::Insert {
                        table: "err_groups".to_string(),
                        rows,
                        mode: RelationalInsertMode::Error,
                    },
                ],
            },
            RelationalMutationLimits::default(),
            RelationalOverflowConfig::default(),
        )
        .expect("seed err_groups fixture");

    let in_memory_cfg = ExecutionMemoryConfig::default();
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let spill_dir = std::env::temp_dir().join(format!(
        "hawdb-hash-agg-err-boundary-{}-{nanos}",
        std::process::id()
    ));
    let spilled_cfg = ExecutionMemoryConfig {
        blocking_operator_bytes: NonZeroUsize::new(8 * 1024).unwrap(),
        min_spill_free_bytes: std::num::NonZeroU64::MIN,
        spill_directory: spill_dir.clone(),
        ..ExecutionMemoryConfig::default()
    };

    let run = |sql: &str, cfg: &ExecutionMemoryConfig| {
        execute_relational_query_sql_with_runtime(
            sql,
            &[],
            &state,
            RelationalQueryReadModes::new(
                RelationalIndexReadMode::Materialized,
                RelationalRowReadMode::CanonicalMemory,
            ),
            wide_limits(),
            cfg,
            None,
        )
    };

    // Cases that stop before reaching group 3 must succeed identically on both paths.
    for (sql, expected_group, expected_sum) in [
        (
            "SELECT g, SUM(v) AS total FROM err_groups GROUP BY g LIMIT 1",
            1_i64,
            10_i64,
        ),
        (
            "SELECT g, SUM(v) FILTER (WHERE active = TRUE) AS total FROM err_groups GROUP BY g LIMIT 1",
            1_i64,
            10_i64,
        ),
        (
            "SELECT g, SUM(v) AS total FROM err_groups GROUP BY g HAVING COUNT(*) >= 2 LIMIT 1",
            2_i64,
            30_i64,
        ),
        (
            "SELECT g, SUM(v) AS total FROM err_groups GROUP BY g LIMIT 1 OFFSET 1",
            2_i64,
            30_i64,
        ),
    ] {
        let fast = run(sql, &in_memory_cfg).expect("hash path must succeed before erroring group");
        let spill = run(sql, &spilled_cfg).expect("spill path must succeed before erroring group");
        assert!(fast
            .blocking_operator_memory_reports
            .iter()
            .all(|report| report.operator != "SortExec"));
        assert!(spill
            .blocking_operator_memory_reports
            .iter()
            .any(|report| report.operator == "SortExec"));
        assert_eq!(fast.rows.as_slice(), spill.rows.as_slice(), "{sql}");
        assert_eq!(fast.rows.len(), 1);
        assert_eq!(fast.rows[0]["g"], Value::Int(expected_group));
        assert_eq!(fast.rows[0]["total"], Value::Int(expected_sum));
    }

    // LIMIT 0 stops at group 1 before group 3 on both paths.
    let fast_zero = run(
        "SELECT g, SUM(v) AS total FROM err_groups GROUP BY g LIMIT 0",
        &in_memory_cfg,
    )
    .expect("hash path LIMIT 0 must succeed when first group succeeds");
    let spill_zero = run(
        "SELECT g, SUM(v) AS total FROM err_groups GROUP BY g LIMIT 0",
        &spilled_cfg,
    )
    .expect("spill path LIMIT 0 must succeed when first group succeeds");
    assert!(fast_zero.rows.is_empty());
    assert!(spill_zero.rows.is_empty());

    // Cases that reach group 3 (unbounded or OFFSET 2 LIMIT 1) must fail identically on both paths.
    for sql in [
        "SELECT g, SUM(v) AS total FROM err_groups GROUP BY g",
        "SELECT g, SUM(v) AS total FROM err_groups GROUP BY g LIMIT 1 OFFSET 2",
        "SELECT g, SUM(v) FILTER (WHERE active = TRUE) AS total FROM err_groups GROUP BY g LIMIT 1 OFFSET 2",
    ] {
        let fast_err = run(sql, &in_memory_cfg).expect_err("hash path must error at group 3");
        let spill_err = run(sql, &spilled_cfg).expect_err("spill path must error at group 3");
        assert_eq!(fast_err.to_string(), spill_err.to_string(), "{sql}");
    }

    let _ = std::fs::remove_dir_all(&spill_dir);
}

#[test]
fn wide_composite_key_33rd_group_charges_new_slab_and_spills_under_tight_budget() {
    let build_state = |groups: i64| {
        let mut columns = vec![RelationalColumnSchema {
            name: "id".to_string(),
            scalar_type: RelationalScalarType::BigInt,
            nullable: false,
            default: None,
        }];
        for idx in 0..8 {
            columns.push(RelationalColumnSchema {
                name: format!("k{idx}"),
                scalar_type: RelationalScalarType::BigInt,
                nullable: false,
                default: None,
            });
        }
        columns.push(RelationalColumnSchema {
            name: "v".to_string(),
            scalar_type: RelationalScalarType::BigInt,
            nullable: false,
            default: None,
        });
        let schema = RelationalTableSchema {
            materialized_view: None,
            name: "wide_groups".to_string(),
            columns,
            primary_key: vec!["id".to_string()],
            unique_constraints: Vec::new(),
            foreign_keys: Vec::new(),
            indexes: Vec::new(),
        };
        let mut rows = Vec::with_capacity(usize::try_from(groups).expect("non-negative groups"));
        for g in 0..groups {
            let mut values = vec![RelationalValue::BigInt(g)];
            for idx in 0..8_i64 {
                values.push(RelationalValue::BigInt(g * 10 + idx));
            }
            values.push(RelationalValue::BigInt(g + 1));
            rows.push(RelationalRow::new(values));
        }
        let writes = vec![
            RelationalWrite::CreateTable(schema),
            RelationalWrite::Insert {
                table: "wide_groups".to_string(),
                rows,
                mode: RelationalInsertMode::Error,
            },
        ];
        RelationalState::default()
            .stage_transaction(
                RelationalTransaction { writes },
                RelationalMutationLimits::default(),
                RelationalOverflowConfig::default(),
            )
            .expect("stage wide_groups")
    };

    let sql = "SELECT k0, k1, k2, k3, k4, k5, k6, k7, SUM(v) AS total \
               FROM wide_groups GROUP BY k0, k1, k2, k3, k4, k5, k6, k7";
    let wide_cfg = ExecutionMemoryConfig::default();
    let run = |state: &RelationalState, memory: &ExecutionMemoryConfig| {
        execute_relational_query_sql_with_runtime(
            sql,
            &[],
            state,
            RelationalQueryReadModes::new(
                RelationalIndexReadMode::Materialized,
                RelationalRowReadMode::CanonicalMemory,
            ),
            wide_limits(),
            memory,
            None,
        )
        .expect("execute wide composite group by")
    };
    let agg_peak = |out: &crate::query::RelationalQueryOutput| {
        out.blocking_operator_memory_reports
            .iter()
            .find(|r| r.operator == "RelationalAggregateExec")
            .expect("RelationalAggregateExec report")
            .peak_tracked_bytes
    };

    let state32 = build_state(32);
    let state33 = build_state(33);
    let state34 = build_state(34);
    let out32 = run(&state32, &wide_cfg);
    let out33 = run(&state33, &wide_cfg);
    let out34 = run(&state34, &wide_cfg);
    let peak32 = agg_peak(&out32);
    let peak33 = agg_peak(&out33);
    let peak34 = agg_peak(&out34);

    // Group 33 starts chunk 6 (capacity 32 groups): peak must jump by at least
    // 32 * 8 * size_of::<RelationalValue>() for the wide composite key slab.
    let key_stride_bytes = 8 * std::mem::size_of::<RelationalValue>();
    let expected_key_slab = 32 * key_stride_bytes;
    assert!(
        peak33.saturating_sub(peak32) >= expected_key_slab,
        "33rd group must charge the full 32-slot wide key slab: peak32={peak32}, peak33={peak33}, expected_key_slab={expected_key_slab}"
    );
    // Group 34 fills an already-charged slot in chunk 6 and must not double-charge
    // the 32-slot slab (nor re-charge the 8-column RelationalValue stride).
    let delta34 = peak34.saturating_sub(peak33);
    assert!(
        delta34 < expected_key_slab / 4,
        "34th group must not re-charge slab backing storage: delta34={delta34}, expected_key_slab={expected_key_slab}"
    );

    // Tight budget where 33 logical groups fit (peak32 + 1 logical group) but
    // the newly allocated 32-slot slab at group 33 does not -> must spill to SortExec.
    let tight_budget = peak32 + delta34 + key_stride_bytes + 256;
    assert!(
        tight_budget < peak33,
        "tight budget ({tight_budget}) must lie between 33 logical groups and peak33 ({peak33})"
    );
    let spill_dir =
        std::env::temp_dir().join(format!("hawdb-hash-agg-slab-budget-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&spill_dir);
    let tight_cfg = ExecutionMemoryConfig {
        blocking_operator_bytes: NonZeroUsize::new(tight_budget).unwrap(),
        max_spill_bytes: NonZeroU64::new(4 * 1024 * 1024).unwrap(),
        max_spill_runs: NonZeroUsize::new(64).unwrap(),
        max_total_spill_bytes: NonZeroU64::new(8 * 1024 * 1024).unwrap(),
        max_total_spill_runs: NonZeroUsize::new(128).unwrap(),
        min_spill_free_bytes: NonZeroU64::new(1).unwrap(),
        spill_directory: spill_dir.clone(),
        ..ExecutionMemoryConfig::default()
    };
    let spilled33 = run(&state33, &tight_cfg);
    assert!(
        spilled33
            .blocking_operator_memory_reports
            .iter()
            .any(|report| report.operator == "SortExec"),
        "expected tight budget at 33rd group slab jump to fall back to SortExec"
    );
    assert_eq!(spilled33.rows.as_slice(), out33.rows.as_slice());
    let _ = std::fs::remove_dir_all(&spill_dir);
}
