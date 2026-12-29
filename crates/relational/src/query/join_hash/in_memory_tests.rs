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

#[test]
fn duplicate_heavy_long_key_spill_transition_keeps_peak_memory_within_budget() {
    let mut state = RelationalState::default();
    state = apply_sql(
        state,
        "CREATE TABLE dup_left (id BIGINT PRIMARY KEY, long_key TEXT NOT NULL)",
    );
    state = apply_sql(
        state,
        "CREATE TABLE dup_right (id BIGINT PRIMARY KEY, long_key TEXT NOT NULL)",
    );

    let shared_long_key = "k".repeat(4096);
    let other_long_key = "z".repeat(4096);
    state = apply_sql(
        state,
        &format!(
            "INSERT INTO dup_left (id, long_key) VALUES (1, '{shared_long_key}'), (2, '{other_long_key}')"
        ),
    );

    // 40 duplicate build rows share one 4 KiB key: cloning the key per row during
    // spill transition would allocate ~160 KiB, far exceeding the 16 KiB blocking
    // budget and 32 KiB query budget below.
    let mut right_vals = Vec::new();
    for rid in 0..40_i64 {
        right_vals.push(format!("({rid}, '{shared_long_key}')"));
    }
    for rid in 40..48_i64 {
        right_vals.push(format!("({rid}, '{other_long_key}')"));
    }
    state = apply_sql(
        state,
        &format!(
            "INSERT INTO dup_right (id, long_key) VALUES {}",
            right_vals.join(", ")
        ),
    );

    let sql = "SELECT l.id AS lid, r.id AS rid FROM dup_left AS l INNER JOIN dup_right AS r ON r.long_key = l.long_key";
    let reference = run_join(&state, sql, &ExecutionMemoryConfig::default());
    assert_eq!(reference.rows.len(), 48);

    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let spill_dir = std::env::temp_dir().join(format!(
        "hawdb-hj-2205-dup-peak-{}-{nanos}",
        std::process::id()
    ));
    let blocking_budget = 16 * 1024;
    let query_budget = 32 * 1024;
    let tight_cfg = ExecutionMemoryConfig {
        query_memory_bytes: NonZeroUsize::new(query_budget).unwrap(),
        blocking_operator_bytes: NonZeroUsize::new(blocking_budget).unwrap(),
        batch_payload_bytes: NonZeroUsize::new(16 * 1024).unwrap(),
        min_spill_free_bytes: std::num::NonZeroU64::MIN,
        spill_directory: spill_dir.clone(),
        ..ExecutionMemoryConfig::default()
    };

    let spilled = run_join(&state, sql, &tight_cfg);
    assert_eq!(sorted_pairs(&reference), sorted_pairs(&spilled));
    let report = spilled
        .blocking_operator_memory_reports
        .iter()
        .find(|r| r.operator == "RelationalHashJoin")
        .expect("hash join report present");
    assert!(report.spilled_rows > 0);
    assert!(report.replay_rows > 0);
    assert!(
        report.peak_tracked_bytes <= blocking_budget,
        "hash join peak_tracked_bytes {} exceeded blocking_operator_bytes {}",
        report.peak_tracked_bytes,
        blocking_budget
    );

    let _ = std::fs::remove_dir_all(&spill_dir);
}

#[test]
fn many_bucket_many_row_spill_transition_retains_container_charges_until_freed() {
    let mut state = RelationalState::default();
    state = apply_sql(
        state,
        "CREATE TABLE mb_left (id BIGINT PRIMARY KEY, k BIGINT NOT NULL)",
    );
    state = apply_sql(
        state,
        "CREATE TABLE mb_right (id BIGINT PRIMARY KEY, k BIGINT NOT NULL, payload TEXT NOT NULL)",
    );

    // 80 distinct buckets x 4 rows = 320 build rows: exercises many-bucket
    // HashMap capacity growth and per-bucket Vec capacity while the spill
    // writer opens and writes mid-drain before containers are dropped.
    let left_vals: Vec<String> = (0..80_i64).map(|k| format!("({k}, {k})")).collect();
    state = apply_sql(
        state,
        &format!(
            "INSERT INTO mb_left (id, k) VALUES {}",
            left_vals.join(", ")
        ),
    );
    let mut right_vals = Vec::with_capacity(320);
    let mut rid = 0_i64;
    for k in 0..80_i64 {
        for dup in 0..4_i64 {
            right_vals.push(format!("({rid}, {k}, 'row-{k:03}-{dup}-payload-padding')"));
            rid += 1;
        }
    }
    state = apply_sql(
        state,
        &format!(
            "INSERT INTO mb_right (id, k, payload) VALUES {}",
            right_vals.join(", ")
        ),
    );

    let sql =
        "SELECT l.id AS lid, r.id AS rid FROM mb_left AS l INNER JOIN mb_right AS r ON r.k = l.k";
    let reference = run_join(&state, sql, &ExecutionMemoryConfig::default());
    assert_eq!(reference.rows.len(), 320);

    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let spill_dir = std::env::temp_dir().join(format!(
        "hawdb-hj-2205-many-bucket-{}-{nanos}",
        std::process::id()
    ));
    let blocking_budget = 24 * 1024;
    let query_budget = 40 * 1024;
    let tight_cfg = ExecutionMemoryConfig {
        query_memory_bytes: NonZeroUsize::new(query_budget).unwrap(),
        blocking_operator_bytes: NonZeroUsize::new(blocking_budget).unwrap(),
        batch_payload_bytes: NonZeroUsize::new(16 * 1024).unwrap(),
        min_spill_free_bytes: std::num::NonZeroU64::MIN,
        spill_directory: spill_dir.clone(),
        ..ExecutionMemoryConfig::default()
    };

    let spilled = run_join(&state, sql, &tight_cfg);
    assert_eq!(sorted_pairs(&reference), sorted_pairs(&spilled));
    let report = spilled
        .blocking_operator_memory_reports
        .iter()
        .find(|r| r.operator == "RelationalHashJoin")
        .expect("hash join report present");
    assert!(report.spilled_rows > 0);
    assert!(report.replay_rows > 0);
    assert!(
        report.peak_tracked_bytes <= blocking_budget,
        "many-bucket peak_tracked_bytes {} exceeded blocking_operator_bytes {}",
        report.peak_tracked_bytes,
        blocking_budget
    );

    let _ = std::fs::remove_dir_all(&spill_dir);
}

#[test]
fn in_memory_build_drain_retains_vec_and_hashmap_capacity_in_shared_ledger_until_dropped() {
    use super::*;
    use hawdb_executor::blocking::{AdmittedHashJoin, AdmittedHashJoinRecord};
    use hawdb_executor::QueryMemoryLedger;
    use hawdb_storage::relational::{RelationalKey, RelationalValue};

    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let spill_dir = std::env::temp_dir().join(format!(
        "hawdb-hj-2205-ledger-drain-{}-{nanos}",
        std::process::id()
    ));
    let blocking_budget = 24 * 1024;
    let memory = ExecutionMemoryConfig {
        query_memory_bytes: NonZeroUsize::new(blocking_budget).unwrap(),
        blocking_operator_bytes: NonZeroUsize::new(blocking_budget).unwrap(),
        batch_payload_bytes: NonZeroUsize::new(16 * 1024).unwrap(),
        min_spill_free_bytes: std::num::NonZeroU64::MIN,
        spill_directory: spill_dir.clone(),
        ..ExecutionMemoryConfig::default()
    };
    let ledger = QueryMemoryLedger::new(memory.query_memory_bytes);
    let mut build = InMemoryHashJoinBuild::new(&memory, &ledger);

    let mut inserted = 0usize;
    for idx in 0..256_usize {
        let key = RelationalKey(vec![RelationalValue::Text(format!(
            "bucket-{:04}-padding",
            idx / 4
        ))]);
        let row = BoundRow {
            bindings: Vec::new(),
        };
        let key_hash = build.hash_owned_key(&key);
        let charges = build.entry_charges(key_hash, &key, &row);
        if !build.can_insert(charges.total(), None) {
            break;
        }
        build.insert(key_hash, key, row, charges).unwrap();
        inserted += 1;
    }
    assert!(
        inserted >= 16,
        "expected many rows admitted before transition, got {inserted}"
    );
    assert!(build.table_capacity_charge > 0);
    assert!(build.table.len() >= 4);

    let InMemoryHashJoinBuild {
        mut table,
        table_capacity_charge,
        mut tracker,
        ..
    } = build;
    let mut join = AdmittedHashJoin::new(HASH_JOIN_OPERATOR_NAME, &memory, &ledger, None);
    join.begin_build_spill().unwrap();
    assert!(
        join.current_tracked_bytes() > 0,
        "spill writer must reserve tracked memory before containers are freed"
    );

    let mut combined_peak = tracker
        .used_bytes
        .saturating_add(join.current_tracked_bytes());
    let mut drained_rows = 0usize;
    for (_, slot) in table.drain() {
        let (buckets, collision_cap) = match slot {
            HashJoinSlot::Single(bucket) => (vec![bucket], 0),
            HashJoinSlot::Collided {
                buckets,
                capacity_charge,
            } => (buckets, capacity_charge),
        };
        for mut bucket in buckets {
            let hash = relational_hash_join_hash(&bucket.key);
            drop(bucket.key);
            tracker.release(bucket.key_charge);
            let bucket_vec_cap = bucket.vec_capacity_charge;
            assert!(
                bucket_vec_cap >= bucket.rows.capacity().saturating_mul(BUCKET_ROW_SLOT_BYTES),
                "bucket vec capacity must stay fully charged"
            );
            for (row, row_payload_charge) in bucket.rows.drain(..) {
                drop(row);
                tracker.release(row_payload_charge);
                // Both this bucket's Vec capacity and the HashMap table capacity
                // must remain charged in tracker and shared ledger while live.
                assert!(
                    tracker.used_bytes >= bucket_vec_cap.saturating_add(table_capacity_charge),
                    "container capacity released while Vec/HashMap still live: used={} vec_cap={} table_cap={}",
                    tracker.used_bytes,
                    bucket_vec_cap,
                    table_capacity_charge
                );
                join.push_build(AdmittedHashJoinRecord {
                    hash,
                    binding: ExecutorBinding::scalar(
                        HASH_JOIN_SPILL_BINDING_NAME,
                        Value::Binary(vec![drained_rows as u8; 48]),
                    ),
                })
                .unwrap();
                drained_rows += 1;
                combined_peak = combined_peak.max(
                    tracker
                        .used_bytes
                        .saturating_add(join.current_tracked_bytes()),
                );
                assert!(
                    ledger.snapshot().used_bytes <= blocking_budget,
                    "live shared ledger {} exceeded blocking budget {}",
                    ledger.snapshot().used_bytes,
                    blocking_budget
                );
            }
            drop(bucket.rows);
            tracker.release(bucket_vec_cap);
            assert!(tracker.used_bytes >= table_capacity_charge);
        }
        tracker.release(collision_cap);
    }
    assert_eq!(drained_rows, inserted);
    assert_eq!(tracker.used_bytes, table_capacity_charge);
    drop(table);
    tracker.release(table_capacity_charge);
    assert_eq!(tracker.used_bytes, 0);
    drop(tracker);
    drop(join);

    assert!(
        combined_peak <= blocking_budget,
        "combined build+spill peak {} exceeded blocking budget {}",
        combined_peak,
        blocking_budget
    );
    assert!(
        ledger.snapshot().peak_bytes <= blocking_budget,
        "shared ledger peak {} exceeded blocking budget {}",
        ledger.snapshot().peak_bytes,
        blocking_budget
    );
    assert_eq!(ledger.snapshot().used_bytes, 0);

    let _ = std::fs::remove_dir_all(&spill_dir);
}

#[test]
fn borrowed_probe_key_matches_owned_hash_composite_null_cross_domain_collision_and_errors() {
    use super::*;
    use crate::query::access::{hash_relational_key_for_probe, ProbeJoinKey, ProbeValue};
    use hawdb_core::sql_timestamp::TimestampMicros;
    use hawdb_core::{Decimal, Vector};
    use hawdb_storage::relational::{RelationalKey, RelationalOverflowRef, RelationalValue};
    use std::hash::{Hash, Hasher};

    // 1. Bit-exact hash and equality parity across every RelationalValue variant.
    let nan_a = f64::from_bits(0x7ff8_0000_0000_0001);
    let nan_b = f64::from_bits(0x7ff8_0000_0000_0002);
    let dec: Decimal = 42_i64.into();
    let vec_val = Vector::new(&[1.0_f32, 2.0_f32]).unwrap();
    let ts = TimestampMicros::from(1_234_567_i128);
    let overflow = RelationalOverflowRef {
        digest: hawdb_integrity::Sha256Digest::from_bytes([0xab; 32]),
        scalar_type: hawdb_storage::relational::RelationalScalarType::Text,
        compressed_bytes: 16,
        uncompressed_bytes: 64,
    };
    let all_values = vec![
        RelationalValue::Null,
        RelationalValue::Boolean(false),
        RelationalValue::Boolean(true),
        RelationalValue::BigInt(-7),
        RelationalValue::Decimal(dec),
        RelationalValue::DoublePrecision(-0.0),
        RelationalValue::DoublePrecision(0.0),
        RelationalValue::DoublePrecision(nan_a),
        RelationalValue::DoublePrecision(nan_b),
        RelationalValue::Text("alpha".into()),
        RelationalValue::Bytea(vec![1, 2, 3]),
        RelationalValue::Vector(vec_val),
        RelationalValue::Uuid(hawdb_core::Uuid::from_bytes([9u8; 16])),
        RelationalValue::Timestamp(ts),
        RelationalValue::TimestampTz(ts),
        RelationalValue::Overflow(overflow),
    ];
    for value in &all_values {
        let owned = RelationalKey(vec![value.clone()]);
        let probe = ProbeJoinKey::from_inline(
            [
                ProbeValue::Ref(value.as_ref()),
                ProbeValue::Ref(hawdb_storage::relational::RelationalValueRef::Null),
                ProbeValue::Ref(hawdb_storage::relational::RelationalValueRef::Null),
                ProbeValue::Ref(hawdb_storage::relational::RelationalValueRef::Null),
            ],
            1,
        );
        let mut h_owned = DefaultHasher::new();
        owned.hash(&mut h_owned);
        let mut h_probe = DefaultHasher::new();
        probe.hash_into(&mut h_probe);
        let mut h_helper = DefaultHasher::new();
        hash_relational_key_for_probe(&owned, &mut h_helper);
        assert_eq!(h_owned.finish(), h_probe.finish());
        assert_eq!(h_owned.finish(), h_helper.finish());
        assert!(probe.matches_owned(&owned));
    }

    // 2. Forced 64-bit hash collision bucket resolves exact match and drains charges to zero.
    let memory = ExecutionMemoryConfig::default();
    let ledger = QueryMemoryLedger::new(memory.query_memory_bytes);
    let mut build = InMemoryHashJoinBuild::new(&memory, &ledger);
    let k1 = RelationalKey(vec![RelationalValue::BigInt(1)]);
    let k2 = RelationalKey(vec![RelationalValue::BigInt(2)]);
    let forced_hash = 0x1234_5678_9abc_def0_u64;
    let c1 = build.entry_charges(
        forced_hash,
        &k1,
        &BoundRow {
            bindings: Vec::new(),
        },
    );
    build
        .insert(
            forced_hash,
            k1.clone(),
            BoundRow {
                bindings: Vec::new(),
            },
            c1,
        )
        .unwrap();
    let c2 = build.entry_charges(
        forced_hash,
        &k2,
        &BoundRow {
            bindings: Vec::new(),
        },
    );
    build
        .insert(
            forced_hash,
            k2.clone(),
            BoundRow {
                bindings: Vec::new(),
            },
            c2,
        )
        .unwrap();
    match build.table.get(&forced_hash).unwrap() {
        HashJoinSlot::Collided { buckets, .. } => assert_eq!(buckets.len(), 2),
        HashJoinSlot::Single(_) => panic!("expected collided bucket"),
    }
    let probe_k2 = ProbeJoinKey::from_inline(
        [
            ProbeValue::BigInt(2),
            ProbeValue::Ref(hawdb_storage::relational::RelationalValueRef::Null),
            ProbeValue::Ref(hawdb_storage::relational::RelationalValueRef::Null),
            ProbeValue::Ref(hawdb_storage::relational::RelationalValueRef::Null),
        ],
        1,
    );
    assert_eq!(
        build
            .table
            .get(&forced_hash)
            .unwrap()
            .find_probe(&probe_k2)
            .unwrap()
            .key,
        k2
    );
    drop(build);
    assert_eq!(ledger.snapshot().used_bytes, 0);

    // 3. Composite (5-col heap fallback), partial NULL LEFT JOIN, and Decimal/BigInt cross-domain.
    let mut state = RelationalState::default();
    state = apply_sql(
        state,
        "CREATE TABLE cd_l (id BIGINT PRIMARY KEY, a BIGINT, b BIGINT, c BIGINT, d BIGINT, e TEXT, dec_k DECIMAL(10, 2))",
    );
    state = apply_sql(
        state,
        "CREATE TABLE cd_r (id BIGINT PRIMARY KEY, a BIGINT, b BIGINT, c BIGINT, d BIGINT, e TEXT, int_k BIGINT)",
    );
    state = apply_sql(
        state,
        "INSERT INTO cd_l (id, a, b, c, d, e, dec_k) VALUES \
         (1, 1, 2, 3, 4, 'x', 10.00), \
         (2, 1, 2, 3, NULL, 'x', 10.50), \
         (3, 1, 2, 3, 4, 'y', NULL)",
    );
    state = apply_sql(
        state,
        "INSERT INTO cd_r (id, a, b, c, d, e, int_k) VALUES \
         (10, 1, 2, 3, 4, 'x', 10), \
         (11, 1, 2, 3, NULL, 'x', 10), \
         (12, 1, 2, 3, 4, 'x', 99)",
    );

    let comp = run_join(
        &state,
        "SELECT l.id AS lid, r.id AS rid FROM cd_l AS l LEFT JOIN cd_r AS r \
         ON r.a = l.a AND r.b = l.b AND r.c = l.c AND r.d = l.d AND r.e = l.e",
        &memory,
    );
    assert_eq!(comp.rows.len(), 4);
    assert_eq!(
        sorted_pairs(&comp),
        vec![
            (Value::Int(1), Value::Int(10)),
            (Value::Int(1), Value::Int(12)),
            (Value::Int(2), Value::Null),
            (Value::Int(3), Value::Null),
        ]
    );

    let cross = run_join(
        &state,
        "SELECT l.id AS lid, r.id AS rid FROM cd_l AS l INNER JOIN cd_r AS r ON r.int_k = l.dec_k",
        &memory,
    );
    assert_eq!(
        sorted_pairs(&cross),
        vec![
            (Value::Int(1), Value::Int(10)),
            (Value::Int(1), Value::Int(11)),
        ]
    );

    // 4. Incompatible scalar type error message preserved verbatim.
    let err = execute_relational_query_sql_with_runtime(
        "SELECT l.id FROM cd_l AS l INNER JOIN cd_r AS r ON r.a = l.e",
        &[],
        &state,
        RelationalQueryReadModes::new(
            RelationalIndexReadMode::<RelationalMaterializedReader>::Materialized,
            RelationalRowReadMode::CanonicalMemory,
        ),
        RelationalQueryLimits {
            max_output_rows: 100,
            max_output_payload_bytes: 1024 * 1024,
            max_intermediate_rows: 100,
            max_candidate_work: 100,
            hydration: RelationalHydrationBudget::default(),
            index_read: RelationalIndexReadLimits::default(),
            row_read: RelationalRowPageSnapshotReadLimits::default(),
        },
        &memory,
        None,
    )
    .unwrap_err();
    assert!(
        err.to_string().contains("has an incompatible scalar type"),
        "unexpected error: {err}"
    );
}
