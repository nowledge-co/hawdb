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
        let row = BoundRow::default();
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
        mut build_rows,
        mut dup_buckets,
        dup_buckets_outer_charge,
        mut tracker,
        ..
    } = build;
    let mut join = AdmittedHashJoin::new(HASH_JOIN_OPERATOR_NAME, &memory, &ledger, None);
    join.begin_build_spill().unwrap();
    assert!(
        join.current_tracked_bytes() > 0,
        "spill writer must reserve tracked memory before containers are freed"
    );

    let rows_capacity_charge = build_rows.capacity_charge;
    assert!(
        rows_capacity_charge >= build_rows.required_capacity_charge(),
        "chunked arena capacity must stay fully charged"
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
        for bucket in buckets {
            let hash = relational_hash_join_hash(&bucket.key);
            drop(bucket.key);
            tracker.release(bucket.key_charge);
            if bucket.row_tag == DUP_VEC_TAG {
                let dup = &mut dup_buckets[bucket.row_ref as usize];
                let bucket_vec_cap = dup.capacity_charge;
                assert!(
                    bucket_vec_cap >= dup.rows.capacity().saturating_mul(BUCKET_ROW_SLOT_BYTES),
                    "dup bucket vec capacity must stay fully charged"
                );
                for (row, row_payload_charge) in dup.rows.drain(..) {
                    drop(row);
                    tracker.release(row_payload_charge);
                    assert!(
                        tracker.used_bytes
                            >= bucket_vec_cap
                                .saturating_add(dup_buckets_outer_charge)
                                .saturating_add(rows_capacity_charge)
                                .saturating_add(table_capacity_charge),
                        "container capacity released while Vec/arena/HashMap still live"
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
                dup.capacity_charge = 0;
                dup.rows = Vec::new();
                tracker.release(bucket_vec_cap);
            } else {
                let entry = build_rows.entry_mut(bucket.row_ref);
                let row_payload_charge = entry.payload_or_next_free;
                let row = entry.row.take().expect("live build row entry");
                drop(row);
                tracker.release(row_payload_charge);
                assert!(
                    tracker.used_bytes
                        >= rows_capacity_charge
                            .saturating_add(dup_buckets_outer_charge)
                            .saturating_add(table_capacity_charge)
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
            assert!(
                tracker.used_bytes
                    >= rows_capacity_charge
                        .saturating_add(dup_buckets_outer_charge)
                        .saturating_add(table_capacity_charge)
            );
        }
        tracker.release(collision_cap);
    }
    assert_eq!(drained_rows, inserted);
    assert_eq!(
        tracker.used_bytes,
        table_capacity_charge
            .saturating_add(rows_capacity_charge)
            .saturating_add(dup_buckets_outer_charge)
    );
    drop(dup_buckets);
    tracker.release(dup_buckets_outer_charge);
    drop(build_rows);
    tracker.release(rows_capacity_charge);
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
    let c1 = build.entry_charges(forced_hash, &k1, &BoundRow::default());
    build
        .insert(forced_hash, k1.clone(), BoundRow::default(), c1)
        .unwrap();
    let c2 = build.entry_charges(forced_hash, &k2, &BoundRow::default());
    build
        .insert(forced_hash, k2.clone(), BoundRow::default(), c2)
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

#[test]
fn borrowed_build_key_matches_owned_hash_charges_collision_and_spill() {
    use super::super::access::hash_relational_key_for_probe;
    use super::{
        bound_row_memory_bytes, relational_key_memory_bytes, BuildJoinKey, BuildSlot,
        InMemoryHashJoinBuild,
    };
    use crate::query::{BoundRow, BoundRowBindings};
    use hawdb_executor::QueryMemoryLedger;
    use hawdb_storage::relational::{RelationalKey, RelationalValue};
    use std::hash::{BuildHasher, Hasher};

    fn make_build_key(values: &[RelationalValue]) -> BuildJoinKey<'_> {
        match values {
            [one] => BuildJoinKey::One(one),
            [left, right] => BuildJoinKey::Two([left, right]),
            many => BuildJoinKey::Many(many.iter().collect()),
        }
    }

    // 1. Exact hash, equality, and memory-byte parity across single, composite,
    //    wide (>2 and >4-col), Decimal, BigInt, DoublePrecision (-0.0), and Text keys.
    let key_cases = vec![
        vec![RelationalValue::BigInt(42)],
        vec![
            RelationalValue::BigInt(7),
            RelationalValue::Text("alpha-long-key".into()),
        ],
        vec![
            RelationalValue::BigInt(7),
            RelationalValue::Text("alpha-long-key".into()),
            RelationalValue::Decimal(hawdb_core::Decimal::new(12345, 2).unwrap()),
            RelationalValue::DoublePrecision(3.5),
        ],
        vec![
            RelationalValue::BigInt(1),
            RelationalValue::BigInt(2),
            RelationalValue::Text("w3".into()),
            RelationalValue::Boolean(true),
            RelationalValue::DoublePrecision(-0.0),
        ],
    ];
    let mem_cfg = ExecutionMemoryConfig::default();
    let ledger = QueryMemoryLedger::new(mem_cfg.query_memory_bytes);
    let mut build = InMemoryHashJoinBuild::new(&mem_cfg, &ledger);
    for values in &key_cases {
        let owned = RelationalKey(values.clone());
        let build_key = make_build_key(values);
        let mut owned_hasher = build.hasher.build_hasher();
        hash_relational_key_for_probe(&owned, &mut owned_hasher);
        assert_eq!(build.hash_build_key(&build_key), owned_hasher.finish());
        assert_eq!(
            build_key.estimated_memory_bytes(),
            relational_key_memory_bytes(&owned)
        );
        assert!(build_key.matches_owned(&owned));
        assert_eq!(build_key.to_owned_key(), owned);
    }
    assert!(std::mem::size_of::<BuildJoinKey<'_>>() <= 32);

    // 2. Duplicate build key hit charges key=0 and reuses bucket via single-lookup
    //    reserve_build_slot; forced hash collision allocates and charges a new owned key.
    let empty_row = BoundRow {
        bindings: BoundRowBindings::new(),
    };
    let row_payload = bound_row_memory_bytes(&empty_row);
    let k1 = RelationalKey(vec![RelationalValue::Text("dup-key".into())]);
    let k2 = RelationalKey(vec![RelationalValue::Text("colliding-key".into())]);
    let b1 = BuildJoinKey::One(&k1.0[0]);
    let b2 = BuildJoinKey::One(&k2.0[0]);
    let forced_hash = 0xDEAD_BEEF_u64;

    let tracked_before = build.tracker.used_bytes;
    match build
        .reserve_build_slot(forced_hash, &b1, row_payload, None)
        .unwrap()
    {
        BuildSlot::Spill(_) => panic!("unexpected spill on first insert"),
        ready => ready.store(empty_row.clone(), row_payload),
    }
    let first_delta = build.tracker.used_bytes - tracked_before;
    let (c1_expected, idx1) = build.inspect_build_entry(forced_hash, &b1, &empty_row);
    assert_eq!(idx1, Some(0));
    assert_eq!(c1_expected.key, 0);
    assert!(first_delta >= relational_key_memory_bytes(&k1) + row_payload);

    // Duplicate hit on b1: promotes to dup_buckets, key charge MUST be 0, and
    // releases the emptied arena chunk buffer immediately.
    let arena_cap_before_dup = build.build_rows.capacity_charge;
    let tracked_before_dup = build.tracker.used_bytes;
    match build
        .reserve_build_slot(forced_hash, &b1, row_payload, None)
        .unwrap()
    {
        BuildSlot::Spill(_) => panic!("unexpected spill on duplicate insert"),
        ready => ready.store(empty_row.clone(), row_payload),
    }
    let dup_delta = build.tracker.used_bytes + arena_cap_before_dup - tracked_before_dup;
    assert_eq!(dup_delta, c1_expected.total());
    assert_eq!(build.build_rows.live_len, 0);
    assert_eq!(build.build_rows.capacity_charge, 0);

    // Colliding distinct key b2 at same hash: new bucket, full key + collision charge.
    let (c2_expected, idx2) = build.inspect_build_entry(forced_hash, &b2, &empty_row);
    assert!(idx2.is_none());
    assert_eq!(c2_expected.key, relational_key_memory_bytes(&k2));
    assert!(c2_expected.collision_growth > 0);
    let tracked_before_col = build.tracker.used_bytes;
    match build
        .reserve_build_slot(forced_hash, &b2, row_payload, None)
        .unwrap()
    {
        BuildSlot::Spill(_) => panic!("unexpected spill on colliding insert"),
        ready => ready.store(empty_row.clone(), row_payload),
    }
    assert_eq!(
        build.tracker.used_bytes - tracked_before_col,
        c2_expected.total()
    );

    // Second hit on b2 inside Collided slot: index Some(1), key charge 0.
    let (c2_dup, idx2_dup) = build.inspect_build_entry(forced_hash, &b2, &empty_row);
    assert_eq!(idx2_dup, Some(1));
    assert_eq!(c2_dup.key, 0);
    match build
        .reserve_build_slot(forced_hash, &b2, row_payload, None)
        .unwrap()
    {
        BuildSlot::Spill(_) => panic!("unexpected spill on collided duplicate insert"),
        ready => ready.store(empty_row, row_payload),
    }
    assert_eq!(build.input_rows, 4);

    // 3. Spill decision leaves table untouched and returns owned pending key.
    let tiny_cfg = ExecutionMemoryConfig {
        blocking_operator_bytes: std::num::NonZeroUsize::new(1).unwrap(),
        ..ExecutionMemoryConfig::default()
    };
    let tiny_ledger = QueryMemoryLedger::new(tiny_cfg.query_memory_bytes);
    let mut tiny_build = InMemoryHashJoinBuild::new(&tiny_cfg, &tiny_ledger);
    match tiny_build
        .reserve_build_slot(forced_hash, &b1, row_payload, None)
        .unwrap()
    {
        BuildSlot::Spill(owned) => assert_eq!(owned, k1),
        _ => panic!("expected spill with 1-byte budget"),
    }
    assert!(tiny_build.table.is_empty());
    assert_eq!(tiny_build.input_rows, 0);
    assert_eq!(tiny_build.build_rows.len, 0);
}

#[test]
fn chunked_build_row_arena_layout_niche_and_duplicate_insertion_order() {
    use super::*;
    use crate::query::{BoundRow, BoundRowBindings};
    use hawdb_storage::relational::{RelationalKey, RelationalValue};

    #[cfg(target_pointer_width = "64")]
    {
        assert_eq!(
            std::mem::size_of::<Option<BoundRow<'_>>>(),
            std::mem::size_of::<BoundRow<'_>>()
        );
        assert_eq!(
            std::mem::size_of::<BuildRowEntry<'_>>(),
            BUCKET_ROW_SLOT_BYTES
        );
        assert_eq!(std::mem::size_of::<KeyedBuildBucket>(), 40);
        assert_eq!(std::mem::size_of::<HashJoinSlot>(), 40);
    }

    // Verify progressive chunk mapping [4, 4, 8, 16, 32, 64, 64, ...] is
    // strictly bijective and allocates 704 slots in 15 chunks for 700 rows.
    let mut expected_chunk = 0usize;
    let mut expected_slot = 0usize;
    for idx in 0..1024_u32 {
        assert_eq!(locate_row(idx), (expected_chunk, expected_slot));
        expected_slot += 1;
        if expected_slot == chunk_capacity(expected_chunk) {
            expected_chunk += 1;
            expected_slot = 0;
        }
    }
    assert_eq!(locate_row(699), (14, 59));
    let total_700: usize = (0..15).map(chunk_capacity).sum();
    assert_eq!(total_700, 704);

    // Build rows across chunk boundaries (> 64 rows) sharing duplicate keys
    // interleaved with distinct keys; verify strict insertion order, intrusive
    // freelist reuse, and exact chunked-arena capacity charging.
    let mem_cfg = ExecutionMemoryConfig::default();
    let ledger = QueryMemoryLedger::new(mem_cfg.query_memory_bytes);
    let mut build = InMemoryHashJoinBuild::new(&mem_cfg, &ledger);
    let mut expected_by_key: Vec<Vec<usize>> = vec![Vec::new(); 4];
    for seq in 0..140_usize {
        let k = seq % 4;
        let key = RelationalKey(vec![RelationalValue::BigInt(k as i64)]);
        let bkey = BuildJoinKey::One(&key.0[0]);
        let hash = build.hash_build_key(&bkey);
        let row = BoundRow {
            bindings: BoundRowBindings::new(),
        };
        match build.reserve_build_slot(hash, &bkey, seq, None).unwrap() {
            BuildSlot::Spill(_) => panic!("unexpected spill at seq {seq}"),
            ready => ready.store(row, seq),
        }
        expected_by_key[k].push(seq);
        assert!(build.build_rows.capacity_charge >= build.build_rows.required_capacity_charge());
    }
    // All 4 keys promoted to contiguous `dup_buckets`, so arena released itself cleanly.
    assert_eq!(build.build_rows.live_len, 0);
    assert_eq!(build.build_rows.capacity_charge, 0);
    for (k, expected) in expected_by_key.iter().enumerate() {
        let key = RelationalKey(vec![RelationalValue::BigInt(k as i64)]);
        let bkey = BuildJoinKey::One(&key.0[0]);
        let hash = build.hash_build_key(&bkey);
        let bucket = match build.table.get(&hash).expect("bucket present") {
            HashJoinSlot::Single(bucket) => bucket,
            HashJoinSlot::Collided { buckets, .. } => buckets
                .iter()
                .find(|b| b.key.matches_relational_key(&key))
                .expect("collided bucket present"),
        };
        assert_eq!(bucket.row_tag, DUP_VEC_TAG);
        let observed: Vec<usize> = build.dup_buckets[bucket.row_ref as usize]
            .rows
            .iter()
            .map(|(_, payload)| *payload)
            .collect();
        assert_eq!(&observed, expected, "insertion order mismatch for key {k}");
    }

    // Small build table (<= 8 rows) and duplicate-key SQL end-to-end order/parity.
    let mut state = RelationalState::default();
    state = apply_sql(
        state,
        "CREATE TABLE ord_l (id BIGINT PRIMARY KEY, k BIGINT NOT NULL)",
    );
    state = apply_sql(
        state,
        "CREATE TABLE ord_r (id BIGINT PRIMARY KEY, k BIGINT NOT NULL, seq BIGINT NOT NULL)",
    );
    let l_vals: Vec<String> = (0..6_i64).map(|k| format!("({k}, {k})")).collect();
    state = apply_sql(
        state,
        &format!("INSERT INTO ord_l (id, k) VALUES {}", l_vals.join(", ")),
    );
    let mut r_vals = Vec::new();
    for seq in 0..80_i64 {
        r_vals.push(format!("({seq}, {}, {seq})", seq % 6));
    }
    state = apply_sql(
        state,
        &format!(
            "INSERT INTO ord_r (id, k, seq) VALUES {}",
            r_vals.join(", ")
        ),
    );
    let sql = "SELECT l.id AS lid, r.seq AS rid FROM ord_l AS l INNER JOIN ord_r AS r ON r.k = l.k";
    let fast = run_join(&state, sql, &ExecutionMemoryConfig::default());
    assert_eq!(fast.rows.len(), 80);
    assert!(fast
        .operator_cardinality_profiles
        .iter()
        .any(|p| p.operator == RelationalOperatorKind::HashJoin));
    // Verify per-key duplicate rows arrived in strict insertion order.
    let mut seen_by_key: Vec<Vec<i64>> = vec![Vec::new(); 6];
    for row in &fast.rows {
        let (Value::Int(k), Value::Int(seq)) = (&row["lid"], &row["rid"]) else {
            panic!("expected int values");
        };
        seen_by_key[*k as usize].push(*seq);
    }
    for (k, seqs) in seen_by_key.iter().enumerate() {
        let expected: Vec<i64> = (0..80_i64).filter(|s| s % 6 == k as i64).collect();
        assert_eq!(seqs, &expected);
    }

    // Overflow guard: a full arena cleanly transitions to Spill without mutating state.
    let mut full_build = InMemoryHashJoinBuild::new(&mem_cfg, &ledger);
    full_build.build_rows.len = NONE_ROW as usize;
    let overflow_key = RelationalKey(vec![RelationalValue::BigInt(99)]);
    let overflow_bkey = BuildJoinKey::One(&overflow_key.0[0]);
    match full_build
        .reserve_build_slot(123, &overflow_bkey, 8, None)
        .unwrap()
    {
        BuildSlot::Spill(owned) => assert_eq!(owned, overflow_key),
        _ => panic!("expected spill when arena reaches u32::MAX"),
    }
    assert!(full_build.table.is_empty());
    assert_eq!(full_build.input_rows, 0);
}
