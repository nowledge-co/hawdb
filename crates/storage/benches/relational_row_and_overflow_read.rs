// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

//! Benchmark for persistent relational row-page and overflow reader descriptor
//! caching, handle reuse, and sorted multi-point page skipping (#2200).

use hawdb_core::RuntimeTaskContext;
use hawdb_storage::config::{DurabilityPolicy, StorageResidencyMode, WalReplayConfig};
use hawdb_storage::relational::{
    RelationalColumnSchema, RelationalHydrationBudget, RelationalInsertMode, RelationalKey,
    RelationalRow, RelationalRowPageProjectedFields, RelationalRowPageProjectedRange,
    RelationalRowPageSnapshotReadLimits, RelationalScalarType, RelationalTableSchema,
    RelationalTransaction, RelationalValue, RelationalWrite,
};
use hawdb_storage::schema::Catalog;
use hawdb_storage::store::GraphStore;
use std::hint::black_box;
use std::ops::Bound;
use std::time::Instant;

struct TempDirGuard(std::path::PathBuf);

impl Drop for TempDirGuard {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn bench_dir() -> std::path::PathBuf {
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    std::env::temp_dir().join(format!(
        "hawdb-bench-relational-readers-{}-{nanos}",
        std::process::id()
    ))
}

fn mix_digest(digest: &mut u64, value: u64) {
    *digest = digest
        .wrapping_mul(0x9E37_79B9_7F4A_7C15)
        .wrapping_add(value ^ (*digest >> 29));
}

fn key(id: i64) -> RelationalKey {
    RelationalKey(vec![RelationalValue::BigInt(id)])
}

fn measure<F: FnMut() -> u64>(name: &str, warmup: usize, iters: usize, mut f: F) {
    for _ in 0..warmup {
        black_box(f());
    }
    let start = Instant::now();
    let mut digest = 0u64;
    for _ in 0..iters {
        let d = f();
        mix_digest(&mut digest, d);
    }
    let elapsed_ns = start.elapsed().as_nanos() as u64;
    let ns_per_iter = elapsed_ns as f64 / iters as f64;
    println!(
        "{{\"workload\":\"{name}\",\"iters\":{iters},\"ns_per_iter\":{ns_per_iter:.2},\"digest\":{digest}}}"
    );
}

fn main() {
    let dir = bench_dir();
    let _guard = TempDirGuard(dir.clone());

    let config = WalReplayConfig {
        residency_mode: StorageResidencyMode::OutOfCore,
        ..WalReplayConfig::default()
    };
    let mut catalog = Catalog::default();
    let mut store = GraphStore::open_with_durability_and_replay_config(
        &dir,
        &mut catalog,
        DurabilityPolicy::SyncOnCheckpoint,
        config,
    )
    .unwrap();

    let schema = RelationalTableSchema {
        name: "records".to_string(),
        columns: vec![
            RelationalColumnSchema {
                name: "id".to_string(),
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
        indexes: Vec::new(),
        materialized_view: None,
    };

    store
        .commit_relational_transaction(
            &mut catalog,
            RelationalTransaction {
                writes: vec![RelationalWrite::CreateTable(schema)],
            },
        )
        .unwrap();

    // 4,096 rows with 256 distinct large (>2 KiB) overflow payloads + 128-byte inline tags,
    // spanning ~80+ checkpointed row pages and 256 overflow extents.
    let total_rows = 4_096_i64;
    let overflow_variants = 256usize;
    let bodies: Vec<String> = (0..overflow_variants)
        .map(|v| {
            let mut s = format!("overflow-doc-{v:04}-");
            for k in 0..160 {
                s.push_str(&format!("{:02x}", ((v * 31 + k * 17) & 0xff)));
            }
            s.push_str(&"z".repeat(2048));
            s
        })
        .collect();

    for chunk_start in (0..total_rows).step_by(256) {
        let chunk_end = (chunk_start + 256).min(total_rows);
        let rows = (chunk_start..chunk_end)
            .map(|id| {
                RelationalRow::new(vec![
                    RelationalValue::BigInt(id),
                    RelationalValue::Text(bodies[(id as usize) % overflow_variants].clone()),
                    RelationalValue::Text(format!("tag-{id:06}-{}", "a".repeat(96))),
                ])
            })
            .collect();
        store
            .commit_relational_transaction(
                &mut catalog,
                RelationalTransaction {
                    writes: vec![RelationalWrite::Insert {
                        table: "records".to_string(),
                        rows,
                        mode: RelationalInsertMode::Error,
                    }],
                },
            )
            .unwrap();
    }
    store.checkpoint(&catalog).unwrap();

    let reader = store
        .open_relational_row_snapshot_reader()
        .unwrap()
        .expect("checkpointed relational snapshot reader");
    let task = RuntimeTaskContext::default();
    let limits = RelationalRowPageSnapshotReadLimits::default();

    // 1. Point lookups across pages (inline columns [0, 2], warm page cache).
    let point_keys: Vec<RelationalKey> = (0..64)
        .map(|i| key(((i * 61) % total_rows as usize) as i64))
        .collect();
    measure("row_point_warm_x64", 10, 100, || {
        let mut d = 0u64;
        for k in &point_keys {
            let mut hydration = RelationalHydrationBudget::default();
            let (row, _) = reader
                .point_projected("records", k, &[0, 2], limits, &mut hydration, &task)
                .unwrap();
            if let Some(row) = row
                && let RelationalValue::BigInt(id) = row.fields[0].value
            {
                mix_digest(&mut d, id as u64);
            }
        }
        d
    });

    // 2. Batched sorted multi-point read: 64 keys clustered in 8 blocks of 8 consecutive keys.
    let mut batch_keys = Vec::with_capacity(64);
    for base in [100_i64, 600, 1100, 1600, 2100, 2600, 3100, 3600] {
        for offset in 0..8 {
            batch_keys.push(key(base + offset));
        }
    }
    measure("row_batch_points_64_clustered", 10, 100, || {
        let mut hydration = RelationalHydrationBudget::default();
        let (rows, _) = reader
            .points_projected_fields(
                "records",
                &batch_keys,
                RelationalRowPageProjectedFields {
                    requested_fields: &[0, 2],
                    hydration_fields: &[],
                },
                limits,
                &mut hydration,
                &task,
            )
            .unwrap();
        let mut d = rows.len() as u64;
        for (_, row) in rows {
            if let RelationalValue::BigInt(id) = row.fields[0].value {
                mix_digest(&mut d, id as u64);
            }
        }
        d
    });

    // 3. Range scan across 1,024 rows spanning dozens of pages.
    let lo = key(512);
    let hi = key(1535);
    measure("row_range_scan_1024_rows", 10, 100, || {
        let mut hydration = RelationalHydrationBudget::default();
        let mut d = 0u64;
        reader
            .visit_projected_range(
                RelationalRowPageProjectedRange {
                    table: "records",
                    lower: Bound::Included(&lo),
                    upper: Bound::Included(&hi),
                    requested_fields: &[0, 2],
                },
                limits,
                &mut hydration,
                &task,
                |row| {
                    if let RelationalValue::BigInt(id) = row.fields[0].value {
                        mix_digest(&mut d, id as u64);
                    }
                    true
                },
            )
            .unwrap();
        d
    });

    // 4. Point lookups with overflow hydration (exercises row-page + overflow descriptor & extent paths).
    measure("row_point_overflow_hydrate_x64", 10, 80, || {
        let mut d = 0u64;
        for k in &point_keys {
            let mut hydration = RelationalHydrationBudget::default();
            let (row, _) = reader
                .point_projected("records", k, &[0, 1], limits, &mut hydration, &task)
                .unwrap();
            if let Some(row) = row
                && let RelationalValue::Text(body) = &row.fields[1].value
            {
                mix_digest(&mut d, body.len() as u64);
            }
        }
        d
    });
}
