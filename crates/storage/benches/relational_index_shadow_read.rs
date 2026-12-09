// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

//! Benchmark for zero-copy `IndexPageView` and verified page directory lookups
//! on `RelationalIndexShadowReader` warm `SegmentCache` hits (#2201).

use hawdb_storage::cache::{SegmentCache, StoreId};
use hawdb_storage::relational::{
    RelationalColumnSchema, RelationalIndexRangeScan, RelationalIndexReadLimits,
    RelationalIndexScanDirection, RelationalIndexSchema, RelationalIndexShadowConfig,
    RelationalIndexShadowReader, RelationalIndexShadowWriter, RelationalInsertMode, RelationalKey,
    RelationalRow, RelationalScalarType, RelationalTableSchema, RelationalTransaction,
    RelationalValue, RelationalWrite,
};
use hawdb_storage::schema::Catalog;
use hawdb_storage::store::GraphStore;
use std::hint::black_box;
use std::sync::Arc;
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
        "hawdb-bench-index-shadow-read-{}-{nanos}",
        std::process::id()
    ))
}

fn mix_digest(digest: &mut u64, value: u64) {
    *digest = digest
        .wrapping_mul(0x9E37_79B9_7F4A_7C15)
        .wrapping_add(value ^ (*digest >> 29));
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
    std::fs::create_dir_all(&dir).unwrap();
    let _guard = TempDirGuard(dir.clone());

    let mut catalog = Catalog::default();
    let mut store = GraphStore::default();

    let schema = RelationalTableSchema {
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
                scalar_type: RelationalScalarType::BigInt,
                nullable: false,
                default: None,
            },
            RelationalColumnSchema {
                name: "code".to_string(),
                scalar_type: RelationalScalarType::Text,
                nullable: false,
                default: None,
            },
        ],
        primary_key: vec!["id".to_string()],
        unique_constraints: Vec::new(),
        foreign_keys: Vec::new(),
        indexes: vec![
            RelationalIndexSchema {
                name: "events_bucket_code_idx".to_string(),
                columns: vec!["bucket".to_string(), "code".to_string()],
                included_columns: Vec::new(),
                unique: false,
                predicate: None,
            },
            RelationalIndexSchema {
                name: "events_bucket_idx".to_string(),
                columns: vec!["bucket".to_string()],
                included_columns: Vec::new(),
                unique: false,
                predicate: None,
            },
        ],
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

    // 8,192 rows: bucket 0 has 600 rows (spilling into a posting chain > max_inline_postings=256),
    // remaining rows span buckets 1..=256 with unique (bucket, code) keys across many B-tree leaves.
    let total_rows = 8_192_i64;
    for chunk_start in (0..total_rows).step_by(512) {
        let chunk_end = (chunk_start + 512).min(total_rows);
        let rows = (chunk_start..chunk_end)
            .map(|id| {
                let bucket = if id < 600 { 0 } else { (id % 256) + 1 };
                RelationalRow::new(vec![
                    RelationalValue::BigInt(id),
                    RelationalValue::BigInt(bucket),
                    RelationalValue::Text(format!("code-{id:06}")),
                ])
            })
            .collect();
        store
            .commit_relational_transaction(
                &mut catalog,
                RelationalTransaction {
                    writes: vec![RelationalWrite::Insert {
                        table: "events".to_string(),
                        rows,
                        mode: RelationalInsertMode::Error,
                    }],
                },
            )
            .unwrap();
    }
    RelationalIndexShadowWriter::new(RelationalIndexShadowConfig::default())
        .publish(&dir, store.relational_state(), 1, 10, None)
        .unwrap();

    let cache = Arc::new(SegmentCache::new(32 * 1024 * 1024));
    let reader = RelationalIndexShadowReader::open_latest_with_cache(
        &dir,
        RelationalIndexShadowConfig::default(),
        Arc::clone(&cache),
        StoreId(1),
    )
    .unwrap();
    let limits = RelationalIndexReadLimits::default();

    // 1. Exact point lookups across composite B-tree (256 lookups).
    let exact_keys: Vec<RelationalKey> = (0..256_i64)
        .map(|i| {
            let id = 600 + ((i * 29) % (total_rows - 600));
            let bucket = (id % 256) + 1;
            RelationalKey(vec![
                RelationalValue::BigInt(bucket),
                RelationalValue::Text(format!("code-{id:06}")),
            ])
        })
        .collect();
    measure("idx_exact_point_warm_x256", 10, 80, || {
        let mut d = 0u64;
        for k in &exact_keys {
            reader
                .visit_exact_postings("events", "events_bucket_code_idx", k, limits, |pk| {
                    if let RelationalValue::BigInt(id) = pk.0[0] {
                        mix_digest(&mut d, id as u64);
                    }
                    true
                })
                .unwrap();
        }
        d
    });

    // 2. Multi-prefix batch lookup across 64 buckets.
    let prefixes: Vec<RelationalKey> = (1..=64_i64)
        .map(|b| RelationalKey(vec![RelationalValue::BigInt(b)]))
        .collect();
    measure("idx_prefix_many_warm_64_buckets", 10, 60, || {
        let mut d = 0u64;
        reader
            .visit_prefix_entries_many(
                "events",
                "events_bucket_code_idx",
                &prefixes,
                limits,
                |_prefix, _idx_key, pk| {
                    if let RelationalValue::BigInt(id) = pk.0[0] {
                        mix_digest(&mut d, id as u64);
                    }
                    true
                },
            )
            .unwrap();
        d
    });

    // 3. Forward range scan across 512 entries within bucket 0.
    let fwd_scan = RelationalIndexRangeScan {
        prefix: RelationalKey(vec![RelationalValue::BigInt(0)]),
        bounds: None,
        exclusive_bound: Some(RelationalKey(vec![
            RelationalValue::BigInt(0),
            RelationalValue::Text("code-000020".to_string()),
        ])),
        direction: RelationalIndexScanDirection::Forward,
    };
    measure("idx_range_forward_warm_512", 10, 100, || {
        let mut d = 0u64;
        let mut count = 0usize;
        reader
            .visit_range_entries(
                "events",
                "events_bucket_code_idx",
                &fwd_scan,
                limits,
                |_, pk| {
                    if let RelationalValue::BigInt(id) = pk.0[0] {
                        mix_digest(&mut d, id as u64);
                    }
                    count += 1;
                    count < 512
                },
            )
            .unwrap();
        d
    });

    // 4. Backward range scan across 512 entries within bucket 0.
    let bwd_scan = RelationalIndexRangeScan {
        prefix: RelationalKey(vec![RelationalValue::BigInt(0)]),
        bounds: None,
        exclusive_bound: Some(RelationalKey(vec![
            RelationalValue::BigInt(0),
            RelationalValue::Text("code-000580".to_string()),
        ])),
        direction: RelationalIndexScanDirection::Backward,
    };
    measure("idx_range_backward_warm_512", 10, 100, || {
        let mut d = 0u64;
        let mut count = 0usize;
        reader
            .visit_range_entries(
                "events",
                "events_bucket_code_idx",
                &bwd_scan,
                limits,
                |_, pk| {
                    if let RelationalValue::BigInt(id) = pk.0[0] {
                        mix_digest(&mut d, id as u64);
                    }
                    count += 1;
                    count < 512
                },
            )
            .unwrap();
        d
    });

    // 5. Skewed exact lookup traversing a multi-page posting chain (600 rows x 16).
    let skewed_key = RelationalKey(vec![RelationalValue::BigInt(0)]);
    measure("idx_posting_chain_600_rows_x16", 10, 80, || {
        let mut d = 0u64;
        for _ in 0..16 {
            reader
                .visit_exact_postings("events", "events_bucket_idx", &skewed_key, limits, |pk| {
                    if let RelationalValue::BigInt(id) = pk.0[0] {
                        mix_digest(&mut d, id as u64);
                    }
                    true
                })
                .unwrap();
        }
        d
    });

    // 6. Early-stop / small-LIMIT forward range scan (LIMIT 5 across 600-entry bucket 0).
    measure("idx_range_forward_early_stop_limit_5", 10, 200, || {
        let mut d = 0u64;
        let mut count = 0usize;
        reader
            .visit_range_entries(
                "events",
                "events_bucket_code_idx",
                &fwd_scan,
                limits,
                |_, pk| {
                    if let RelationalValue::BigInt(id) = pk.0[0] {
                        mix_digest(&mut d, id as u64);
                    }
                    count += 1;
                    count < 5
                },
            )
            .unwrap();
        d
    });

    // 7. Early-stop / small-LIMIT backward range scan (LIMIT 5 across 600-entry bucket 0).
    measure("idx_range_backward_early_stop_limit_5", 10, 200, || {
        let mut d = 0u64;
        let mut count = 0usize;
        reader
            .visit_range_entries(
                "events",
                "events_bucket_code_idx",
                &bwd_scan,
                limits,
                |_, pk| {
                    if let RelationalValue::BigInt(id) = pk.0[0] {
                        mix_digest(&mut d, id as u64);
                    }
                    count += 1;
                    count < 5
                },
            )
            .unwrap();
        d
    });

    // 8. Early-stop / small-LIMIT prefix scan (LIMIT 5 across 600-entry bucket 0).
    let bucket_zero_prefix = RelationalKey(vec![RelationalValue::BigInt(0)]);
    measure("idx_prefix_early_stop_limit_5", 10, 200, || {
        let mut d = 0u64;
        let mut count = 0usize;
        reader
            .visit_prefix_entries(
                "events",
                "events_bucket_code_idx",
                &bucket_zero_prefix,
                limits,
                |_, pk| {
                    if let RelationalValue::BigInt(id) = pk.0[0] {
                        mix_digest(&mut d, id as u64);
                    }
                    count += 1;
                    count < 5
                },
            )
            .unwrap();
        d
    });

    // 9-11. Regression pin-capacity configuration: 64 KiB SegmentCache (1 index page).
    let tight_cache = Arc::new(SegmentCache::new(64 * 1024));
    let tight_reader = RelationalIndexShadowReader::open_latest_with_cache(
        &dir,
        RelationalIndexShadowConfig::default(),
        Arc::clone(&tight_cache),
        StoreId(2),
    )
    .unwrap();
    measure("idx_pin_cap_64k_exact_x64", 5, 40, || {
        let mut d = 0u64;
        for k in &exact_keys[..64] {
            tight_reader
                .visit_exact_postings("events", "events_bucket_code_idx", k, limits, |pk| {
                    if let RelationalValue::BigInt(id) = pk.0[0] {
                        mix_digest(&mut d, id as u64);
                    }
                    true
                })
                .unwrap();
        }
        assert_eq!(tight_cache.snapshot().pinned_bytes, 0);
        d
    });
    measure("idx_pin_cap_64k_range_fwd_limit_5", 5, 80, || {
        let mut d = 0u64;
        let mut count = 0usize;
        tight_reader
            .visit_range_entries(
                "events",
                "events_bucket_code_idx",
                &fwd_scan,
                limits,
                |_, pk| {
                    if let RelationalValue::BigInt(id) = pk.0[0] {
                        mix_digest(&mut d, id as u64);
                    }
                    count += 1;
                    count < 5
                },
            )
            .unwrap();
        assert_eq!(tight_cache.snapshot().pinned_bytes, 0);
        d
    });
    measure("idx_pin_cap_64k_posting_chain_x4", 5, 40, || {
        let mut d = 0u64;
        for _ in 0..4 {
            tight_reader
                .visit_exact_postings("events", "events_bucket_idx", &skewed_key, limits, |pk| {
                    if let RelationalValue::BigInt(id) = pk.0[0] {
                        mix_digest(&mut d, id as u64);
                    }
                    true
                })
                .unwrap();
        }
        assert_eq!(tight_cache.snapshot().pinned_bytes, 0);
        d
    });
}
