// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

//! Benchmark for out-of-core property/composite index probes over checkpointed
//! canonical segments plus an uncheckpointed resident delta overlay (#2202).

use hawdb_core::access::{CompositeRangeSeek, NodeProjectionAccess};
use hawdb_storage::config::{DurabilityPolicy, StorageResidencyMode, WalReplayConfig};
use hawdb_storage::read_view::{ControlledGraphReadAllocator, GraphReadAllocation};
use hawdb_storage::schema::Catalog;
use hawdb_storage::store::{GraphScanControl, GraphStore};
use hawdb_storage::Value;
use std::collections::{BTreeMap, BTreeSet};
use std::hint::black_box;
use std::time::Instant;

struct BenchAllocation(usize);

impl GraphReadAllocation for BenchAllocation {
    fn bytes(&self) -> usize {
        self.0
    }

    fn grow(&mut self, bytes: usize) -> hawdb_core::Result<()> {
        self.0 = self.0.saturating_add(bytes);
        Ok(())
    }
}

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
        "hawdb-bench-ooc-resident-index-{}-{nanos}",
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

    store
        .create_property_index(&mut catalog, "Item", "tenant")
        .unwrap();
    store
        .create_composite_property_index(
            &mut catalog,
            "Item",
            &["tenant".to_string(), "score".to_string()],
        )
        .unwrap();

    // Canonical checkpointed base: 1,000 nodes across 100 tenants.
    for i in 0..1_000_i64 {
        store
            .create_node(
                &mut catalog,
                "Item",
                BTreeMap::from([
                    ("id".to_string(), Value::Int(i)),
                    (
                        "tenant".to_string(),
                        Value::String(format!("t{:04}", i % 100)),
                    ),
                    ("score".to_string(), Value::Int((i % 50) * 10)),
                    (
                        "payload".to_string(),
                        Value::String(format!("canonical-payload-{i:06}")),
                    ),
                ]),
            )
            .unwrap();
    }
    store.checkpoint(&catalog).unwrap();

    // Uncheckpointed resident delta: 12,000 nodes across 500 tenants.
    for i in 1_000..13_000_i64 {
        store
            .create_node(
                &mut catalog,
                "Item",
                BTreeMap::from([
                    ("id".to_string(), Value::Int(i)),
                    (
                        "tenant".to_string(),
                        Value::String(format!("t{:04}", i % 500)),
                    ),
                    ("score".to_string(), Value::Int((i % 200) * 5)),
                    (
                        "payload".to_string(),
                        Value::String(format!("delta-payload-{i:06}")),
                    ),
                ]),
            )
            .unwrap();
    }

    let label = catalog.label_id("Item").unwrap();
    let required = BTreeSet::from(["id".to_string(), "score".to_string()]);

    let single_val = vec![Value::String("t0042".to_string())];
    let multi_vals = vec![
        Value::String("t0007".to_string()),
        Value::String("t0042".to_string()),
        Value::String("t0199".to_string()),
    ];
    let composite_preds = vec![
        ("tenant".to_string(), Value::String("t0042".to_string())),
        ("score".to_string(), Value::Int(210)),
    ];
    let range_seek = CompositeRangeSeek {
        index_properties: vec!["tenant".to_string(), "score".to_string()],
        equality_prefix: vec![("tenant".to_string(), Value::String("t0042".to_string()))],
        range_property: "score".to_string(),
        lower: Some((Value::Int(100), true)),
        upper: Some((Value::Int(250), true)),
    };

    measure("ooc_prop_eq_owned_12k_delta", 20, 200, || {
        let mut ids = Vec::new();
        store
            .visit_nodes_by_property_owned(label, "tenant", &single_val, |node| {
                ids.push(node.id.0);
                GraphScanControl::Continue
            })
            .unwrap();
        ids.sort_unstable();
        let mut d = ids.len() as u64;
        for id in ids {
            mix_digest(&mut d, id);
        }
        d
    });

    let prop_in_access = NodeProjectionAccess::PropertyValues {
        property: "tenant".to_string(),
        values: multi_vals.clone(),
    };
    measure("ooc_prop_in_projected_12k_delta", 20, 200, || {
        let mut ids = Vec::new();
        store
            .visit_projected_nodes_by_access_owned(label, &prop_in_access, &required, |node| {
                ids.push(node.id.0);
                GraphScanControl::Continue
            })
            .unwrap();
        ids.sort_unstable();
        let mut d = ids.len() as u64;
        for id in ids {
            mix_digest(&mut d, id);
        }
        d
    });

    let prop_single_access = NodeProjectionAccess::PropertyValues {
        property: "tenant".to_string(),
        values: single_val.clone(),
    };
    measure("ooc_prop_eq_admitted_full_12k_delta", 20, 200, || {
        let mut ids = Vec::new();
        let mut admit = |bytes: usize| {
            Ok(Some(
                Box::new(BenchAllocation(bytes)) as Box<dyn GraphReadAllocation>
            ))
        };
        let mut allocator = ControlledGraphReadAllocator::new(&mut admit, None);
        store
            .visit_nodes_by_access_with_allocation(
                label,
                &prop_single_access,
                &mut allocator,
                &mut |record| {
                    let (node, _alloc) = record.into_parts();
                    ids.push(node.id.0);
                    Ok(GraphScanControl::Continue)
                },
            )
            .unwrap();
        ids.sort_unstable();
        let mut d = ids.len() as u64;
        for id in ids {
            mix_digest(&mut d, id);
        }
        d
    });

    measure("ooc_composite_eq_owned_12k_delta", 20, 200, || {
        let mut ids = Vec::new();
        store
            .visit_nodes_by_composite_property_owned(label, &composite_preds, |node| {
                ids.push(node.id.0);
                GraphScanControl::Continue
            })
            .unwrap();
        ids.sort_unstable();
        let mut d = ids.len() as u64;
        for id in ids {
            mix_digest(&mut d, id);
        }
        d
    });

    let comp_eq_access = NodeProjectionAccess::CompositeEquality {
        predicates: composite_preds.clone(),
    };
    measure("ooc_composite_eq_projected_12k_delta", 20, 200, || {
        let mut ids = Vec::new();
        store
            .visit_projected_nodes_by_access_owned(label, &comp_eq_access, &required, |node| {
                ids.push(node.id.0);
                GraphScanControl::Continue
            })
            .unwrap();
        ids.sort_unstable();
        let mut d = ids.len() as u64;
        for id in ids {
            mix_digest(&mut d, id);
        }
        d
    });

    measure("ooc_composite_range_owned_12k_delta", 20, 200, || {
        let mut ids = Vec::new();
        store
            .visit_nodes_by_composite_range_owned(label, &range_seek, |node| {
                ids.push(node.id.0);
                GraphScanControl::Continue
            })
            .unwrap();
        ids.sort_unstable();
        let mut d = ids.len() as u64;
        for id in ids {
            mix_digest(&mut d, id);
        }
        d
    });

    let comp_range_access = NodeProjectionAccess::CompositeRange {
        seek: range_seek.clone(),
    };
    measure("ooc_composite_range_projected_12k_delta", 20, 200, || {
        let mut ids = Vec::new();
        store
            .visit_projected_nodes_by_access_owned(label, &comp_range_access, &required, |node| {
                ids.push(node.id.0);
                GraphScanControl::Continue
            })
            .unwrap();
        ids.sort_unstable();
        let mut d = ids.len() as u64;
        for id in ids {
            mix_digest(&mut d, id);
        }
        d
    });
}
