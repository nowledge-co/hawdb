// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

//! Production benchmark for #2204 covering:
//! 1. Property projection in-memory build (skip-spill + zero-alloc length checks),
//!    early-exit equality probe, and mid-block `CanonicalScanControl::Stop`.
//! 2. `RelationalRowPageLiveOverlay` point lookup and range scan under 250 small commits.
//! 3. `BlockSegmentSource` warm segment reads under `CheckpointBlockMode::Block`.
//! 4. Cold raw-segment `SegmentCache` fills via `FileSegmentRangeReader`.

use hawdb_core::{LabelId, RuntimeTaskContext, Value};
use hawdb_storage::cache::{content_digest, ManifestGeneration, SegmentCache, StoreId};
use hawdb_storage::canonical::CanonicalScanControl;
use hawdb_storage::config::{
    CheckpointBlockMode, DurabilityPolicy, StorageResidencyMode, WalReplayConfig,
};
use hawdb_storage::graph_descriptor_tree::{
    GraphDescriptorTreeBuildConfig, GraphDescriptorTreePaths,
};
use hawdb_storage::property_projection::{
    PersistentPropertyProjectionConfig, PersistentPropertyProjectionDefinition,
    PersistentPropertyProjectionDescriptorTree, PersistentPropertyProjectionKind,
    PersistentPropertyProjectionReader, PersistentPropertyProjectionRecord,
    PersistentPropertyProjectionWriter,
};
use hawdb_storage::relational::{
    RelationalColumnSchema, RelationalHydrationBudget, RelationalInsertMode, RelationalKey,
    RelationalRow, RelationalRowPageProjectedRange, RelationalRowPageSnapshotReadLimits,
    RelationalScalarType, RelationalTableSchema, RelationalTransaction, RelationalValue,
    RelationalWrite,
};
use hawdb_storage::scan::{FileSegmentRangeReader, SegmentReadRange};
use hawdb_storage::schema::Catalog;
use hawdb_storage::store::GraphStore;
use hawdb_storage::{NodeId, NodeRecord};
use std::collections::{BTreeMap, BTreeSet};
use std::hint::black_box;
use std::num::NonZeroU64;
use std::ops::Bound;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Instant;

struct TempDirGuard(PathBuf);

impl Drop for TempDirGuard {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn bench_dir(tag: &str) -> PathBuf {
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let dir = std::env::temp_dir().join(format!(
        "hawdb-bench-2204-{tag}-{}-{nanos}",
        std::process::id()
    ));
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

fn desc_paths(root: &Path, stem: &str) -> GraphDescriptorTreePaths {
    GraphDescriptorTreePaths::new(
        root.join(format!("{stem}.desc.pages.hawdb")),
        root.join(format!("{stem}.desc.root.hawdb")),
    )
}

fn bench_workload(name: &str, iters: usize, mut f: impl FnMut() -> u64) {
    let expected = f();
    let t0 = Instant::now();
    let mut digest = 0u64;
    for _ in 0..iters {
        digest = f();
        black_box(digest);
    }
    let ns_per_iter = t0.elapsed().as_nanos() as f64 / iters as f64;
    assert_eq!(digest, expected);
    println!("{{\"workload\":\"{name}\",\"ns_per_iter\":{ns_per_iter:.2},\"digest\":{digest}}}");
}

fn build_projection_fixture(root: &Path) -> PersistentPropertyProjectionReader {
    let path = root.join("proj.hawdb");
    let desc = desc_paths(root, "proj");
    let defs = vec![
        PersistentPropertyProjectionDefinition {
            label_id: LabelId(1),
            property: "k".to_string(),
            kind: PersistentPropertyProjectionKind::Equality,
            complete: true,
        },
        PersistentPropertyProjectionDefinition {
            label_id: LabelId(1),
            property: "s".to_string(),
            kind: PersistentPropertyProjectionKind::Range,
            complete: true,
        },
    ];
    let config = PersistentPropertyProjectionConfig {
        target_block_bytes: NonZeroU64::new(512).unwrap(),
        memory_budget_bytes: NonZeroU64::new(32 * 1024 * 1024).unwrap(),
        ..PersistentPropertyProjectionConfig::default()
    };
    let records = (0..4_000u64).map(|i| {
        Ok(PersistentPropertyProjectionRecord::Node(NodeRecord {
            id: NodeId(i + 1),
            labels: BTreeSet::from([LabelId(1)]),
            properties: BTreeMap::from([
                ("k".to_string(), Value::Int((i / 20) as i64)),
                ("s".to_string(), Value::String(format!("key-{i:05}"))),
            ]),
        }))
    });
    let output = PersistentPropertyProjectionWriter::new(config)
        .write_fallible(
            &path,
            ManifestGeneration(1),
            10,
            defs,
            records,
            PersistentPropertyProjectionDescriptorTree::new(
                desc.clone(),
                GraphDescriptorTreeBuildConfig::default(),
            ),
        )
        .unwrap();
    PersistentPropertyProjectionReader::open(
        &path,
        output.manifest,
        PersistentPropertyProjectionDescriptorTree::new(
            desc,
            GraphDescriptorTreeBuildConfig::default(),
        ),
        Arc::new(SegmentCache::new(16 * 1024 * 1024)),
        StoreId(1),
        NonZeroU64::new(16 * 1024 * 1024).unwrap(),
    )
    .unwrap()
}

fn build_live_overlay_store(dir: &Path) -> GraphStore {
    let mut catalog = Catalog::default();
    let mut store = GraphStore::open_with_durability_and_replay_config(
        dir,
        &mut catalog,
        DurabilityPolicy::SyncOnCheckpoint,
        WalReplayConfig {
            residency_mode: StorageResidencyMode::OutOfCore,
            ..WalReplayConfig::default()
        },
    )
    .unwrap();
    store
        .commit_relational_transaction(
            &mut catalog,
            RelationalTransaction {
                writes: vec![RelationalWrite::CreateTable(RelationalTableSchema {
                    materialized_view: None,
                    name: "orders".into(),
                    columns: vec![
                        RelationalColumnSchema {
                            name: "id".into(),
                            scalar_type: RelationalScalarType::BigInt,
                            nullable: false,
                            default: None,
                        },
                        RelationalColumnSchema {
                            name: "payload".into(),
                            scalar_type: RelationalScalarType::Text,
                            nullable: false,
                            default: None,
                        },
                    ],
                    primary_key: vec!["id".into()],
                    unique_constraints: Vec::new(),
                    foreign_keys: Vec::new(),
                    indexes: Vec::new(),
                })],
            },
        )
        .unwrap();
    let base_rows = (0..500i64)
        .map(|k| {
            RelationalRow::new(vec![
                RelationalValue::BigInt(k),
                RelationalValue::Text(format!("base-{k:04}")),
            ])
        })
        .collect();
    store
        .commit_relational_transaction(
            &mut catalog,
            RelationalTransaction {
                writes: vec![RelationalWrite::Insert {
                    table: "orders".into(),
                    rows: base_rows,
                    mode: RelationalInsertMode::Replace,
                }],
            },
        )
        .unwrap();
    store.checkpoint(&catalog).unwrap();
    for step in 0..250i64 {
        let key_val = 10_000 + step;
        store
            .commit_relational_transaction(
                &mut catalog,
                RelationalTransaction {
                    writes: vec![RelationalWrite::Insert {
                        table: "orders".into(),
                        rows: vec![RelationalRow::new(vec![
                            RelationalValue::BigInt(key_val),
                            RelationalValue::Text(format!("live-{step:04}")),
                        ])],
                        mode: RelationalInsertMode::Replace,
                    }],
                },
            )
            .unwrap();
    }
    store
}

fn main() {
    let dir = bench_dir("suite");
    let _guard = TempDirGuard(dir.clone());

    // 1a. Property projection in-memory build (no temp spill file + zero-alloc len)
    let build_nodes: Vec<NodeRecord> = (0..3_000u64)
        .map(|i| NodeRecord {
            id: NodeId(i + 1),
            labels: BTreeSet::from([LabelId(1)]),
            properties: BTreeMap::from([
                ("k".to_string(), Value::Int((i % 500) as i64)),
                ("s".to_string(), Value::String(format!("val-{i:05}"))),
            ]),
        })
        .collect();
    let build_defs = vec![
        PersistentPropertyProjectionDefinition {
            label_id: LabelId(1),
            property: "k".to_string(),
            kind: PersistentPropertyProjectionKind::Equality,
            complete: true,
        },
        PersistentPropertyProjectionDefinition {
            label_id: LabelId(1),
            property: "s".to_string(),
            kind: PersistentPropertyProjectionKind::Range,
            complete: true,
        },
    ];
    let build_config = PersistentPropertyProjectionConfig {
        target_block_bytes: NonZeroU64::new(4096).unwrap(),
        memory_budget_bytes: NonZeroU64::new(32 * 1024 * 1024).unwrap(),
        ..PersistentPropertyProjectionConfig::default()
    };
    let mut build_seq = 0u64;
    bench_workload("proj_build_in_memory_3k", 20, || {
        build_seq += 1;
        let sub = dir.join(format!("build-{build_seq}"));
        std::fs::create_dir_all(&sub).unwrap();
        let path = sub.join("proj.hawdb");
        let desc = desc_paths(&sub, "proj");
        let out = PersistentPropertyProjectionWriter::new(build_config)
            .write_fallible(
                &path,
                ManifestGeneration(build_seq),
                build_seq,
                build_defs.clone(),
                build_nodes
                    .iter()
                    .cloned()
                    .map(|n| Ok(PersistentPropertyProjectionRecord::Node(n))),
                PersistentPropertyProjectionDescriptorTree::new(
                    desc,
                    GraphDescriptorTreeBuildConfig::default(),
                ),
            )
            .unwrap();
        let dig = out.manifest.entry_count ^ (out.manifest.block_count << 16);
        let _ = std::fs::remove_dir_all(&sub);
        dig
    });

    // 1b & 1c. Property projection early-exit equality & mid-block stop
    let proj_dir = dir.join("proj-read");
    std::fs::create_dir_all(&proj_dir).unwrap();
    let proj_reader = build_projection_fixture(&proj_dir);
    bench_workload("proj_eq_early_exit_first_block", 200, || {
        let mut acc = 0u64;
        proj_reader
            .scan_equality_candidates(LabelId(1), "k", &Value::Int(0), |id| {
                acc = acc.wrapping_add(id.0);
                Ok(CanonicalScanControl::Continue)
            })
            .unwrap();
        acc
    });
    bench_workload("proj_limit1_stop_mid_block", 200, || {
        let mut acc = 0u64;
        proj_reader
            .scan_equality_candidates(LabelId(1), "k", &Value::Int(0), |id| {
                acc = id.0;
                Ok(CanonicalScanControl::Stop)
            })
            .unwrap();
        acc
    });

    // 2. COW live overlay point lookups & range scans under 250 small commits
    let overlay_dir = dir.join("live-overlay");
    std::fs::create_dir_all(&overlay_dir).unwrap();
    let overlay_store = build_live_overlay_store(&overlay_dir);
    let overlay_reader = overlay_store
        .open_relational_row_snapshot_reader()
        .unwrap()
        .unwrap();
    let task = RuntimeTaskContext::default();
    let probe_keys: Vec<RelationalKey> = (0..100i64)
        .map(|i| RelationalKey(vec![RelationalValue::BigInt(i)]))
        .collect();
    bench_workload("live_overlay_point_100_base_keys_250_commits", 100, || {
        let mut hydration = RelationalHydrationBudget::default();
        let mut acc = 0u64;
        for key in &probe_keys {
            let (row, _) = overlay_reader
                .point_projected(
                    "orders",
                    key,
                    &[1],
                    RelationalRowPageSnapshotReadLimits::default(),
                    &mut hydration,
                    &task,
                )
                .unwrap();
            if let Some(row) = row {
                acc = acc.wrapping_add(row.fields.len() as u64);
            }
        }
        acc
    });
    bench_workload("live_overlay_range_scan_250_commits", 50, || {
        let mut hydration = RelationalHydrationBudget::default();
        let mut acc = 0u64;
        overlay_reader
            .visit_projected_range(
                RelationalRowPageProjectedRange {
                    table: "orders",
                    lower: Bound::Unbounded,
                    upper: Bound::Unbounded,
                    requested_fields: &[1],
                },
                RelationalRowPageSnapshotReadLimits::default(),
                &mut hydration,
                &task,
                |row| {
                    acc = acc.wrapping_add(row.fields.len() as u64);
                    true
                },
            )
            .unwrap();
        acc
    });

    // 3. BlockSegmentSource warm reads through SegmentCache
    let block_dir = dir.join("block-mode");
    std::fs::create_dir_all(&block_dir).unwrap();
    let mut catalog = Catalog::default();
    let mut store = GraphStore::open_with_durability_and_replay_config(
        &block_dir,
        &mut catalog,
        DurabilityPolicy::default(),
        WalReplayConfig {
            checkpoint_block_mode: CheckpointBlockMode::Block,
            residency_mode: StorageResidencyMode::OutOfCore,
            ..WalReplayConfig::default()
        },
    )
    .unwrap();
    let mut node_ids = Vec::with_capacity(64);
    for i in 0..64i64 {
        let id = store
            .create_node(
                &mut catalog,
                "Item",
                BTreeMap::from([
                    ("id".to_string(), Value::Int(i)),
                    (
                        "body".to_string(),
                        Value::String(format!("payload-{i:04}-{}", "a".repeat(128))),
                    ),
                ]),
            )
            .unwrap();
        node_ids.push(id);
    }
    store.checkpoint(&catalog).unwrap();
    drop(store);
    let mut reopened_catalog = Catalog::default();
    let reopened = GraphStore::open_with_durability_and_replay_config(
        &block_dir,
        &mut reopened_catalog,
        DurabilityPolicy::default(),
        WalReplayConfig {
            residency_mode: StorageResidencyMode::OutOfCore,
            ..WalReplayConfig::default()
        },
    )
    .unwrap();
    bench_workload("block_segment_source_warm_read_x64", 100, || {
        let mut acc = 0u64;
        for &id in &node_ids {
            if let Some(node) = reopened.node_owned(id).unwrap() {
                acc = acc.wrapping_add(node.id.0);
            }
        }
        acc
    });

    // 4. Cold raw-segment SegmentCache fills via FileSegmentRangeReader (single vs double CRC32C)
    let raw_file = dir.join("raw-segments.bin");
    let seg_len = 256 * 1024usize;
    let seg_count = 16usize;
    let mut raw_bytes = vec![0u8; seg_len * seg_count];
    for (idx, b) in raw_bytes.iter_mut().enumerate() {
        *b = ((idx.wrapping_mul(31)) & 0xff) as u8;
    }
    std::fs::write(&raw_file, &raw_bytes).unwrap();
    let ranges: Vec<SegmentReadRange> = (0..seg_count)
        .map(|i| {
            let offset = (i * seg_len) as u64;
            let digest = content_digest(&raw_bytes[i * seg_len..(i + 1) * seg_len]);
            SegmentReadRange::new(
                1,
                (i + 1) as u64,
                offset,
                NonZeroU64::new(seg_len as u64).unwrap(),
            )
            .with_content_digest(digest)
        })
        .collect();
    bench_workload("raw_segment_cache_fill_16x256k", 40, || {
        let cache = Arc::new(SegmentCache::new((seg_len * seg_count * 2) as u64));
        let mut reader =
            FileSegmentRangeReader::new().with_cache(cache, StoreId(9), ManifestGeneration(1));
        reader.register(1, &raw_file);
        let mut acc = 0u64;
        for range in &ranges {
            let read = reader.read_range_with_report(range).unwrap();
            acc = acc.wrapping_add(read.payload.len() as u64);
        }
        acc
    });
}
