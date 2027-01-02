// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

//! Focused regression tests for #2204 covering:
//! 1. Property projection 3-way early-exit, immediate mid-block `Stop`,
//!    in-memory skip-spill build, and cross-numeric range safety.
//! 2. COW `CowSegmentedMap`-backed `RelationalRowPageLiveOverlay` with many
//!    small commits, single live range merge source, and snapshot isolation.
//! 3. `BlockSegmentSource` wired through `SegmentCache` on `CheckpointBlockMode::Block`.
//! 4. `SegmentCache::insert_prehashed` and single-pass `Value::Vector` decode integrity.

use crate::cache::{
    content_digest, ManifestGeneration, RepresentationKind, SegmentCache, SegmentCacheKey, StoreId,
};
use crate::canonical::CanonicalScanControl;
use crate::config::{CheckpointBlockMode, DurabilityPolicy, StorageResidencyMode, WalReplayConfig};
use crate::graph_descriptor_tree::{GraphDescriptorTreeBuildConfig, GraphDescriptorTreePaths};
use crate::property_projection::{
    PersistentPropertyProjectionConfig, PersistentPropertyProjectionDefinition,
    PersistentPropertyProjectionDescriptorTree, PersistentPropertyProjectionKind,
    PersistentPropertyProjectionReader, PersistentPropertyProjectionRecord,
    PersistentPropertyProjectionWriter,
};
use crate::relational::{
    RelationalColumnSchema, RelationalHydrationBudget, RelationalInsertMode, RelationalKey,
    RelationalRow, RelationalRowPageProjectedRange, RelationalRowPageSnapshotReadLimits,
    RelationalScalarType, RelationalTableSchema, RelationalTransaction, RelationalValue,
    RelationalWrite,
};
use crate::schema::Catalog;
use crate::store::GraphStore;
use crate::{NodeId, NodeRecord};
use hawdb_core::{Decimal, LabelId, RuntimeTaskContext, Value, Vector};
use std::collections::{BTreeMap, BTreeSet};
use std::num::NonZeroU64;
use std::ops::Bound;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

static SEQ: AtomicU64 = AtomicU64::new(1);

fn unique_dir(label: &str) -> PathBuf {
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let seq = SEQ.fetch_add(1, Ordering::Relaxed);
    let dir = std::env::temp_dir().join(format!(
        "hawdb-perf-2204-{label}-{}-{seq}-{nanos}",
        std::process::id()
    ));
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

fn descriptor_paths(root: &Path, stem: &str) -> GraphDescriptorTreePaths {
    GraphDescriptorTreePaths::new(
        root.join(format!("{stem}.desc.pages.hawdb")),
        root.join(format!("{stem}.desc.root.hawdb")),
    )
}

fn make_node(id: u64, key: &str, value: Value) -> NodeRecord {
    NodeRecord {
        id: NodeId(id),
        labels: BTreeSet::from([LabelId(1)]),
        properties: BTreeMap::from([(key.to_string(), value)]),
    }
}

#[test]
fn property_projection_early_exit_skips_trailing_blocks_stops_mid_block_and_skips_spill() {
    let root = unique_dir("proj-early-exit");
    let path = root.join("projection.hawdb");
    let desc = descriptor_paths(&root, "projection");
    let definitions = vec![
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
        target_block_bytes: NonZeroU64::new(256).unwrap(),
        memory_budget_bytes: NonZeroU64::new(4 * 1024 * 1024).unwrap(),
        ..PersistentPropertyProjectionConfig::default()
    };
    let records = (0..400u64).map(|i| {
        Ok(PersistentPropertyProjectionRecord::Node(NodeRecord {
            id: NodeId(i + 1),
            labels: BTreeSet::from([LabelId(1)]),
            properties: BTreeMap::from([
                ("k".to_string(), Value::Int((i / 4) as i64)),
                ("s".to_string(), Value::String(format!("str-{i:04}"))),
            ]),
        }))
    });
    let output = PersistentPropertyProjectionWriter::new(config)
        .write_fallible(
            &path,
            ManifestGeneration(1),
            10,
            definitions,
            records,
            PersistentPropertyProjectionDescriptorTree::new(
                desc.clone(),
                GraphDescriptorTreeBuildConfig::default(),
            ),
        )
        .unwrap();
    // Fits in memory -> zero temp spill runs created.
    assert_eq!(output.report.spill_run_count, 0);
    assert_eq!(output.report.spill_bytes, 0);
    assert!(output.manifest.block_count > 20);

    let reader = PersistentPropertyProjectionReader::open(
        &path,
        output.manifest,
        PersistentPropertyProjectionDescriptorTree::new(
            desc,
            GraphDescriptorTreeBuildConfig::default(),
        ),
        Arc::new(SegmentCache::new(1024 * 1024)),
        StoreId(11),
        NonZeroU64::new(1024 * 1024).unwrap(),
    )
    .unwrap();

    // 1. Probing the earliest key must stop immediately after the first block
    //    past upper bound instead of scanning all trailing blocks.
    let mut hits = Vec::new();
    let (eq_report, eq_control) = reader
        .scan_equality_candidates(LabelId(1), "k", &Value::Int(0), |id| {
            hits.push(id.0);
            Ok(CanonicalScanControl::Continue)
        })
        .unwrap();
    assert_eq!(hits, vec![1, 2, 3, 4]);
    assert_eq!(eq_control, CanonicalScanControl::Continue);
    assert!(
        eq_report.blocks_considered <= 2,
        "expected early exit after first non-matching block, got {}",
        eq_report.blocks_considered
    );

    // 2. Returning `CanonicalScanControl::Stop` stops candidate delivery and
    //    skips all trailing blocks while still validating every entry in the
    //    already-selected block.
    let mut first_only = Vec::new();
    let (stop_report, stop_control) = reader
        .scan_equality_candidates(LabelId(1), "k", &Value::Int(0), |id| {
            first_only.push(id.0);
            Ok(CanonicalScanControl::Stop)
        })
        .unwrap();
    assert_eq!(first_only, vec![1]);
    assert_eq!(stop_control, CanonicalScanControl::Stop);
    assert_eq!(eq_report.blocks_read, 1);
    assert_eq!(stop_report.blocks_read, 1);
    assert_eq!(stop_report.candidates_returned, 1);
    assert_eq!(stop_report.entries_decoded, eq_report.entries_decoded);
    assert!(
        stop_report.entries_decoded > stop_report.candidates_returned,
        "selected block should decode trailing entries after Stop for full structural validation"
    );

    // 3. String range scan stops past upper bound.
    let lower = (Value::String("str-0005".to_string()), true);
    let upper = (Value::String("str-0010".to_string()), true);
    let mut range_hits = Vec::new();
    let (range_report, _) = reader
        .scan_range_candidates(LabelId(1), "s", Some(&lower), Some(&upper), |id| {
            range_hits.push(id.0);
            Ok(CanonicalScanControl::Continue)
        })
        .unwrap();
    assert_eq!(range_hits, (6..=11).collect::<Vec<_>>());
    assert!(
        range_report.blocks_considered <= 4,
        "string range should stop past upper bound, considered {}",
        range_report.blocks_considered
    );

    std::fs::remove_dir_all(&root).unwrap();
}

#[test]
fn property_projection_numeric_range_early_exit_preserves_cross_numeric_matches() {
    let root = unique_dir("proj-cross-numeric");
    let path = root.join("projection.hawdb");
    let desc = descriptor_paths(&root, "projection");
    let definitions = vec![PersistentPropertyProjectionDefinition {
        label_id: LabelId(1),
        property: "v".to_string(),
        kind: PersistentPropertyProjectionKind::Range,
        complete: true,
    }];
    let config = PersistentPropertyProjectionConfig {
        target_block_bytes: NonZeroU64::new(96).unwrap(),
        memory_budget_bytes: NonZeroU64::new(1024 * 1024).unwrap(),
        ..PersistentPropertyProjectionConfig::default()
    };
    let mut nodes = Vec::new();
    for i in 0..40u64 {
        nodes.push(make_node(i + 1, "v", Value::Int((i * 10) as i64)));
    }
    // Float and Decimal values <= 15 sort AFTER Int(390) in Value::Ord!
    nodes.push(make_node(101, "v", Value::Float(5.5)));
    nodes.push(make_node(
        102,
        "v",
        Value::Decimal(Decimal::new(125, 1).unwrap()),
    ));
    nodes.push(make_node(
        103,
        "v",
        Value::Decimal(Decimal::new(5000, 1).unwrap()),
    ));

    let output = PersistentPropertyProjectionWriter::new(config)
        .write_fallible(
            &path,
            ManifestGeneration(1),
            10,
            definitions,
            nodes
                .into_iter()
                .map(|n| Ok(PersistentPropertyProjectionRecord::Node(n))),
            PersistentPropertyProjectionDescriptorTree::new(
                desc.clone(),
                GraphDescriptorTreeBuildConfig::default(),
            ),
        )
        .unwrap();

    let reader = PersistentPropertyProjectionReader::open(
        &path,
        output.manifest,
        PersistentPropertyProjectionDescriptorTree::new(
            desc,
            GraphDescriptorTreeBuildConfig::default(),
        ),
        Arc::new(SegmentCache::new(1024 * 1024)),
        StoreId(12),
        NonZeroU64::new(1024 * 1024).unwrap(),
    )
    .unwrap();

    let upper = (Value::Int(15), true);
    let mut matched = Vec::new();
    reader
        .scan_range_candidates(LabelId(1), "v", None, Some(&upper), |id| {
            matched.push(id.0);
            Ok(CanonicalScanControl::Continue)
        })
        .unwrap();
    // Int(0)->1, Int(10)->2, Float(5.5)->101, Decimal(12.5)->102 must all match.
    assert_eq!(matched, vec![1, 2, 101, 102]);
    std::fs::remove_dir_all(&root).unwrap();
}

#[test]
fn cow_live_overlay_collapses_many_commits_into_one_range_source_and_preserves_snapshots() {
    let dir = unique_dir("cow-live-overlay");
    let mut catalog = Catalog::default();
    let mut store = GraphStore::open_with_durability_and_replay_config(
        &dir,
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
                    name: "items".into(),
                    columns: vec![
                        RelationalColumnSchema {
                            name: "id".into(),
                            scalar_type: RelationalScalarType::BigInt,
                            nullable: false,
                            default: None,
                        },
                        RelationalColumnSchema {
                            name: "body".into(),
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
    let base_rows = (0..10i64)
        .map(|k| {
            RelationalRow::new(vec![
                RelationalValue::BigInt(k),
                RelationalValue::Text(format!("base-{k}")),
            ])
        })
        .collect();
    store
        .commit_relational_transaction(
            &mut catalog,
            RelationalTransaction {
                writes: vec![RelationalWrite::Insert {
                    table: "items".into(),
                    rows: base_rows,
                    mode: RelationalInsertMode::Replace,
                }],
            },
        )
        .unwrap();
    store.checkpoint(&catalog).unwrap();

    let mut mid_reader = None;
    for step in 0..128i64 {
        let key_val = 100 + step;
        store
            .commit_relational_transaction(
                &mut catalog,
                RelationalTransaction {
                    writes: vec![RelationalWrite::Insert {
                        table: "items".into(),
                        rows: vec![RelationalRow::new(vec![
                            RelationalValue::BigInt(key_val),
                            RelationalValue::Text(format!("live-{step}")),
                        ])],
                        mode: RelationalInsertMode::Replace,
                    }],
                },
            )
            .unwrap();
        if step == 63 {
            mid_reader = store.open_relational_row_snapshot_reader().unwrap();
        }
    }

    let mid = mid_reader.unwrap();
    let latest = store
        .open_relational_row_snapshot_reader()
        .unwrap()
        .unwrap();
    let task = RuntimeTaskContext::default();
    let mut hydration = RelationalHydrationBudget::default();

    // Pinned mid-snapshot sees key 163 but not key 164; latest sees both.
    let (mid_163, _) = mid
        .point_projected(
            "items",
            &RelationalKey(vec![RelationalValue::BigInt(163)]),
            &[1],
            RelationalRowPageSnapshotReadLimits::default(),
            &mut hydration,
            &task,
        )
        .unwrap();
    assert!(mid_163.is_some());
    let (mid_164, _) = mid
        .point_projected(
            "items",
            &RelationalKey(vec![RelationalValue::BigInt(164)]),
            &[1],
            RelationalRowPageSnapshotReadLimits::default(),
            &mut hydration,
            &task,
        )
        .unwrap();
    assert!(mid_164.is_none());
    let (latest_164, point_report) = latest
        .point_projected(
            "items",
            &RelationalKey(vec![RelationalValue::BigInt(164)]),
            &[1],
            RelationalRowPageSnapshotReadLimits::default(),
            &mut hydration,
            &task,
        )
        .unwrap();
    assert!(latest_164.is_some());
    assert_eq!(point_report.live_batches_examined, 1);

    // Range scan across all 128 live commits must use only ONE live merge source.
    let mut keys = Vec::new();
    let report = latest
        .visit_projected_range(
            RelationalRowPageProjectedRange {
                table: "items",
                lower: Bound::Unbounded,
                upper: Bound::Unbounded,
                requested_fields: &[1],
            },
            RelationalRowPageSnapshotReadLimits::default(),
            &mut hydration,
            &task,
            |row| {
                keys.push(row.primary_key);
                true
            },
        )
        .unwrap();
    assert_eq!(keys.len(), 138);
    assert_eq!(report.overlay_merge_sources, 1);

    drop(mid);
    drop(latest);
    drop(store);
    std::fs::remove_dir_all(&dir).unwrap();
}

#[test]
fn block_segment_source_caches_reads_and_vector_decode_preserves_integrity() {
    let dir = unique_dir("block-source-cache");
    let mut catalog = Catalog::default();
    let mut store = GraphStore::open_with_durability_and_replay_config(
        &dir,
        &mut catalog,
        DurabilityPolicy::default(),
        WalReplayConfig {
            checkpoint_block_mode: CheckpointBlockMode::Block,
            residency_mode: StorageResidencyMode::OutOfCore,
            ..WalReplayConfig::default()
        },
    )
    .unwrap();
    let vec_val = Vector::new(&[1.0_f32, 2.5, -3.25, 4.0]).unwrap();
    let node_id = store
        .create_node(
            &mut catalog,
            "Embedding",
            BTreeMap::from([("vec".to_string(), Value::Vector(vec_val.clone()))]),
        )
        .unwrap();
    store.checkpoint(&catalog).unwrap();
    drop(store);

    let mut reopened_catalog = Catalog::default();
    let reopened = GraphStore::open_with_durability_and_replay_config(
        &dir,
        &mut reopened_catalog,
        DurabilityPolicy::default(),
        WalReplayConfig {
            residency_mode: StorageResidencyMode::OutOfCore,
            ..WalReplayConfig::default()
        },
    )
    .unwrap();
    let before = reopened.segment_cache_snapshot().unwrap();
    let first = reopened.node_owned(node_id).unwrap().unwrap();
    assert_eq!(first.properties.get("vec"), Some(&Value::Vector(vec_val)));
    let after_first = reopened.segment_cache_snapshot().unwrap();
    assert!(
        after_first.hit_count + after_first.miss_count > before.hit_count + before.miss_count,
        "BlockSegmentSource read must consult SegmentCache: before={before:?} after={after_first:?}"
    );
    let second = reopened.node_owned(node_id).unwrap().unwrap();
    assert_eq!(second.id, node_id);
    let after_second = reopened.segment_cache_snapshot().unwrap();
    assert!(
        after_second.hit_count > after_first.hit_count,
        "warm BlockSegmentSource read should hit SegmentCache: before={after_first:?} after={after_second:?}"
    );
    assert_eq!(after_second.miss_count, after_first.miss_count);

    // Also verify SegmentCache::insert_prehashed directly.
    let cache = SegmentCache::new(64 * 1024);
    let payload = b"prehashed-raw-segment-payload".to_vec();
    let key = SegmentCacheKey {
        store_id: StoreId(77),
        manifest_generation: ManifestGeneration(1),
        segment_id: 1,
        content_digest: content_digest(&payload),
        representation: RepresentationKind::RawBytes,
    };
    let lease = cache.insert_prehashed(key, payload.clone()).unwrap();
    assert_eq!(&*lease, payload.as_slice());
    let hit = cache.get(&key).unwrap();
    assert_eq!(&*hit, payload.as_slice());

    drop(reopened);
    std::fs::remove_dir_all(&dir).unwrap();
}
