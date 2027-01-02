// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

//! Non-`cfg(test)` production benchmark for binary WAL property batch encoding,
//! persistent WAL commit (`SyncOnCheckpoint`), and WAL replay (`graph_apply`).
//!
//! Uses only public `hawdb_storage` APIs so the exact same benchmark source
//! compiles and runs unmodified on both baseline and candidate revisions.

use hawdb_core::{Catalog, Value};
use hawdb_storage::config::DurabilityPolicy;
use hawdb_storage::mutation::GraphMutation;
use hawdb_storage::store::GraphStore;
use hawdb_storage::wal::binary::encode_binary_wal_record;
use hawdb_storage::wal::{WalEntry, WalOp};
use hawdb_storage::{NodeId, RelId};
use std::collections::BTreeMap;
use std::hint::black_box;
use std::path::PathBuf;
use std::time::{Instant, SystemTime, UNIX_EPOCH};

const WARMUP_ITERS: usize = 3;
const MEASURE_ITERS: usize = 11;

fn sample_properties(index: u64) -> BTreeMap<String, Value> {
    BTreeMap::from([
        (
            "title".to_string(),
            Value::String(format!("doc-{index:06}")),
        ),
        (
            "summary".to_string(),
            Value::String(format!(
                "summary payload for record {index} carrying realistic property text"
            )),
        ),
        ("tag".to_string(), Value::String("knowledge".to_string())),
        ("rank".to_string(), Value::Int(index as i64)),
        ("score".to_string(), Value::Float((index as f64) * 0.25)),
        ("active".to_string(), Value::Bool(index.is_multiple_of(2))),
    ])
}

fn temp_dir(prefix: &str) -> PathBuf {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("clock after epoch")
        .as_nanos();
    let dir = std::env::temp_dir().join(format!(
        "hawdb-bench-{prefix}-{}-{nanos}",
        std::process::id()
    ));
    std::fs::create_dir_all(&dir).expect("create bench dir");
    dir
}

fn bench_wal_encode_create_nodes(entry: &WalEntry) -> u64 {
    let bytes = encode_binary_wal_record(black_box(entry), black_box(11)).expect("encode batch");
    let checksum = bytes
        .iter()
        .fold(bytes.len() as u64, |acc, &b| acc.wrapping_add(u64::from(b)));
    black_box(&bytes);
    checksum
}

fn bench_persistent_batch_commit(
    store: &mut GraphStore,
    catalog: &mut Catalog,
    mutations: &[GraphMutation],
) -> u64 {
    let summary = store
        .commit_mutations(catalog, mutations.to_vec())
        .expect("commit batch mutations");
    summary.rows.len() as u64
}

fn bench_persistent_single_creates(
    store: &mut GraphStore,
    catalog: &mut Catalog,
    props: &[BTreeMap<String, Value>],
) -> u64 {
    let mut count = 0u64;
    for prop_map in props {
        let _id = store
            .create_node(catalog, "Note", prop_map.clone())
            .expect("create node");
        count = count.wrapping_add(1);
    }
    count
}

fn bench_persistent_wal_replay(dir: &PathBuf, expected_nodes: usize) -> u64 {
    let mut catalog = Catalog::default();
    let store =
        GraphStore::open_with_durability(dir, &mut catalog, DurabilityPolicy::SyncOnCheckpoint)
            .expect("reopen and replay WAL");
    assert_eq!(store.node_count_for_label(None), expected_nodes);
    let stats = store.basic_statistics();
    let digest = stats
        .node_count
        .wrapping_mul(31)
        .wrapping_add(stats.relationship_count);
    black_box(&store);
    digest
}

fn measure<F: FnMut() -> u64>(name: &str, mut f: F) {
    let mut expected = None;
    for _ in 0..WARMUP_ITERS {
        let digest = f();
        if let Some(prev) = expected {
            assert_eq!(digest, prev, "{name}: digest drift during warmup");
        }
        expected = Some(digest);
    }
    let mut samples_us = Vec::with_capacity(MEASURE_ITERS);
    for _ in 0..MEASURE_ITERS {
        let start = Instant::now();
        let digest = f();
        let elapsed_us = start.elapsed().as_secs_f64() * 1_000_000.0;
        assert_eq!(Some(digest), expected, "{name}: digest drift");
        samples_us.push(elapsed_us);
    }
    samples_us.sort_by(|a, b| a.total_cmp(b));
    let median_us = samples_us[samples_us.len() / 2];
    let min_us = samples_us[0];
    let max_us = samples_us[samples_us.len() - 1];
    println!(
        "BENCH name={name} median_us={median_us:.2} min_us={min_us:.2} max_us={max_us:.2} digest={}",
        expected.unwrap_or(0)
    );
}

fn main() {
    let node_ops: Vec<WalOp> = (0..512u64)
        .map(|id| WalOp::CreateNode {
            id: NodeId(id),
            label: "Note".to_string(),
            properties: sample_properties(id),
        })
        .collect();
    let node_entry = WalEntry {
        lsn: 1,
        op: WalOp::Batch(node_ops),
    };
    let rel_ops: Vec<WalOp> = (0..512u64)
        .map(|id| WalOp::CreateRelationship {
            id: RelId(id),
            source: NodeId(id),
            target: NodeId(id + 1),
            rel_type: "LINKS".to_string(),
            properties: sample_properties(id),
        })
        .collect();
    let rel_entry = WalEntry {
        lsn: 1,
        op: WalOp::Batch(rel_ops),
    };
    let batch_mutations: Vec<GraphMutation> = (0..512u64)
        .map(|id| GraphMutation::CreateNode {
            label: "Note".to_string(),
            properties: sample_properties(id),
        })
        .collect();
    let single_props: Vec<BTreeMap<String, Value>> = (0..256u64).map(sample_properties).collect();

    // Seed one persisted WAL directory (no checkpoint) for deterministic replay measurements.
    let replay_dir = temp_dir("wal-replay");
    {
        let mut catalog = Catalog::default();
        let mut store = GraphStore::open_with_durability(
            &replay_dir,
            &mut catalog,
            DurabilityPolicy::SyncOnCheckpoint,
        )
        .expect("open replay seed store");
        store
            .commit_mutations(&mut catalog, batch_mutations.clone())
            .expect("seed replay WAL");
        assert_eq!(store.node_count_for_label(None), 512);
    }

    let batch_dir = temp_dir("wal-batch");
    let mut batch_catalog = Catalog::default();
    let mut batch_store = GraphStore::open_with_durability(
        &batch_dir,
        &mut batch_catalog,
        DurabilityPolicy::SyncOnCheckpoint,
    )
    .expect("open persistent batch store");

    let single_dir = temp_dir("wal-single");
    let mut single_catalog = Catalog::default();
    let mut single_store = GraphStore::open_with_durability(
        &single_dir,
        &mut single_catalog,
        DurabilityPolicy::SyncOnCheckpoint,
    )
    .expect("open persistent single store");

    measure("wal_encode_batch_create_nodes_512", || {
        bench_wal_encode_create_nodes(&node_entry)
    });
    measure("wal_encode_batch_create_rels_512", || {
        bench_wal_encode_create_nodes(&rel_entry)
    });
    measure("persistent_commit_batch_512_nodes", || {
        bench_persistent_batch_commit(&mut batch_store, &mut batch_catalog, &batch_mutations)
    });
    measure("persistent_create_256_nodes_single", || {
        bench_persistent_single_creates(&mut single_store, &mut single_catalog, &single_props)
    });
    measure("persistent_wal_replay_512_nodes", || {
        bench_persistent_wal_replay(&replay_dir, 512)
    });

    drop(batch_store);
    drop(single_store);
    let _ = std::fs::remove_dir_all(&batch_dir);
    let _ = std::fs::remove_dir_all(&single_dir);
    let _ = std::fs::remove_dir_all(&replay_dir);
}
