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

use super::*;
use crate::config::{CheckpointBlockMode, DurabilityPolicy, StorageResidencyMode, WalReplayConfig};
use crate::schema::Catalog;
use std::collections::BTreeMap;
use std::time::{SystemTime, UNIX_EPOCH};

fn unique_dir(label: &str) -> std::path::PathBuf {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    std::env::temp_dir().join(format!("hawdb-block-checkpoint-{label}-{nanos}"))
}

fn block_config() -> WalReplayConfig {
    WalReplayConfig {
        checkpoint_block_mode: CheckpointBlockMode::Block,
        residency_mode: StorageResidencyMode::OutOfCore,
        ..WalReplayConfig::default()
    }
}

fn reopen_config() -> WalReplayConfig {
    WalReplayConfig {
        residency_mode: StorageResidencyMode::OutOfCore,
        ..WalReplayConfig::default()
    }
}

#[test]
fn block_checkpoint_round_trips_and_reopens_without_the_monolithic_artifact() {
    let path = unique_dir("round-trip");
    let mut catalog = Catalog::default();
    let mut store = GraphStore::open_with_durability_and_replay_config(
        &path,
        &mut catalog,
        DurabilityPolicy::default(),
        block_config(),
    )
    .unwrap();
    let first = store
        .create_node(
            &mut catalog,
            "Document",
            BTreeMap::from([("body".to_string(), Value::String("hello".into()))]),
        )
        .unwrap();
    let second = store
        .create_node(&mut catalog, "Document", BTreeMap::new())
        .unwrap();
    store
        .create_relationship(
            &mut catalog,
            first,
            second,
            "MENTIONS",
            BTreeMap::from([("weight".to_string(), Value::Int(7))]),
        )
        .unwrap();
    store.checkpoint(&catalog).unwrap();
    let generation = store.durable.as_ref().unwrap().checkpoint_epoch;
    assert!(!path
        .join(crate::artifact_files::canonical_artifact_generation_file(
            generation
        ))
        .exists());
    assert!(path
        .join(crate::canonical::canonical_segment_descriptor_page_file(
            generation
        ))
        .exists());
    let reader = store.canonical_base.as_ref().unwrap();
    assert_eq!(
        reader.get_node(first).unwrap().unwrap().properties["body"],
        Value::String("hello".into())
    );
    assert_eq!(reader.manifest().node_count, 2);
    assert_eq!(reader.manifest().relationship_count, 1);

    let mut nodes = Vec::new();
    reader
        .scan_nodes(|node| {
            nodes.push(node.id);
            Ok(())
        })
        .unwrap();
    assert_eq!(nodes, vec![first, second]);

    drop(store);
    let mut catalog = Catalog::default();
    let reopened = GraphStore::open_with_durability_and_replay_config(
        &path,
        &mut catalog,
        DurabilityPolicy::default(),
        reopen_config(),
    )
    .unwrap();
    let reader = reopened.canonical_base.as_ref().unwrap();
    assert_eq!(
        reader.get_node(first).unwrap().unwrap().properties["body"],
        Value::String("hello".into())
    );
    assert_eq!(reader.manifest().relationship_count, 1);
    drop(reopened);

    let mut catalog = Catalog::default();
    let mut store = GraphStore::open_with_durability_and_replay_config(
        &path,
        &mut catalog,
        DurabilityPolicy::default(),
        reopen_config(),
    )
    .unwrap();
    store
        .set_node_properties_by_ids(
            &mut catalog,
            &[first],
            &[crate::mutation::NodeSetAssignment {
                property: "body".to_string(),
                value: crate::mutation::NodeSetValue::Value(Value::String("updated".into())),
            }],
        )
        .unwrap();
    store.checkpoint(&catalog).unwrap();
    let next_generation = store.durable.as_ref().unwrap().checkpoint_epoch;
    assert!(next_generation > generation);
    assert!(!path
        .join(crate::artifact_files::canonical_artifact_generation_file(
            next_generation
        ))
        .exists());
    let reader = store.canonical_base.as_ref().unwrap();
    assert_eq!(
        reader.get_node(first).unwrap().unwrap().properties["body"],
        Value::String("updated".into())
    );
    assert_eq!(reader.manifest().relationship_count, 1);
    drop(store);

    let mut catalog = Catalog::default();
    let reopened = GraphStore::open_with_durability_and_replay_config(
        &path,
        &mut catalog,
        DurabilityPolicy::default(),
        reopen_config(),
    )
    .unwrap();
    let reader = reopened.canonical_base.as_ref().unwrap();
    assert_eq!(
        reader.get_node(first).unwrap().unwrap().properties["body"],
        Value::String("updated".into())
    );
    let scrub = reader.deep_scrub().unwrap();
    assert_eq!(scrub.records_checked, 3);
    drop(reopened);
    std::fs::remove_dir_all(path).unwrap();
}

#[test]
fn block_checkpoint_reuses_unchanged_stable_buckets() {
    let path = unique_dir("sharing");
    let mut catalog = Catalog::default();
    let mut store = GraphStore::open_with_durability_and_replay_config(
        &path,
        &mut catalog,
        DurabilityPolicy::default(),
        block_config(),
    )
    .unwrap();
    let mut nodes = Vec::new();
    for index in 0..2_500 {
        nodes.push(
            store
                .create_node(
                    &mut catalog,
                    "Document",
                    BTreeMap::from([("rank".to_string(), Value::Int(index))]),
                )
                .unwrap(),
        );
    }
    store.checkpoint(&catalog).unwrap();
    let block_directory = path.join("objects").join("checkpoint-block");
    let first_blocks = std::fs::read_dir(&block_directory).unwrap().count();
    assert!(first_blocks >= 3);

    store
        .set_node_properties_by_ids(
            &mut catalog,
            &[nodes[7]],
            &[crate::mutation::NodeSetAssignment {
                property: "rank".to_string(),
                value: crate::mutation::NodeSetValue::Value(Value::Int(-1)),
            }],
        )
        .unwrap();
    store.checkpoint(&catalog).unwrap();
    let second_blocks = std::fs::read_dir(&block_directory).unwrap().count();
    assert_eq!(
        second_blocks,
        first_blocks + 1,
        "one changed stable bucket must publish exactly one new block"
    );
    let reader = store.canonical_base.as_ref().unwrap();
    assert_eq!(
        reader.get_node(nodes[7]).unwrap().unwrap().properties["rank"],
        Value::Int(-1)
    );
    assert_eq!(
        reader.get_node(nodes[1_500]).unwrap().unwrap().properties["rank"],
        Value::Int(1_500)
    );
    drop(store);
    std::fs::remove_dir_all(path).unwrap();
}

#[test]
fn block_checkpoint_scrubs_backs_up_and_restores() {
    let path = unique_dir("backup");
    let backup = unique_dir("backup-copy");
    let restored = unique_dir("restored");
    let mut catalog = Catalog::default();
    let mut store = GraphStore::open_with_durability_and_replay_config(
        &path,
        &mut catalog,
        DurabilityPolicy::default(),
        block_config(),
    )
    .unwrap();
    let node = store
        .create_node(
            &mut catalog,
            "Document",
            BTreeMap::from([("body".to_string(), Value::String("backup".into()))]),
        )
        .unwrap();
    store.checkpoint(&catalog).unwrap();
    store.scrub_storage().unwrap();
    store.backup_to(&catalog, &backup).unwrap();
    drop(store);
    restore_storage_backup(&backup, &restored).unwrap();

    let mut catalog = Catalog::default();
    let reopened = GraphStore::open_with_durability_and_replay_config(
        &restored,
        &mut catalog,
        DurabilityPolicy::default(),
        reopen_config(),
    )
    .unwrap();
    assert_eq!(
        reopened
            .canonical_base
            .as_ref()
            .unwrap()
            .get_node(node)
            .unwrap()
            .unwrap()
            .properties["body"],
        Value::String("backup".into())
    );
    drop(reopened);
    std::fs::remove_dir_all(path).unwrap();
    std::fs::remove_dir_all(backup).unwrap();
    std::fs::remove_dir_all(restored).unwrap();
}

#[test]
fn block_publication_faults_leave_the_previous_complete_generation() {
    use hawdb_storage::checkpoint_block_publication::{
        set_checkpoint_block_publication_failpoint, CheckpointBlockPublicationFailpoint,
    };
    for failpoint in [
        CheckpointBlockPublicationFailpoint::AfterBlock,
        CheckpointBlockPublicationFailpoint::AfterTable,
        CheckpointBlockPublicationFailpoint::AfterDescriptorPage,
        CheckpointBlockPublicationFailpoint::AfterManifest,
    ] {
        let path = unique_dir(&format!("fault-{failpoint:?}"));
        let mut catalog = Catalog::default();
        let mut store = GraphStore::open_with_durability_and_replay_config(
            &path,
            &mut catalog,
            DurabilityPolicy::default(),
            block_config(),
        )
        .unwrap();
        let node = store
            .create_node(
                &mut catalog,
                "Document",
                BTreeMap::from([("body".to_string(), Value::String("old".into()))]),
            )
            .unwrap();
        store.checkpoint(&catalog).unwrap();
        store
            .set_node_properties_by_ids(
                &mut catalog,
                &[node],
                &[crate::mutation::NodeSetAssignment {
                    property: "body".to_string(),
                    value: crate::mutation::NodeSetValue::Value(Value::String("new".into())),
                }],
            )
            .unwrap();
        set_checkpoint_block_publication_failpoint(Some(failpoint));
        assert!(
            store.checkpoint(&catalog).is_err(),
            "{failpoint:?} must fail the checkpoint"
        );
        drop(store);

        let mut catalog = Catalog::default();
        let reopened = GraphStore::open_with_durability_and_replay_config(
            &path,
            &mut catalog,
            DurabilityPolicy::default(),
            reopen_config(),
        )
        .unwrap();
        assert_eq!(
            reopened
                .canonical_base
                .as_ref()
                .unwrap()
                .get_node(node)
                .unwrap()
                .unwrap()
                .properties["body"],
            Value::String("old".into()),
            "{failpoint:?} exposed a partial generation"
        );
        drop(reopened);
        std::fs::remove_dir_all(path).unwrap();
    }
}

#[test]
#[ignore = "manual Mem-shaped COW measurement"]
fn block_checkpoint_mem_shaped_cow_measurement() {
    use crate::mutation::GraphMutation;
    const NODES: usize = 100_000;
    const UPDATES: usize = 1_000;
    const BODY_BYTES: usize = 1_300;
    let path = unique_dir("mem-shaped");
    let mut catalog = Catalog::default();
    let mut store = GraphStore::open_with_durability_and_replay_config(
        &path,
        &mut catalog,
        DurabilityPolicy::default(),
        block_config(),
    )
    .unwrap();
    let body = "x".repeat(BODY_BYTES);
    let mut ids = Vec::with_capacity(NODES);
    for chunk in 0..NODES.div_ceil(512) {
        let count = 512.min(NODES - chunk * 512);
        let mutations = (0..count)
            .map(|_| GraphMutation::CreateNode {
                label: "Document".into(),
                properties: BTreeMap::from([("body".to_string(), Value::String(body.clone()))]),
            })
            .collect();
        store.commit_mutations(&mut catalog, mutations).unwrap();
    }
    ids.extend(store.nodes.values().map(|node| node.id));
    ids.sort();
    assert_eq!(ids.len(), NODES);
    store.checkpoint(&catalog).unwrap();
    let block_directory = path.join("objects").join("checkpoint-block");
    let full_blocks = std::fs::read_dir(&block_directory).unwrap().count();
    let full_bytes: u64 = std::fs::read_dir(&block_directory)
        .unwrap()
        .map(|entry| entry.unwrap().metadata().unwrap().len())
        .sum();
    store
        .set_node_properties_by_ids(
            &mut catalog,
            &ids[..UPDATES],
            &[crate::mutation::NodeSetAssignment {
                property: "body".to_string(),
                value: crate::mutation::NodeSetValue::Value(Value::String("updated".into())),
            }],
        )
        .unwrap();
    store.checkpoint(&catalog).unwrap();
    let delta_blocks = std::fs::read_dir(&block_directory).unwrap().count() - full_blocks;
    let total_bytes: u64 = std::fs::read_dir(&block_directory)
        .unwrap()
        .map(|entry| entry.unwrap().metadata().unwrap().len())
        .sum();
    let delta_bytes = total_bytes - full_bytes;
    println!(
        "mem-shaped block fixture: nodes={NODES} updates={UPDATES} body={BODY_BYTES} full_blocks={full_blocks} full_bytes={full_bytes} delta_blocks={delta_blocks} delta_bytes={delta_bytes}"
    );
    assert!(
        delta_blocks <= 2,
        "one stable bucket must not rewrite the graph"
    );
    assert!(
        delta_bytes < full_bytes / 4,
        "one-percent update wrote {delta_bytes} of {full_bytes} full bytes"
    );
    drop(store);
    std::fs::remove_dir_all(path).unwrap();
}

#[test]
fn block_checkpoint_backup_persists_nested_directories_and_parent_across_power_loss() {
    use crate::file_descriptors::ProjectFileDescriptors;
    use crate::power_loss::image::{CrashPlan, ImageLimits};
    use crate::power_loss::PowerLossModel;

    let anchor = unique_dir("backup-power-loss");
    let source = anchor.join("source");
    let backup = anchor.join("backup");
    let files = ProjectFileDescriptors::acquire_with_capacity_limit(&anchor, 64, true).unwrap();
    let model = PowerLossModel::attach(&files, ImageLimits::default()).unwrap();

    let mut catalog = Catalog::default();
    let mut store = GraphStore::open_with_durability_and_replay_config(
        &source,
        &mut catalog,
        DurabilityPolicy::default(),
        block_config(),
    )
    .unwrap();
    let node = store
        .create_node(
            &mut catalog,
            "Document",
            BTreeMap::from([("body".to_string(), Value::String("durable-backup".into()))]),
        )
        .unwrap();
    store.checkpoint(&catalog).unwrap();
    store.backup_to(&catalog, &backup).unwrap();
    let captured = model.capture().unwrap();
    drop(store);
    drop(model);
    drop(files);

    // Losing every unsynchronized operation after `backup_to` acknowledges must
    // still preserve `backup/` in its parent directory and nested
    // `objects/checkpoint-block/` subdirectories.
    let crashed = captured.crash(&CrashPlan::default()).unwrap();
    let materialized = unique_dir("backup-power-loss-image");
    let restored = unique_dir("backup-power-loss-restored");
    crashed.materialize(&materialized).unwrap();
    let crashed_backup = materialized.join("backup");
    assert!(crashed_backup.is_dir(), "backup dir entry lost in parent");
    assert!(
        crashed_backup
            .join("objects")
            .join("checkpoint-block")
            .is_dir(),
        "nested backup subdirectory lost across power loss"
    );
    restore_storage_backup(&crashed_backup, &restored).unwrap();

    let mut catalog = Catalog::default();
    let reopened = GraphStore::open_with_durability_and_replay_config(
        &restored,
        &mut catalog,
        DurabilityPolicy::default(),
        reopen_config(),
    )
    .unwrap();
    assert_eq!(
        reopened
            .canonical_base
            .as_ref()
            .unwrap()
            .get_node(node)
            .unwrap()
            .unwrap()
            .properties["body"],
        Value::String("durable-backup".into())
    );
    drop(reopened);
    std::fs::remove_dir_all(anchor).unwrap();
    std::fs::remove_dir_all(materialized).unwrap();
    std::fs::remove_dir_all(restored).unwrap();
}
