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
use crate::cache::{ManifestGeneration, SegmentCache, StoreId};
use crate::canonical::{CanonicalSegmentConfig, CanonicalSegmentReader, CanonicalSegmentWriter};
use hawdb_core::{LabelId, RelTypeId, Value};
use hawdb_integrity::{Sha256Digest, SHA256_BYTES};
use std::collections::{BTreeMap, BTreeSet};
use std::num::NonZeroU64;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

fn test_root(label: &str) -> PathBuf {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    std::env::temp_dir().join(format!("hawdb-canonical-block-{label}-{nanos}"))
}

fn cleanup(path: &Path) {
    let _ = std::fs::remove_dir_all(path);
    let _ = std::fs::remove_file(path);
}

fn nodes() -> Vec<NodeRecord> {
    (0..64)
        .map(|id| NodeRecord {
            id: NodeId(id),
            labels: BTreeSet::from([LabelId(7)]),
            properties: BTreeMap::from([
                ("name".to_string(), Value::String(format!("node-{id}"))),
                ("rank".to_string(), Value::Int(id as i64)),
            ]),
        })
        .collect()
}

fn relationships() -> Vec<RelRecord> {
    (0..32)
        .map(|id| RelRecord {
            id: RelId(id),
            source: NodeId(id),
            target: NodeId(id + 1),
            rel_type: RelTypeId(3),
            properties: BTreeMap::from([("weight".to_string(), Value::Int(id as i64))]),
        })
        .collect()
}

fn block_config() -> CheckpointBlockPlanConfig {
    CheckpointBlockPlanConfig {
        bucket_keys: NonZeroU64::new(4).unwrap(),
        target_block_bytes: NonZeroU64::new(1024).unwrap(),
        spill_namespace: None,
    }
}

#[test]
fn block_reader_matches_the_monolithic_reader() {
    let root = test_root("differential");
    let path = root.join("canonical.hawdb");
    std::fs::create_dir_all(&root).unwrap();
    let nodes = nodes();
    let relationships = relationships();

    let manifest = CanonicalSegmentWriter::new(CanonicalSegmentConfig {
        target_segment_bytes: NonZeroU64::new(1024).unwrap(),
        max_record_bytes: NonZeroU64::new(16 * 1024 * 1024).unwrap(),
    })
    .write(&path, ManifestGeneration(7), &nodes, &relationships)
    .unwrap();
    let cache = Arc::new(SegmentCache::new(1024 * 1024));
    let monolithic = CanonicalSegmentReader::open(
        &path,
        manifest,
        cache,
        StoreId(1),
        NonZeroU64::new(1024 * 1024).unwrap(),
    )
    .unwrap();

    let mut store = ImmutableObjectStore::open(root.join("objects")).unwrap();
    let generation = write_generation(
        &mut store,
        7,
        9,
        block_config(),
        nodes.clone(),
        relationships.clone(),
    )
    .unwrap();
    let block = CanonicalBlockReader::open(&store, generation.manifest()).unwrap();
    assert_eq!(block.generation(), 7);

    for node in &nodes {
        assert_eq!(block.get_node(node.id).unwrap().as_ref(), Some(node));
        assert_eq!(monolithic.get_node(node.id).unwrap().as_ref(), Some(node));
    }
    for relationship in &relationships {
        assert_eq!(
            block.get_relationship(relationship.id).unwrap().as_ref(),
            Some(relationship)
        );
        assert_eq!(
            monolithic
                .get_relationship(relationship.id)
                .unwrap()
                .as_ref(),
            Some(relationship)
        );
    }

    let mut block_nodes = Vec::new();
    block
        .scan_nodes(|node| {
            block_nodes.push(node);
            Ok(())
        })
        .unwrap();
    let mut segment_nodes = Vec::new();
    monolithic
        .scan_nodes(|node| {
            segment_nodes.push(node);
            Ok(())
        })
        .unwrap();
    assert_eq!(block_nodes, segment_nodes);

    let mut block_relationships = Vec::new();
    block
        .scan_relationships(|relationship| {
            block_relationships.push(relationship);
            Ok(())
        })
        .unwrap();
    let mut segment_relationships = Vec::new();
    monolithic
        .scan_relationships(|relationship| {
            segment_relationships.push(relationship);
            Ok(())
        })
        .unwrap();
    assert_eq!(block_relationships, segment_relationships);

    drop(store);
    let reopened = ImmutableObjectStore::open(root.join("objects")).unwrap();
    let block = CanonicalBlockReader::open(&reopened, generation.manifest()).unwrap();
    assert_eq!(block.get_node(NodeId(17)).unwrap(), Some(nodes[17].clone()));

    cleanup(&root);
}

#[test]
fn block_reader_fails_closed_on_missing_or_corrupt_blocks() {
    for corrupt in [false, true] {
        let root = test_root(if corrupt { "corrupt" } else { "missing" });
        let mut store = ImmutableObjectStore::open(&root).unwrap();
        let generation =
            write_generation(&mut store, 7, 9, block_config(), nodes(), relationships()).unwrap();
        let references = checkpoint_block_publication::checkpoint_block_generation_references(
            &store,
            generation.manifest(),
        )
        .unwrap();
        for block in references.blocks() {
            let path = store.object_path(*block);
            if corrupt {
                std::fs::write(path, b"corrupt block").unwrap();
            } else {
                std::fs::remove_file(path).unwrap();
            }
        }
        let reader = CanonicalBlockReader::open(&store, generation.manifest()).unwrap();
        assert!(reader.get_node(NodeId(0)).is_err());
        cleanup(&root);
    }
}

#[test]
fn block_writer_rejects_a_spill_namespace() {
    let root = test_root("spill");
    let mut store = ImmutableObjectStore::open(&root).unwrap();
    let mut config = block_config();
    config.spill_namespace = Some(Sha256Digest::from_bytes([9; SHA256_BYTES]));
    assert!(matches!(
        write_generation(&mut store, 1, 1, config, nodes(), relationships()),
        Err(CanonicalBlockError::SpillNamespaceUnsupported)
    ));
    cleanup(&root);
}
