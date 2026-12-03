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
use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

fn test_root(label: &str) -> PathBuf {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    std::env::temp_dir().join(format!("hawdb-block-writer-{label}-{nanos}"))
}

fn cleanup(path: &Path) {
    let _ = std::fs::remove_dir_all(path);
}

fn records() -> (Vec<NodeRecord>, Vec<RelRecord>) {
    let nodes = (0..257)
        .map(|id| NodeRecord {
            id: NodeId(id),
            labels: BTreeSet::from([LabelId(3), LabelId(7)]),
            properties: BTreeMap::from([
                ("name".to_string(), Value::String(format!("node-{id}"))),
                ("rank".to_string(), Value::Int(id as i64)),
            ]),
        })
        .collect();
    let relationships = (0..131)
        .map(|id| RelRecord {
            id: RelId(id),
            source: NodeId(id),
            target: NodeId(id + 1),
            rel_type: RelTypeId(5),
            properties: BTreeMap::from([("weight".to_string(), Value::Int(id as i64))]),
        })
        .collect();
    (nodes, relationships)
}

fn config() -> CanonicalSegmentConfig {
    CanonicalSegmentConfig {
        target_segment_bytes: NonZeroU64::new(2 * 1024).unwrap(),
        max_record_bytes: NonZeroU64::new(64 * 1024).unwrap(),
    }
}

#[test]
fn block_generation_serves_the_same_records_as_monolithic_segments() {
    let root = test_root("differential");
    let descriptor_path = root.join(crate::artifact_files::canonical_artifact_generation_file(9));
    let object_root = root.join("objects");
    let (nodes, relationships) = records();
    let work = CheckpointWorkContext::default();
    let mut writer = BlockPreparation::new(crate::canonical::BlockPreparationOptions {
        object_root: object_root.clone(),
        descriptor_path: descriptor_path.clone(),
        generation: ManifestGeneration(9),
        source_commit_epoch: 11,
        config: config(),
        spill_path: root.join("property-spill.hawdb"),
        spill_tree: crate::property_spill::PersistentPropertySpillDescriptorTree::new(
            crate::graph_descriptor_tree::GraphDescriptorTreePaths::new(
                root.join("property-spill.pages.hawdb"),
                root.join("property-spill.root.hawdb"),
            ),
            crate::graph_descriptor_tree::GraphDescriptorTreeBuildConfig::default(),
        ),
        work: work.clone(),
    })
    .unwrap();
    for node in &nodes {
        writer.append_node(node, &work).unwrap();
    }
    writer.finish_nodes(&work).unwrap();
    for relationship in &relationships {
        writer.append_relationship(relationship, &work).unwrap();
    }
    let (manifest, spill, generation) = writer.finish(&work).unwrap();
    assert_eq!(spill.value_count, 0);
    assert_eq!(manifest.manifest.generation, ManifestGeneration(9));
    assert_eq!(manifest.manifest.node_count, nodes.len() as u64);
    assert_eq!(
        manifest.manifest.relationship_count,
        relationships.len() as u64
    );
    assert!(manifest.manifest.segment_count > 2);
    assert!(manifest.manifest.property_keys.is_empty());

    let store = ImmutableObjectStore::open(object_root).unwrap();
    let references = checkpoint_block_publication::checkpoint_block_generation_references(
        &store,
        generation.manifest(),
    )
    .unwrap();
    assert_eq!(
        references.table_data().len() as u64,
        manifest.manifest.segment_count
    );
    let reader = CanonicalSegmentReader::open_blocks(
        descriptor_path.clone(),
        manifest.manifest.clone(),
        store,
        references.table_data(),
        Arc::new(SegmentCache::new(1024 * 1024)),
        StoreId(1),
        NonZeroU64::new(1024 * 1024).unwrap(),
    )
    .unwrap();
    assert_eq!(reader.manifest().generation, ManifestGeneration(9));

    for node in &nodes {
        assert_eq!(reader.get_node(node.id).unwrap().as_ref(), Some(node));
    }
    for relationship in &relationships {
        assert_eq!(
            reader.get_relationship(relationship.id).unwrap().as_ref(),
            Some(relationship)
        );
    }
    let mut scanned_nodes = Vec::new();
    reader
        .scan_nodes(|node| {
            scanned_nodes.push(node);
            Ok(())
        })
        .unwrap();
    assert_eq!(scanned_nodes, nodes);
    let mut scanned_relationships = Vec::new();
    reader
        .scan_relationships(|relationship| {
            scanned_relationships.push(relationship);
            Ok(())
        })
        .unwrap();
    assert_eq!(scanned_relationships, relationships);
    let scrub = reader.deep_scrub().unwrap();
    assert_eq!(scrub.segments_checked, manifest.manifest.segment_count);
    assert_eq!(
        scrub.records_checked,
        nodes.len() as u64 + relationships.len() as u64
    );

    drop(reader);
    let store = ImmutableObjectStore::open(root.join("objects")).unwrap();
    let reopened = CanonicalSegmentReader::open_blocks(
        descriptor_path,
        manifest.manifest,
        store,
        references.table_data(),
        Arc::new(SegmentCache::new(1024 * 1024)),
        StoreId(1),
        NonZeroU64::new(1024 * 1024).unwrap(),
    )
    .unwrap();
    assert_eq!(
        reopened.get_node(NodeId(123)).unwrap(),
        Some(nodes[123].clone())
    );
    cleanup(&root);
}

#[test]
fn monolithic_and_block_generations_decode_identically() {
    let root = test_root("monolithic");
    let monolithic_path = root.join("canonical.hawdb");
    std::fs::create_dir_all(&root).unwrap();
    let (nodes, relationships) = records();
    let monolithic_manifest = CanonicalSegmentWriter::new(CanonicalSegmentConfig {
        target_segment_bytes: NonZeroU64::new(2 * 1024).unwrap(),
        max_record_bytes: NonZeroU64::new(64 * 1024).unwrap(),
    })
    .write(
        &monolithic_path,
        ManifestGeneration(9),
        &nodes,
        &relationships,
    )
    .unwrap();
    let monolithic = CanonicalSegmentReader::open(
        &monolithic_path,
        monolithic_manifest,
        Arc::new(SegmentCache::new(1024 * 1024)),
        StoreId(1),
        NonZeroU64::new(1024 * 1024).unwrap(),
    )
    .unwrap();

    let descriptor_path = root.join(crate::artifact_files::canonical_artifact_generation_file(9));
    let object_root = root.join("objects");
    let work = CheckpointWorkContext::default();
    let mut writer = BlockPreparation::new(crate::canonical::BlockPreparationOptions {
        object_root: object_root.clone(),
        descriptor_path: descriptor_path.clone(),
        generation: ManifestGeneration(9),
        source_commit_epoch: 11,
        config: config(),
        spill_path: root.join("property-spill.hawdb"),
        spill_tree: crate::property_spill::PersistentPropertySpillDescriptorTree::new(
            crate::graph_descriptor_tree::GraphDescriptorTreePaths::new(
                root.join("property-spill.pages.hawdb"),
                root.join("property-spill.root.hawdb"),
            ),
            crate::graph_descriptor_tree::GraphDescriptorTreeBuildConfig::default(),
        ),
        work: work.clone(),
    })
    .unwrap();
    for node in &nodes {
        writer.append_node(node, &work).unwrap();
    }
    writer.finish_nodes(&work).unwrap();
    for relationship in &relationships {
        writer.append_relationship(relationship, &work).unwrap();
    }
    let (manifest, spill, generation) = writer.finish(&work).unwrap();
    assert_eq!(spill.value_count, 0);
    let store = ImmutableObjectStore::open(object_root).unwrap();
    let references = checkpoint_block_publication::checkpoint_block_generation_references(
        &store,
        generation.manifest(),
    )
    .unwrap();
    let block = CanonicalSegmentReader::open_blocks(
        descriptor_path,
        manifest.manifest,
        store,
        references.table_data(),
        Arc::new(SegmentCache::new(1024 * 1024)),
        StoreId(1),
        NonZeroU64::new(1024 * 1024).unwrap(),
    )
    .unwrap();

    let mut monolithic_nodes = Vec::new();
    monolithic
        .scan_nodes(|node| {
            monolithic_nodes.push(node);
            Ok(())
        })
        .unwrap();
    let mut block_nodes = Vec::new();
    block
        .scan_nodes(|node| {
            block_nodes.push(node);
            Ok(())
        })
        .unwrap();
    assert_eq!(block_nodes, monolithic_nodes);

    let mut monolithic_relationships = Vec::new();
    monolithic
        .scan_relationships(|relationship| {
            monolithic_relationships.push(relationship);
            Ok(())
        })
        .unwrap();
    let mut block_relationships = Vec::new();
    block
        .scan_relationships(|relationship| {
            block_relationships.push(relationship);
            Ok(())
        })
        .unwrap();
    assert_eq!(block_relationships, monolithic_relationships);

    cleanup(&root);
}

#[test]
fn block_reader_fails_closed_on_a_missing_block() {
    let root = test_root("missing");
    let descriptor_path = root.join(crate::artifact_files::canonical_artifact_generation_file(9));
    let object_root = root.join("objects");
    let (nodes, relationships) = records();
    let work = CheckpointWorkContext::default();
    let mut writer = BlockPreparation::new(crate::canonical::BlockPreparationOptions {
        object_root: object_root.clone(),
        descriptor_path: descriptor_path.clone(),
        generation: ManifestGeneration(9),
        source_commit_epoch: 11,
        config: config(),
        spill_path: root.join("property-spill.hawdb"),
        spill_tree: crate::property_spill::PersistentPropertySpillDescriptorTree::new(
            crate::graph_descriptor_tree::GraphDescriptorTreePaths::new(
                root.join("property-spill.pages.hawdb"),
                root.join("property-spill.root.hawdb"),
            ),
            crate::graph_descriptor_tree::GraphDescriptorTreeBuildConfig::default(),
        ),
        work: work.clone(),
    })
    .unwrap();
    for node in &nodes {
        writer.append_node(node, &work).unwrap();
    }
    writer.finish_nodes(&work).unwrap();
    for relationship in &relationships {
        writer.append_relationship(relationship, &work).unwrap();
    }
    let (manifest, spill, generation) = writer.finish(&work).unwrap();
    assert_eq!(spill.value_count, 0);
    let store = ImmutableObjectStore::open(object_root.clone()).unwrap();
    let references = checkpoint_block_publication::checkpoint_block_generation_references(
        &store,
        generation.manifest(),
    )
    .unwrap();
    let reader = CanonicalSegmentReader::open_blocks(
        descriptor_path,
        manifest.manifest,
        store,
        references.table_data(),
        Arc::new(SegmentCache::new(1024 * 1024)),
        StoreId(1),
        NonZeroU64::new(1024 * 1024).unwrap(),
    )
    .unwrap();
    let store = ImmutableObjectStore::open(object_root).unwrap();
    let entry = references
        .table_data()
        .entries()
        .iter()
        .find(|entry| entry.kind == CheckpointBlockKind::CanonicalNodes && entry.first_key == 0)
        .unwrap();
    std::fs::remove_file(store.object_path(entry.block)).unwrap();
    assert!(reader.get_node(NodeId(0)).is_err());
    cleanup(&root);
}

#[test]
fn block_flush_cancellation_keeps_accumulated_records_for_retry() {
    use crate::background::CheckpointWorkProbe;
    use crate::canonical::checkpoint_writer::tests::{governor, local};
    use hawdb_core::RuntimeTaskContext;
    use hawdb_qos::RuntimeWorkRequest;
    use std::sync::Arc;

    let root = test_root("flush-cancel");
    let descriptor_path = root.join(crate::artifact_files::canonical_artifact_generation_file(9));
    let object_root = root.join("objects");
    let (nodes, relationships) = records();
    let ceiling = 16 * 1024 * 1024;
    let governor = governor(ceiling);
    let permit = governor
        .try_admit(RuntimeWorkRequest::background_maintenance(ceiling).with_io_wave_slots(1))
        .unwrap();
    let work = CheckpointWorkContext::new(permit.bind_task_context(RuntimeTaskContext::default()))
        .with_scheduler(local());
    let mut writer = BlockPreparation::new(crate::canonical::BlockPreparationOptions {
        object_root: object_root.clone(),
        descriptor_path: descriptor_path.clone(),
        generation: ManifestGeneration(9),
        source_commit_epoch: 11,
        config: config(),
        spill_path: root.join("property-spill.hawdb"),
        spill_tree: crate::property_spill::PersistentPropertySpillDescriptorTree::new(
            crate::graph_descriptor_tree::GraphDescriptorTreePaths::new(
                root.join("property-spill.pages.hawdb"),
                root.join("property-spill.root.hawdb"),
            ),
            crate::graph_descriptor_tree::GraphDescriptorTreeBuildConfig::default(),
        ),
        work: work.clone(),
    })
    .unwrap();
    for node in &nodes {
        writer.append_node(node, &work).unwrap();
    }
    let probe = Arc::new(CheckpointWorkProbe::default());
    probe
        .cancel_after
        .store(1, std::sync::atomic::Ordering::SeqCst);
    let denied = probe.context(local());
    assert!(
        writer.finish_nodes(&denied).is_err(),
        "the interrupted flush must be observed"
    );
    writer.finish_nodes(&work).unwrap();
    for relationship in &relationships {
        writer.append_relationship(relationship, &work).unwrap();
    }
    let (manifest, _spill, generation) = writer.finish(&work).unwrap();
    let store = ImmutableObjectStore::open(object_root).unwrap();
    let references = checkpoint_block_publication::checkpoint_block_generation_references(
        &store,
        generation.manifest(),
    )
    .unwrap();
    let reader = CanonicalSegmentReader::open_blocks(
        descriptor_path,
        manifest.manifest,
        store,
        references.table_data(),
        Arc::new(SegmentCache::new(1024 * 1024)),
        StoreId(1),
        NonZeroU64::new(1024 * 1024).unwrap(),
    )
    .unwrap();
    for node in &nodes {
        assert_eq!(reader.get_node(node.id).unwrap().as_ref(), Some(node));
    }
    for relationship in &relationships {
        assert_eq!(
            reader.get_relationship(relationship.id).unwrap().as_ref(),
            Some(relationship)
        );
    }
    cleanup(&root);
}

#[test]
fn block_preparation_creation_propagates_filesystem_failures() {
    let root = test_root("init-failure");
    std::fs::create_dir_all(&root).unwrap();
    let object_root = root.join("not-a-directory");
    std::fs::write(&object_root, b"occupied").unwrap();
    let descriptor_path = root.join(crate::artifact_files::canonical_artifact_generation_file(9));
    let result = BlockPreparation::new(crate::canonical::BlockPreparationOptions {
        object_root,
        descriptor_path,
        generation: ManifestGeneration(9),
        source_commit_epoch: 11,
        config: config(),
        spill_path: root.join("property-spill.hawdb"),
        spill_tree: crate::property_spill::PersistentPropertySpillDescriptorTree::new(
            crate::graph_descriptor_tree::GraphDescriptorTreePaths::new(
                root.join("property-spill.pages.hawdb"),
                root.join("property-spill.root.hawdb"),
            ),
            crate::graph_descriptor_tree::GraphDescriptorTreeBuildConfig::default(),
        ),
        work: CheckpointWorkContext::default(),
    });
    assert!(result.is_err(), "object namespace refusal must be returned");
    cleanup(&root);
}

#[test]
fn block_publication_failure_retries_the_same_segment() {
    use crate::checkpoint_block_publication::{
        set_checkpoint_block_publication_failpoint, CheckpointBlockPublicationFailpoint,
    };
    let root = test_root("publish-retry");
    let descriptor_path = root.join(crate::artifact_files::canonical_artifact_generation_file(9));
    let object_root = root.join("objects");
    let (nodes, relationships) = records();
    let work = CheckpointWorkContext::default();
    let mut writer = BlockPreparation::new(crate::canonical::BlockPreparationOptions {
        object_root: object_root.clone(),
        descriptor_path: descriptor_path.clone(),
        generation: ManifestGeneration(9),
        source_commit_epoch: 11,
        config: config(),
        spill_path: root.join("property-spill.hawdb"),
        spill_tree: crate::property_spill::PersistentPropertySpillDescriptorTree::new(
            crate::graph_descriptor_tree::GraphDescriptorTreePaths::new(
                root.join("property-spill.pages.hawdb"),
                root.join("property-spill.root.hawdb"),
            ),
            crate::graph_descriptor_tree::GraphDescriptorTreeBuildConfig::default(),
        ),
        work: work.clone(),
    })
    .unwrap();
    for node in &nodes {
        writer.append_node(node, &work).unwrap();
    }
    set_checkpoint_block_publication_failpoint(Some(
        CheckpointBlockPublicationFailpoint::AfterBlock,
    ));
    assert!(writer.finish_nodes(&work).is_err());
    writer.finish_nodes(&work).unwrap();
    for relationship in &relationships {
        writer.append_relationship(relationship, &work).unwrap();
    }
    let (manifest, _spill, generation) = writer.finish(&work).unwrap();
    let store = ImmutableObjectStore::open(object_root).unwrap();
    let references = checkpoint_block_publication::checkpoint_block_generation_references(
        &store,
        generation.manifest(),
    )
    .unwrap();
    let reader = CanonicalSegmentReader::open_blocks(
        descriptor_path,
        manifest.manifest,
        store,
        references.table_data(),
        Arc::new(SegmentCache::new(1024 * 1024)),
        StoreId(1),
        NonZeroU64::new(1024 * 1024).unwrap(),
    )
    .unwrap();
    for node in &nodes {
        assert_eq!(reader.get_node(node.id).unwrap().as_ref(), Some(node));
    }
    cleanup(&root);
}

#[test]
fn block_writer_refuses_payload_allocation_when_governor_denies_new_memory() {
    use hawdb_core::{
        RuntimeMemoryController, RuntimeMemoryError, RuntimeMemoryPermit, RuntimeTaskContext,
    };
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
    #[derive(Debug, Default)]
    struct Gate {
        deny: AtomicBool,
        refused: AtomicUsize,
    }
    #[derive(Debug)]
    struct Permit(u64);
    impl RuntimeMemoryPermit for Permit {
        fn bytes(&self) -> u64 {
            self.0
        }
    }
    impl RuntimeMemoryController for Gate {
        fn reserve(
            &self,
            bytes: u64,
            _ceiling: u64,
        ) -> Result<Box<dyn RuntimeMemoryPermit>, RuntimeMemoryError> {
            if self.deny.load(Ordering::SeqCst) {
                self.refused.fetch_add(1, Ordering::SeqCst);
                return Err(RuntimeMemoryError::AdmissionDenied {
                    requested_bytes: bytes,
                    available_bytes: 0,
                    retryable: true,
                });
            }
            Ok(Box::new(Permit(bytes)))
        }
    }
    let root = test_root("denied-record-memory");
    let gate = Arc::new(Gate::default());
    let work = CheckpointWorkContext::new(
        RuntimeTaskContext::default().with_memory_controller(gate.clone()),
    );
    let mut writer = BlockPreparation::new(BlockPreparationOptions {
        object_root: root.join("objects"),
        descriptor_path: root.join("canonical.hawdb"),
        generation: ManifestGeneration(9),
        source_commit_epoch: 11,
        config: CanonicalSegmentConfig::default(),
        spill_path: root.join("property-spill.hawdb"),
        spill_tree: crate::property_spill::PersistentPropertySpillDescriptorTree::new(
            crate::graph_descriptor_tree::GraphDescriptorTreePaths::new(
                root.join("property-spill.pages.hawdb"),
                root.join("property-spill.root.hawdb"),
            ),
            crate::graph_descriptor_tree::GraphDescriptorTreeBuildConfig::default(),
        ),
        work: work.clone(),
    })
    .unwrap();
    let node = NodeRecord {
        id: NodeId(0),
        labels: BTreeSet::from([LabelId(3)]),
        properties: BTreeMap::from([("body".into(), Value::String("x".repeat(1024 * 1024)))]),
    };
    gate.deny.store(true, Ordering::SeqCst);
    let result = writer.append_node(&node, &work);
    assert!(matches!(
        result,
        Err(CanonicalSegmentError::Work(CheckpointWorkError::Memory(_)))
    ));
    assert_eq!(gate.refused.load(Ordering::SeqCst), 1);
    assert!(writer.accumulator.is_empty());
    gate.deny.store(false, Ordering::SeqCst);
    let retry = CheckpointWorkContext::new(
        RuntimeTaskContext::default().with_memory_controller(gate.clone()),
    );
    writer.append_node(&node, &retry).unwrap();
    assert_eq!(writer.accumulator.record_count, 1);
    gate.deny.store(true, Ordering::SeqCst);
    assert!(matches!(
        writer.finish_nodes(&retry),
        Err(CanonicalSegmentError::Work(CheckpointWorkError::Memory(_)))
    ));
    assert_eq!(writer.accumulator.record_count, 1);
    gate.deny.store(false, Ordering::SeqCst);
    writer.finish_nodes(&retry).unwrap();
    let relationship = RelRecord {
        id: RelId(1),
        source: node.id,
        target: node.id,
        rel_type: RelTypeId(5),
        properties: BTreeMap::from([("body".into(), Value::String("y".repeat(1024 * 1024)))]),
    };
    gate.deny.store(true, Ordering::SeqCst);
    assert!(matches!(
        writer.append_relationship(&relationship, &retry),
        Err(CanonicalSegmentError::Work(CheckpointWorkError::Memory(_)))
    ));
    assert!(writer.accumulator.is_empty());
    gate.deny.store(false, Ordering::SeqCst);
    writer.append_relationship(&relationship, &retry).unwrap();
    writer.flush(&retry).unwrap();
    gate.deny.store(true, Ordering::SeqCst);
    assert!(matches!(
        writer.finish(&retry),
        Err(CanonicalSegmentError::Work(CheckpointWorkError::Memory(_)))
    ));
    assert_eq!(
        writer.entries.len(),
        2,
        "publication refusal must not consume the table entries"
    );
    gate.deny.store(false, Ordering::SeqCst);
    let (manifest, _, generation) = writer.finish(&retry).unwrap();
    assert_eq!(manifest.manifest.node_count, 1);
    assert_eq!(manifest.manifest.relationship_count, 1);
    let store = ImmutableObjectStore::open(root.join("objects")).unwrap();
    let references = checkpoint_block_publication::checkpoint_block_generation_references(
        &store,
        generation.manifest(),
    )
    .unwrap();
    let reader = CanonicalSegmentReader::open_blocks(
        root.join("canonical.hawdb"),
        manifest.manifest,
        store,
        references.table_data(),
        Arc::new(SegmentCache::new(4 * 1024 * 1024)),
        StoreId(1),
        NonZeroU64::new(4 * 1024 * 1024).unwrap(),
    )
    .unwrap();
    assert_eq!(reader.get_node(node.id).unwrap(), Some(node));
    assert_eq!(
        reader.get_relationship(relationship.id).unwrap(),
        Some(relationship)
    );
    drop(writer);
    cleanup(&root);
}

#[test]
fn block_finish_resumes_every_io_cut_with_owned_spill_publication() {
    use crate::background::CheckpointWorkProbe;
    use crate::canonical::checkpoint_writer::tests::local;
    use std::sync::atomic::Ordering;

    let node = records().0.remove(0);
    let make = |root: &Path| {
        let work = CheckpointWorkContext::default();
        let mut writer = BlockPreparation::new(BlockPreparationOptions {
            object_root: root.join("objects"),
            descriptor_path: root.join("canonical.hawdb"),
            generation: ManifestGeneration(9),
            source_commit_epoch: 11,
            config: CanonicalSegmentConfig::default(),
            spill_path: root.join("property-spill.hawdb"),
            spill_tree: PersistentPropertySpillDescriptorTree::new(
                crate::graph_descriptor_tree::GraphDescriptorTreePaths::new(
                    root.join("property-spill.pages.hawdb"),
                    root.join("property-spill.root.hawdb"),
                ),
                crate::graph_descriptor_tree::GraphDescriptorTreeBuildConfig::default(),
            ),
            work: work.clone(),
        })
        .unwrap();
        writer.append_node(&node, &work).unwrap();
        writer.finish_nodes(&work).unwrap();
        writer
    };
    let baseline_root = test_root("finish-io-baseline");
    let mut baseline = make(&baseline_root);
    let probe = Arc::new(CheckpointWorkProbe::default());
    let scheduler = local();
    baseline.finish(&probe.context(scheduler.clone())).unwrap();
    probe.assert_released(&scheduler);
    let waves = probe.io_waves.load(Ordering::SeqCst);
    assert!(waves > 1);
    drop(baseline);
    cleanup(&baseline_root);
    let mut before_data = false;
    let mut after_data = false;
    for cut in 1..=waves {
        let root = test_root(&format!("finish-io-{cut}"));
        let mut writer = make(&root);
        let probe = Arc::new(CheckpointWorkProbe::default());
        probe.cancel_on_io_wave.store(cut, Ordering::SeqCst);
        let scheduler = local();
        let stopped = probe.context(scheduler.clone());
        assert!(writer.finish(&stopped).is_err(), "cut={cut}");
        probe.assert_released(&scheduler);
        if let Some(spill) = &writer.prepared_spill {
            if spill.data_published_for_test() {
                after_data = true;
            } else {
                before_data = true;
            }
        }
        let fresh = CheckpointWorkContext::default();
        let (manifest, spill, generation) = writer.finish(&fresh).unwrap();
        assert_eq!(spill.value_count, 0);
        let store = ImmutableObjectStore::open(root.join("objects")).unwrap();
        let references = checkpoint_block_publication::checkpoint_block_generation_references(
            &store,
            generation.manifest(),
        )
        .unwrap();
        let reader = CanonicalSegmentReader::open_blocks(
            root.join("canonical.hawdb"),
            manifest.manifest,
            store,
            references.table_data(),
            Arc::new(SegmentCache::new(1024 * 1024)),
            StoreId(1),
            NonZeroU64::new(1024 * 1024).unwrap(),
        )
        .unwrap();
        assert_eq!(reader.get_node(node.id).unwrap(), Some(node.clone()));
        drop(writer);
        cleanup(&root);
    }
    assert!(
        before_data,
        "must stop after spill finish before data rename"
    );
    assert!(
        after_data,
        "must stop after data rename before descriptor publication"
    );
}
