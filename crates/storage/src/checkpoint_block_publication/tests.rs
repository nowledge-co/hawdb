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
use crate::checkpoint_block::{
    decode, CheckpointBlockKind, BLOCK_DIGEST_BYTES, BLOCK_HEADER_BYTES,
    DEFAULT_CHECKPOINT_BLOCK_TARGET_BYTES,
};
use crate::checkpoint_block_payload::CheckpointBlockPayloadError;
use crate::checkpoint_block_plan::{plan_blocks, CheckpointBlockPlanConfig};
use hawdb_integrity::{Sha256Digest, SHA256_BYTES};
use std::num::NonZeroU64;
use std::path::{Path, PathBuf};
use std::time::{SystemTime, UNIX_EPOCH};

fn test_root(label: &str) -> PathBuf {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    std::env::temp_dir().join(format!(
        "hawdb-checkpoint-block-publication-{label}-{nanos}"
    ))
}

fn cleanup(root: &Path) {
    let _ = std::fs::remove_dir_all(root);
}

fn records(items: &[(u64, &'static [u8])]) -> Vec<(u64, &'static [u8])> {
    items.to_vec()
}

fn config(bucket_keys: u64) -> CheckpointBlockPlanConfig {
    CheckpointBlockPlanConfig {
        bucket_keys: NonZeroU64::new(bucket_keys).unwrap(),
        target_block_bytes: NonZeroU64::new(DEFAULT_CHECKPOINT_BLOCK_TARGET_BYTES).unwrap(),
        spill_namespace: None,
    }
}

fn planner(
    kind: CheckpointBlockKind,
    records: Vec<(u64, &'static [u8])>,
    config: CheckpointBlockPlanConfig,
) -> CheckpointBlockPlanner<impl Iterator<Item = CheckpointBlockRecord<'static>>> {
    CheckpointBlockPlanner::new(
        kind,
        records
            .into_iter()
            .map(|(key, payload)| CheckpointBlockRecord::new(key, payload)),
        config,
    )
    .unwrap()
}

fn plan(
    kind: CheckpointBlockKind,
    records: Vec<(u64, &'static [u8])>,
    config: CheckpointBlockPlanConfig,
) -> crate::checkpoint_block_plan::CheckpointBlockPlan {
    plan_blocks(
        kind,
        records
            .into_iter()
            .map(|(key, payload)| CheckpointBlockRecord::new(key, payload)),
        config,
    )
    .unwrap()
}

#[test]
fn publishes_blocks_then_one_ordered_generation_table() {
    let root = test_root("generation");
    let mut store = ImmutableObjectStore::open(&root).unwrap();
    let mut entries = CheckpointBlockEntries::new();

    let nodes = publish_checkpoint_block_plan(
        &mut store,
        planner(
            CheckpointBlockKind::CanonicalNodes,
            records(&[(0, b"a"), (1, b"bb"), (2, b"ccc"), (3, b"dddd"), (4, b"e")]),
            config(4),
        ),
        &mut entries,
    )
    .unwrap();
    assert_eq!(nodes.kind(), CheckpointBlockKind::CanonicalNodes);
    assert_eq!(nodes.published_blocks(), 2);
    assert_eq!(nodes.reused_blocks(), 0);
    assert_eq!(entries.len(), 2);

    let mut relationships_config = config(4);
    relationships_config.spill_namespace = Some(Sha256Digest::from_bytes([9; SHA256_BYTES]));
    let relationships = publish_checkpoint_block_plan(
        &mut store,
        planner(
            CheckpointBlockKind::CanonicalRelationships,
            records(&[(10, b"x"), (11, b"y")]),
            relationships_config,
        ),
        &mut entries,
    )
    .unwrap();
    assert_eq!(relationships.published_blocks(), 1);
    assert_eq!(entries.len(), 3);
    assert_eq!(
        entries.entries()[2].spill_namespace,
        Some(Sha256Digest::from_bytes([9; SHA256_BYTES]))
    );

    let table = publish_checkpoint_block_table(&mut store, entries).unwrap();
    assert_eq!(table.table().entries().len(), 3);
    assert_eq!(
        table.table().entries()[0].kind,
        CheckpointBlockKind::CanonicalNodes
    );
    assert_eq!(
        table.table().entries()[2].kind,
        CheckpointBlockKind::CanonicalRelationships
    );
    assert_eq!(table.reference().kind, ObjectKind::CheckpointBlockTable);
    assert_eq!(table.reference().format_version, BLOCK_TABLE_FORMAT_VERSION);
    assert_eq!(
        table.reference(),
        ObjectReference::for_bytes(
            ObjectKind::CheckpointBlockTable,
            BLOCK_TABLE_FORMAT_VERSION,
            &checkpoint_block_table::encode(table.table()).unwrap(),
        )
    );
    store.verify_stored(table.reference()).unwrap();

    let decoded = checkpoint_block_table::decode(&store.read(table.reference()).unwrap()).unwrap();
    assert_eq!(&decoded, table.table());
    for entry in table.table().entries() {
        let bytes = store.read(entry.block).unwrap();
        let block = decode(&bytes).unwrap();
        let header = block.header();
        assert_eq!(header.kind, entry.kind);
        assert_eq!(header.bucket_start, entry.bucket_start);
        assert_eq!(header.bucket_end, entry.bucket_end);
        assert_eq!(header.part, entry.part);
        assert_eq!(header.record_count, entry.record_count);
        assert_eq!(header.spill_namespace, entry.spill_namespace);
        assert_eq!(block.object_reference(), entry.block);
    }

    cleanup(&root);
}

#[test]
fn republishing_reuses_blocks_and_the_table_identity() {
    let root = test_root("reuse");
    let mut store = ImmutableObjectStore::open(&root).unwrap();
    let records = records(&[(0, b"a"), (1, b"bb"), (2, b"ccc")]);

    let mut first_entries = CheckpointBlockEntries::new();
    let first = publish_checkpoint_block_plan(
        &mut store,
        planner(
            CheckpointBlockKind::CanonicalNodes,
            records.clone(),
            config(4),
        ),
        &mut first_entries,
    )
    .unwrap();
    assert_eq!(first.published_blocks(), 1);
    assert_eq!(first.reused_blocks(), 0);

    let mut second_entries = CheckpointBlockEntries::new();
    let second = publish_checkpoint_block_plan(
        &mut store,
        planner(CheckpointBlockKind::CanonicalNodes, records, config(4)),
        &mut second_entries,
    )
    .unwrap();
    assert_eq!(second.published_blocks(), 0);
    assert_eq!(second.reused_blocks(), 1);
    assert_eq!(first_entries.entries(), second_entries.entries());

    let first_table = publish_checkpoint_block_table(&mut store, first_entries).unwrap();
    let second_table = publish_checkpoint_block_table(&mut store, second_entries).unwrap();
    assert_eq!(first_table.reference(), second_table.reference());

    cleanup(&root);
}

#[test]
fn publishes_an_empty_generation_table() {
    let root = test_root("empty");
    let mut store = ImmutableObjectStore::open(&root).unwrap();
    let mut entries = CheckpointBlockEntries::new();

    let blocks = publish_checkpoint_block_plan(
        &mut store,
        planner(CheckpointBlockKind::CanonicalNodes, records(&[]), config(4)),
        &mut entries,
    )
    .unwrap();
    assert_eq!(blocks.published_blocks(), 0);
    assert!(entries.is_empty());

    let table = publish_checkpoint_block_table(&mut store, entries).unwrap();
    assert!(table.table().is_empty());
    store.verify_stored(table.reference()).unwrap();
    let decoded = checkpoint_block_table::decode(&store.read(table.reference()).unwrap()).unwrap();
    assert!(decoded.is_empty());

    cleanup(&root);
}

#[test]
fn rejects_an_unordered_generation_table() {
    let root = test_root("unordered");
    let mut store = ImmutableObjectStore::open(&root).unwrap();
    let mut entries = CheckpointBlockEntries::new();

    publish_checkpoint_block_plan(
        &mut store,
        planner(
            CheckpointBlockKind::CanonicalRelationships,
            records(&[(10, b"x")]),
            config(4),
        ),
        &mut entries,
    )
    .unwrap();
    publish_checkpoint_block_plan(
        &mut store,
        planner(
            CheckpointBlockKind::CanonicalNodes,
            records(&[(0, b"a")]),
            config(4),
        ),
        &mut entries,
    )
    .unwrap();

    let error = publish_checkpoint_block_table(&mut store, entries).unwrap_err();
    assert!(matches!(
        error,
        CheckpointBlockPublicationError::Table(CheckpointBlockTableError::Corrupt(
            "checkpoint block table kinds are not ordered"
        ))
    ));

    cleanup(&root);
}

#[test]
fn rejects_table_entries_that_disagree_with_the_block_header() {
    let root = test_root("header-mismatch");
    let mut store = ImmutableObjectStore::open(&root).unwrap();
    let mut entries = CheckpointBlockEntries::new();
    publish_checkpoint_block_plan(
        &mut store,
        planner(
            CheckpointBlockKind::CanonicalNodes,
            records(&[(0, b"a"), (1, b"b")]),
            config(4),
        ),
        &mut entries,
    )
    .unwrap();
    let published = entries.into_entries();
    assert_eq!(published.len(), 1);

    let mut changed_kind = published.clone();
    changed_kind[0].kind = CheckpointBlockKind::CanonicalRelationships;
    let mut changed_end = published.clone();
    changed_end[0].bucket_end -= 1;
    let mut changed_count = published.clone();
    changed_count[0].record_count = 1;
    let mut changed_spill = published.clone();
    changed_spill[0].spill_namespace = Some(Sha256Digest::from_bytes([9; SHA256_BYTES]));

    for changed in [changed_kind, changed_end, changed_count, changed_spill] {
        let entries = CheckpointBlockEntries::from_entries(changed).unwrap();
        let error = publish_checkpoint_block_table(&mut store, entries).unwrap_err();
        assert!(matches!(
            error,
            CheckpointBlockPublicationError::Corrupt(
                "published checkpoint block header does not match its table entry"
            )
        ));
    }

    let mut changed_first = published.clone();
    changed_first[0].first_key += 1;
    let mut changed_last = published.clone();
    changed_last[0].last_key -= 1;
    for changed in [changed_first, changed_last] {
        let entries = CheckpointBlockEntries::from_entries(changed).unwrap();
        let error = publish_checkpoint_block_table(&mut store, entries).unwrap_err();
        assert!(matches!(
            error,
            CheckpointBlockPublicationError::Corrupt(
                "published checkpoint block payload key range does not match its table entry"
            )
        ));
    }

    cleanup(&root);
}

#[test]
fn rejects_swapped_blocks_with_mismatched_parts() {
    let root = test_root("part-mismatch");
    let mut store = ImmutableObjectStore::open(&root).unwrap();
    let target = (BLOCK_HEADER_BYTES + BLOCK_DIGEST_BYTES + 22 * 2) as u64;
    let mut plan_config = config(8);
    plan_config.target_block_bytes = NonZeroU64::new(target).unwrap();
    let plan = plan(
        CheckpointBlockKind::CanonicalRelationships,
        records(&[(0, b"0123456789"), (1, b"0123456789"), (2, b"0123456789")]),
        plan_config,
    );
    assert_eq!(plan.blocks().len(), 2);

    let mut entries = CheckpointBlockEntries::new();
    publish_checkpoint_block_plan(
        &mut store,
        planner(
            CheckpointBlockKind::CanonicalRelationships,
            records(&[(0, b"0123456789"), (1, b"0123456789"), (2, b"0123456789")]),
            plan_config,
        ),
        &mut entries,
    )
    .unwrap();
    let mut swapped = entries.into_entries();
    assert_eq!(swapped.len(), 2);
    let first_block = swapped[0].block;
    swapped[0].block = swapped[1].block;
    swapped[1].block = first_block;

    let entries = CheckpointBlockEntries::from_entries(swapped).unwrap();
    let error = publish_checkpoint_block_table(&mut store, entries).unwrap_err();
    assert!(matches!(
        error,
        CheckpointBlockPublicationError::Corrupt(
            "published checkpoint block header does not match its table entry"
        )
    ));

    cleanup(&root);
}

#[test]
fn rejects_table_entries_with_no_published_block() {
    let root = test_root("missing-block");
    let mut store = ImmutableObjectStore::open(&root).unwrap();
    let plan = plan(
        CheckpointBlockKind::CanonicalNodes,
        records(&[(0, b"a")]),
        config(4),
    );
    let entries = CheckpointBlockEntries::from_entries(plan.entries().cloned().collect()).unwrap();

    let error = publish_checkpoint_block_table(&mut store, entries).unwrap_err();
    assert!(matches!(error, CheckpointBlockPublicationError::Object(_)));

    cleanup(&root);
}

#[test]
fn refuses_an_entry_overflow_and_rolls_back_the_partial_plan() {
    let root = test_root("entry-limit");
    let mut store = ImmutableObjectStore::open(&root).unwrap();
    let records = records(&[(0, b"a"), (1, b"b"), (2, b"c")]);
    let plan = plan(
        CheckpointBlockKind::CanonicalNodes,
        records.clone(),
        config(1),
    );
    assert_eq!(plan.blocks().len(), 3);
    let expected: Vec<_> = plan
        .blocks()
        .iter()
        .map(|block| block.entry().block)
        .collect();

    let mut entries = CheckpointBlockEntries::with_limit(2);
    let error = publish_checkpoint_block_plan(
        &mut store,
        planner(CheckpointBlockKind::CanonicalNodes, records, config(1)),
        &mut entries,
    )
    .unwrap_err();
    assert!(matches!(
        error,
        CheckpointBlockPublicationError::EntryLimitExceeded { max: 2 }
    ));
    assert!(
        entries.is_empty(),
        "a failed plan must not leave a partial entry prefix"
    );
    store.verify_stored(expected[0]).unwrap();
    store.verify_stored(expected[1]).unwrap();
    assert!(store.read(expected[2]).is_err());

    cleanup(&root);
}

#[test]
fn rolls_back_entries_after_a_planner_error_following_a_published_block() {
    let root = test_root("planner-rollback");
    let mut store = ImmutableObjectStore::open(&root).unwrap();
    let published = plan(
        CheckpointBlockKind::CanonicalNodes,
        records(&[(0, b"a"), (4, b"b")]),
        config(4),
    );
    let first_block = published.blocks()[0].entry().block;

    let mut entries = CheckpointBlockEntries::new();
    let error = publish_checkpoint_block_plan(
        &mut store,
        planner(
            CheckpointBlockKind::CanonicalNodes,
            records(&[(0, b"a"), (4, b"b"), (5, b"")]),
            config(4),
        ),
        &mut entries,
    )
    .unwrap_err();
    assert!(matches!(
        error,
        CheckpointBlockPublicationError::Plan(CheckpointBlockPlanError::Payload(
            CheckpointBlockPayloadError::Corrupt("checkpoint block record payload is empty")
        ))
    ));
    assert!(
        entries.is_empty(),
        "the entry for the already published block must be rolled back"
    );
    store.verify_stored(first_block).unwrap();

    cleanup(&root);
}

#[test]
fn keeps_only_completed_plans_when_a_later_plan_fails() {
    let root = test_root("combined-limit");
    let mut store = ImmutableObjectStore::open(&root).unwrap();
    let mut entries = CheckpointBlockEntries::with_limit(2);

    publish_checkpoint_block_plan(
        &mut store,
        planner(
            CheckpointBlockKind::CanonicalNodes,
            records(&[(0, b"a")]),
            config(1),
        ),
        &mut entries,
    )
    .unwrap();
    assert_eq!(entries.len(), 1);

    let relationship_records = records(&[(10, b"x"), (11, b"y")]);
    let relationship_plan = plan(
        CheckpointBlockKind::CanonicalRelationships,
        relationship_records.clone(),
        config(1),
    );
    let expected: Vec<_> = relationship_plan
        .blocks()
        .iter()
        .map(|block| block.entry().block)
        .collect();

    let error = publish_checkpoint_block_plan(
        &mut store,
        planner(
            CheckpointBlockKind::CanonicalRelationships,
            relationship_records.clone(),
            config(1),
        ),
        &mut entries,
    )
    .unwrap_err();
    assert!(matches!(
        error,
        CheckpointBlockPublicationError::EntryLimitExceeded { max: 2 }
    ));
    assert_eq!(entries.len(), 1);
    assert_eq!(
        entries.entries()[0].kind,
        CheckpointBlockKind::CanonicalNodes
    );
    store.verify_stored(expected[0]).unwrap();
    assert!(store.read(expected[1]).is_err());

    let error = publish_checkpoint_block_plan(
        &mut store,
        planner(
            CheckpointBlockKind::CanonicalRelationships,
            relationship_records,
            config(1),
        ),
        &mut entries,
    )
    .unwrap_err();
    assert!(matches!(
        error,
        CheckpointBlockPublicationError::EntryLimitExceeded { max: 2 }
    ));
    assert_eq!(
        entries.len(),
        1,
        "retrying a failed plan must not duplicate its published prefix"
    );

    cleanup(&root);
}

#[test]
fn propagates_plan_errors_without_a_table() {
    let root = test_root("plan-error");
    let mut store = ImmutableObjectStore::open(&root).unwrap();
    let mut entries = CheckpointBlockEntries::new();

    let error = publish_checkpoint_block_plan(
        &mut store,
        planner(
            CheckpointBlockKind::CanonicalNodes,
            records(&[(1, b"a"), (1, b"b")]),
            config(4),
        ),
        &mut entries,
    )
    .unwrap_err();
    assert!(matches!(
        error,
        CheckpointBlockPublicationError::Plan(CheckpointBlockPlanError::Payload(
            CheckpointBlockPayloadError::Corrupt(
                "checkpoint block record keys are not strictly increasing"
            )
        ))
    ));
    assert!(entries.is_empty());

    cleanup(&root);
}

#[test]
fn publishes_a_complete_generation_and_reopens_it() {
    let root = test_root("generation-publication");
    let mut store = ImmutableObjectStore::open(&root).unwrap();
    let mut entries = CheckpointBlockEntries::new();
    publish_checkpoint_block_plan(
        &mut store,
        planner(
            CheckpointBlockKind::CanonicalNodes,
            records(&[(0, b"a"), (1, b"bb"), (2, b"ccc")]),
            config(4),
        ),
        &mut entries,
    )
    .unwrap();
    publish_checkpoint_block_plan(
        &mut store,
        planner(
            CheckpointBlockKind::CanonicalRelationships,
            records(&[(10, b"x"), (11, b"y")]),
            config(4),
        ),
        &mut entries,
    )
    .unwrap();
    let published = publish_checkpoint_block_generation(&mut store, 7, 9, entries).unwrap();
    assert_eq!(published.generation(), 7);
    assert_eq!(published.descriptors().len(), 2);

    let decode_generation = |store: &ImmutableObjectStore| {
        let table =
            checkpoint_block_table::decode(&store.read(published.table()).unwrap()).unwrap();
        let manifest =
            checkpoint_block_manifest::decode(&store.read(published.manifest()).unwrap()).unwrap();
        manifest.verify(store, &table).unwrap();
        assert_eq!(manifest.descriptors(), published.descriptors());
        (table, manifest)
    };
    let (table, manifest) = decode_generation(&store);
    assert_eq!(manifest.generation(), 7);
    assert_eq!(manifest.source_commit_epoch(), 9);
    for descriptor in published.descriptors() {
        let entry = table
            .entries()
            .iter()
            .find(|entry| entry.kind == descriptor.kind())
            .unwrap();
        assert_eq!(
            checkpoint_block_descriptor::find(
                &store,
                descriptor.reference(),
                published.table(),
                descriptor.kind(),
                entry.first_key,
            )
            .unwrap(),
            Some(entry.block)
        );
    }
    drop(store);

    let reopened = ImmutableObjectStore::open(&root).unwrap();
    decode_generation(&reopened);
    reopened.verify_stored(published.manifest()).unwrap();
    reopened.verify_stored(published.table()).unwrap();

    cleanup(&root);
}

#[test]
fn publishes_an_empty_generation_and_reuses_identical_objects() {
    let root = test_root("empty-generation");
    let mut store = ImmutableObjectStore::open(&root).unwrap();
    let published =
        publish_checkpoint_block_generation(&mut store, 1, 1, CheckpointBlockEntries::new())
            .unwrap();
    assert!(published.descriptors().is_empty());
    let table = checkpoint_block_table::decode(&store.read(published.table()).unwrap()).unwrap();
    assert!(table.is_empty());
    let manifest =
        checkpoint_block_manifest::decode(&store.read(published.manifest()).unwrap()).unwrap();
    manifest.verify(&store, &table).unwrap();

    let repeated =
        publish_checkpoint_block_generation(&mut store, 1, 1, CheckpointBlockEntries::new())
            .unwrap();
    assert_eq!(repeated.table(), published.table());
    assert_eq!(repeated.manifest(), published.manifest());
    assert!(repeated.descriptors().is_empty());

    cleanup(&root);
}

#[test]
fn refuses_a_generation_with_unverified_spill_namespaces() {
    let root = test_root("spill-closure");
    let mut store = ImmutableObjectStore::open(&root).unwrap();
    let mut entries = CheckpointBlockEntries::new();
    let mut spill_config = config(4);
    spill_config.spill_namespace = Some(Sha256Digest::from_bytes([9; SHA256_BYTES]));
    publish_checkpoint_block_plan(
        &mut store,
        planner(
            CheckpointBlockKind::CanonicalRelationships,
            records(&[(10, b"x"), (11, b"y")]),
            spill_config,
        ),
        &mut entries,
    )
    .unwrap();

    assert!(matches!(
        publish_checkpoint_block_generation(&mut store, 1, 1, entries),
        Err(CheckpointBlockPublicationError::SpillClosureUnavailable)
    ));

    cleanup(&root);
}

fn publish_test_generation(store: &mut ImmutableObjectStore) -> PublishedCheckpointBlockGeneration {
    let mut entries = CheckpointBlockEntries::new();
    publish_checkpoint_block_plan(
        store,
        planner(
            CheckpointBlockKind::CanonicalNodes,
            records(&[(0, b"a"), (1, b"bb"), (2, b"ccc")]),
            config(4),
        ),
        &mut entries,
    )
    .unwrap();
    publish_checkpoint_block_plan(
        store,
        planner(
            CheckpointBlockKind::CanonicalRelationships,
            records(&[(10, b"x"), (11, b"y")]),
            config(4),
        ),
        &mut entries,
    )
    .unwrap();
    publish_checkpoint_block_generation(store, 7, 9, entries).unwrap()
}

#[test]
fn verifies_a_complete_generation_closure() {
    let root = test_root("generation-closure");
    let mut store = ImmutableObjectStore::open(&root).unwrap();
    let published = publish_test_generation(&mut store);
    let verified = verify_checkpoint_block_generation(&store, published.manifest()).unwrap();
    assert_eq!(verified.generation(), 7);
    assert_eq!(verified.manifest(), published.manifest());
    assert_eq!(verified.table(), published.table());
    assert_eq!(verified.descriptors(), published.descriptors());
    assert_eq!(verified.block_count(), 2);
    assert_eq!(verified.blocks().len(), 2);
    assert!(!verified.descriptor_pages().is_empty());
    for page in verified.descriptor_pages() {
        store.verify_stored(*page).unwrap();
    }
    for block in verified.blocks() {
        store.verify_stored(*block).unwrap();
    }
    drop(store);

    let reopened = ImmutableObjectStore::open(&root).unwrap();
    verify_checkpoint_block_generation(&reopened, published.manifest()).unwrap();

    cleanup(&root);
}

#[test]
fn rejects_missing_or_corrupt_generation_objects() {
    for target in ["page", "block", "table", "manifest"] {
        let root = test_root(&format!("generation-{target}"));
        let mut store = ImmutableObjectStore::open(&root).unwrap();
        let published = publish_test_generation(&mut store);
        let verified = verify_checkpoint_block_generation(&store, published.manifest()).unwrap();
        let reference = match target {
            "page" => verified.descriptor_pages()[0],
            "block" => verified.blocks()[0],
            "table" => published.table(),
            "manifest" => published.manifest(),
            _ => unreachable!(),
        };
        std::fs::remove_file(store.object_path(reference)).unwrap();
        assert!(
            verify_checkpoint_block_generation(&store, published.manifest()).is_err(),
            "{target} removal must fail closure verification"
        );
        cleanup(&root);
    }
}

#[test]
fn rejects_a_corrupt_data_block() {
    let root = test_root("corrupt-block");
    let mut store = ImmutableObjectStore::open(&root).unwrap();
    let published = publish_test_generation(&mut store);
    let verified = verify_checkpoint_block_generation(&store, published.manifest()).unwrap();
    let block = verified.blocks()[0];
    std::fs::write(store.object_path(block), b"corrupt block").unwrap();
    assert!(verify_checkpoint_block_generation(&store, published.manifest()).is_err());
    cleanup(&root);
}

#[test]
fn refuses_a_generation_with_an_unverified_spill_closure() {
    let root = test_root("spill-closure-verify");
    let mut store = ImmutableObjectStore::open(&root).unwrap();
    let mut entries = CheckpointBlockEntries::new();
    let mut spill_config = config(4);
    spill_config.spill_namespace = Some(Sha256Digest::from_bytes([9; SHA256_BYTES]));
    publish_checkpoint_block_plan(
        &mut store,
        planner(
            CheckpointBlockKind::CanonicalRelationships,
            records(&[(10, b"x"), (11, b"y")]),
            spill_config,
        ),
        &mut entries,
    )
    .unwrap();
    let published_table = publish_checkpoint_block_table(&mut store, entries).unwrap();
    let table = published_table.table();
    let kinds: std::collections::BTreeSet<_> =
        table.entries().iter().map(|entry| entry.kind).collect();
    let mut descriptors = Vec::new();
    for kind in kinds {
        let built = checkpoint_block_descriptor::build(kind, table).unwrap();
        let published = checkpoint_block_descriptor::publish(&mut store, built).unwrap();
        descriptors.push(CheckpointBlockDescriptorReference::new(
            kind,
            published.root(),
        ));
    }
    let manifest =
        CheckpointBlockManifest::from_table_and_descriptors(&store, 1, 1, table, descriptors)
            .unwrap();
    let encoded = checkpoint_block_manifest::encode(&manifest).unwrap();
    let reference = ObjectReference::for_bytes(
        ObjectKind::CheckpointBlockManifest,
        BLOCK_MANIFEST_FORMAT_VERSION,
        &encoded,
    );
    store.publish(reference, &encoded).unwrap();

    assert!(matches!(
        verify_checkpoint_block_generation(&store, reference),
        Err(CheckpointBlockPublicationError::SpillClosureUnavailable)
    ));
    cleanup(&root);
}

#[test]
fn enumerates_metadata_closure_without_reading_data_blocks() {
    let root = test_root("generation-references");
    let mut store = ImmutableObjectStore::open(&root).unwrap();
    let published = publish_test_generation(&mut store);
    let references = checkpoint_block_generation_references(&store, published.manifest()).unwrap();
    assert_eq!(references.generation(), 7);
    assert_eq!(references.manifest(), published.manifest());
    assert_eq!(references.table(), published.table());
    assert_eq!(references.descriptors(), published.descriptors());
    assert_eq!(references.block_count(), 2);
    assert_eq!(references.blocks().len(), 2);
    assert!(!references.descriptor_pages().is_empty());

    std::fs::remove_file(store.object_path(references.blocks()[0])).unwrap();
    // Reachability enumeration stays metadata-only; full verification fails.
    checkpoint_block_generation_references(&store, published.manifest()).unwrap();
    assert!(verify_checkpoint_block_generation(&store, published.manifest()).is_err());

    cleanup(&root);
}

#[test]
fn reference_enumeration_rejects_missing_descriptor_pages() {
    let root = test_root("generation-references-page");
    let mut store = ImmutableObjectStore::open(&root).unwrap();
    let published = publish_test_generation(&mut store);
    let references = checkpoint_block_generation_references(&store, published.manifest()).unwrap();
    std::fs::remove_file(store.object_path(references.descriptor_pages()[0])).unwrap();
    assert!(checkpoint_block_generation_references(&store, published.manifest()).is_err());
    cleanup(&root);
}

#[test]
fn reclamation_retains_the_complete_generation_closure() {
    for via_durable_manifest in [false, true] {
        let root = test_root(if via_durable_manifest {
            "reclaim-durable"
        } else {
            "reclaim-manifest"
        });
        let mut store = ImmutableObjectStore::open(&root).unwrap();
        let published = publish_test_generation(&mut store);
        let root_reference = if via_durable_manifest {
            let manifest_bytes = checkpoint_block_manifest::encode(
                &checkpoint_block_manifest::decode(&store.read(published.manifest()).unwrap())
                    .unwrap(),
            )
            .unwrap();
            let mut durable = crate::durable_manifest::DurableManifest::initial_generation();
            durable.checkpoint_block_manifest_format_version = Some(BLOCK_MANIFEST_FORMAT_VERSION);
            durable.checkpoint_block_manifest_encoded_len = Some(manifest_bytes.len() as u64);
            durable.checkpoint_block_manifest_encoded_sha256 = Some(published.manifest().sha256);
            let text = durable.encode();
            let reference = ObjectReference::for_bytes(
                ObjectKind::DurableManifest,
                ObjectKind::DurableManifest.current_format_version(),
                text.as_bytes(),
            );
            store.publish(reference, text.as_bytes()).unwrap();
            reference
        } else {
            published.manifest()
        };
        let inventory = store.inventory(256, 64 * 1024 * 1024).unwrap();
        let report = store
            .reclaim_unreachable(&inventory.objects, &[root_reference])
            .unwrap();
        assert_eq!(report.reclaimed_objects, 0);
        assert_eq!(report.retained_objects, inventory.objects.len() as u64);
        for reference in &inventory.objects {
            store.verify_stored(*reference).unwrap();
        }

        let report = store.reclaim_unreachable(&inventory.objects, &[]).unwrap();
        assert_eq!(report.reclaimed_objects, inventory.objects.len() as u64);
        cleanup(&root);
    }
}

fn xorshift(state: &mut u64) -> u64 {
    let mut value = *state;
    value ^= value << 13;
    value ^= value >> 7;
    value ^= value << 17;
    *state = value;
    value
}

#[test]
#[ignore = "manual mutation campaign; run through its Bazel target"]
fn checkpoint_block_generation_mutation_campaign() {
    let root = test_root("mutation-campaign");
    let mut store = ImmutableObjectStore::open(&root).unwrap();
    let published = publish_test_generation(&mut store);
    let references = checkpoint_block_generation_references(&store, published.manifest()).unwrap();
    let mut objects: Vec<ObjectReference> = vec![published.manifest(), references.table()];
    objects.extend(references.descriptors().iter().map(|d| d.reference()));
    objects.extend(references.descriptor_pages().iter().copied());
    objects.extend(references.blocks().iter().copied());
    let mut state = 0x5eed_1234_abcd_9876u64;
    for iteration in 0..2_000u64 {
        let index = (xorshift(&mut state) as usize) % objects.len();
        let reference = objects[index];
        let path = store.object_path(reference);
        let original = std::fs::read(&path).unwrap();
        let mut mutated = original.clone();
        let mutations = 1 + (xorshift(&mut state) as usize % 4);
        for _ in 0..mutations {
            let offset = (xorshift(&mut state) as usize) % mutated.len();
            let mask = (xorshift(&mut state) as u8) | 1;
            mutated[offset] ^= mask;
        }
        std::fs::write(&path, &mutated).unwrap();
        assert!(
            verify_checkpoint_block_generation(&store, published.manifest()).is_err(),
            "iteration {iteration} mutation of {reference:?} was accepted"
        );
        std::fs::write(&path, &original).unwrap();
        verify_checkpoint_block_generation(&store, published.manifest()).unwrap();
    }
    // Decoder truncation and extension never panic and always refuse.
    let block = std::fs::read(store.object_path(references.blocks()[0])).unwrap();
    let table = std::fs::read(store.object_path(references.table())).unwrap();
    let manifest = std::fs::read(store.object_path(published.manifest())).unwrap();
    assert!(checkpoint_block::decode(&block[..block.len() - 1]).is_err());
    let mut extended = block;
    extended.push(0);
    assert!(checkpoint_block::decode(&extended).is_err());
    assert!(checkpoint_block_table::decode(&table[..table.len() - 1]).is_err());
    let mut extended = table;
    extended.push(0);
    assert!(checkpoint_block_table::decode(&extended).is_err());
    assert!(checkpoint_block_manifest::decode(&manifest[..manifest.len() - 1]).is_err());
    let mut extended = manifest;
    extended.push(0);
    assert!(checkpoint_block_manifest::decode(&extended).is_err());
    cleanup(&root);
}

#[test]
fn bounded_sweep_retains_block_closure_when_metadata_budget_is_exhausted() {
    let root = test_root("bounded-metadata");
    let mut store = ImmutableObjectStore::open(&root).unwrap();
    let mut entries = CheckpointBlockEntries::new();
    let records = (0..300u64)
        .map(|key| (key, b"payload".as_slice()))
        .collect::<Vec<_>>();
    publish_checkpoint_block_plan(
        &mut store,
        planner(CheckpointBlockKind::CanonicalNodes, records, config(1)),
        &mut entries,
    )
    .unwrap();
    let published = publish_checkpoint_block_generation(&mut store, 7, 9, entries).unwrap();
    let references = checkpoint_block_generation_references(&store, published.manifest()).unwrap();
    assert!(references.descriptor_pages().len() > 1);
    // Exhaust after the manifest/table, then after the first descriptor page.
    let manifest =
        checkpoint_block_manifest::decode(&store.read(published.manifest()).unwrap()).unwrap();
    let base_budget = published.manifest().byte_length + references.table().byte_length;
    let first_descriptor_bytes = manifest.descriptors()[0].reference().byte_length;
    for allowance in [base_budget, base_budget + first_descriptor_bytes] {
        let mut remaining = allowance;
        assert!(matches!(
            checkpoint_block_generation_references_with_budget(
                &store,
                published.manifest(),
                &mut remaining
            ),
            Err(CheckpointBlockPublicationError::MetadataBudgetExceeded)
        ));
    }
    let orphan = ObjectReference::for_bytes(ObjectKind::Checkpoint, 1, b"orphan");
    store.publish(orphan, b"orphan").unwrap();
    let inventory = store.inventory(1_000, 64 * 1024 * 1024).unwrap();
    let budget = crate::immutable_object::ObjectSweepBudget {
        max_objects: 16,
        max_bytes: 64 * 1024 * 1024,
        max_verified_reachable_bytes: 0,
        max_closure_metadata_bytes: 0,
        skip_unverifiable: false,
    };
    let mut before_first_unlink = || Ok(());
    let report = store
        .sweep_unreachable_bounded(
            &[published.manifest()],
            &crate::branch_abandonment::QuarantinedObjects::default(),
            budget,
            &mut before_first_unlink,
            None,
        )
        .unwrap();
    assert_eq!(report.reclaimed_objects, 1);
    assert_eq!(report.reclaimed_bytes, b"orphan".len() as u64);
    assert!(report.retained_objects >= 300);
    for reference in inventory.objects.iter().filter(|reference| {
        matches!(
            reference.kind,
            ObjectKind::CheckpointBlock
                | ObjectKind::CheckpointBlockTable
                | ObjectKind::CheckpointBlockManifest
                | ObjectKind::CheckpointBlockDescriptor
        )
    }) {
        store.verify_stored(*reference).unwrap();
    }
    assert!(store.verify_stored(orphan).is_err());

    // A later pass with a real metadata budget expands the closure and makes
    // progress on block-kind garbage without touching the live generation.
    let orphan_block = ObjectReference::for_bytes(
        ObjectKind::CheckpointBlock,
        crate::checkpoint_block::BLOCK_FORMAT_VERSION,
        b"unreachable block",
    );
    store.publish(orphan_block, b"unreachable block").unwrap();
    let budget = crate::immutable_object::ObjectSweepBudget {
        max_objects: 16,
        max_bytes: 64 * 1024 * 1024,
        max_verified_reachable_bytes: 0,
        max_closure_metadata_bytes: u64::MAX,
        skip_unverifiable: false,
    };
    let report = store
        .sweep_unreachable_bounded(
            &[published.manifest()],
            &crate::branch_abandonment::QuarantinedObjects::default(),
            budget,
            &mut before_first_unlink,
            None,
        )
        .unwrap();
    assert_eq!(report.reclaimed_objects, 1);
    assert!(store.verify_stored(orphan_block).is_err());
    for reference in inventory.objects.iter().filter(|reference| {
        matches!(
            reference.kind,
            ObjectKind::CheckpointBlock
                | ObjectKind::CheckpointBlockTable
                | ObjectKind::CheckpointBlockManifest
                | ObjectKind::CheckpointBlockDescriptor
        )
    }) {
        store.verify_stored(*reference).unwrap();
    }
    cleanup(&root);
}

#[test]
fn automatic_metadata_mark_resumes_a_table_larger_than_its_per_pass_budget() {
    use crate::immutable_object::{BlockMarkProgress, ObjectSweepBudget};
    let root = test_root("automatic-metadata-progress");
    let mut store = ImmutableObjectStore::open(&root).unwrap();
    let records = (0..37_000u64)
        .map(|key| (key, b"payload".as_slice()))
        .collect();
    let plan = plan(CheckpointBlockKind::CanonicalNodes, records, config(1));
    // Construct a valid, closed immutable fixture without measuring thousands
    // of per-block synchronization barriers. This test qualifies mark/sweep,
    // not publication durability; the ordinary publisher authenticates it.
    let first = &plan.blocks()[0];
    store.publish(first.entry().block, first.encoded()).unwrap();
    for block in &plan.blocks()[1..] {
        std::fs::write(store.object_path(block.entry().block), block.encoded()).unwrap();
    }
    let entries = CheckpointBlockEntries::with_capacity(
        plan.entries().copied().collect(),
        MAX_CHECKPOINT_BLOCK_TABLE_ENTRIES,
    )
    .unwrap();
    let published = publish_checkpoint_block_generation(&mut store, 7, 9, entries).unwrap();
    let references = checkpoint_block_generation_references(&store, published.manifest()).unwrap();
    let allowance = crate::branch_reclamation::AUTOMATIC_RECLAMATION_MAX_METADATA_BYTES;
    assert!(references.table().byte_length > allowance);
    let mut old_entries = CheckpointBlockEntries::new();
    publish_checkpoint_block_plan(
        &mut store,
        planner(
            CheckpointBlockKind::CanonicalNodes,
            vec![(100_000, b"old")],
            config(1),
        ),
        &mut old_entries,
    )
    .unwrap();
    let old = publish_checkpoint_block_generation(&mut store, 6, 8, old_entries).unwrap();
    let old_references = checkpoint_block_generation_references(&store, old.manifest()).unwrap();
    let mut obsolete = vec![old.manifest(), old_references.table()];
    obsolete.extend(old_references.blocks().iter().copied());
    obsolete.extend(
        old_references
            .descriptors()
            .iter()
            .map(|descriptor| descriptor.reference()),
    );
    obsolete.extend(old_references.descriptor_pages().iter().copied());
    let orphan = ObjectReference::for_bytes(ObjectKind::CheckpointBlock, 1, b"orphan block");
    store.publish(orphan, b"orphan block").unwrap();
    let budget = ObjectSweepBudget {
        max_objects: crate::branch_reclamation::AUTOMATIC_RECLAMATION_MAX_OBJECTS,
        max_bytes: crate::branch_reclamation::AUTOMATIC_RECLAMATION_MAX_BYTES,
        max_verified_reachable_bytes: 0,
        max_closure_metadata_bytes: allowance,
        skip_unverifiable: true,
    };
    // A stricter store read limit refuses the oversized table before reading
    // even its first budget-sized prefix or authorizing any removal.
    let mut capped = ImmutableObjectStore::open_existing(root.clone(), allowance);
    assert!(capped
        .sweep_unreachable_bounded(
            &[published.manifest()],
            &Default::default(),
            budget,
            &mut || Ok(()),
            Some(&mut BlockMarkProgress::default())
        )
        .is_err());
    assert!(store.object_path(orphan).exists());
    let controller =
        crate::background::checkpoint_charge_tests::BudgetController::new(64 * 1024 * 1024);
    let mut progress = BlockMarkProgress::default();
    let meter = crate::background::CheckpointMemoryMeter::default();
    progress.configure(64 * 1024 * 1024, meter.work_context());
    assert!(
        store
            .sweep_unreachable_bounded(
                &[published.manifest()],
                &Default::default(),
                budget,
                &mut || Ok(()),
                Some(&mut progress)
            )
            .unwrap()
            .retry_required
    );
    assert!(progress.memory_metrics().0 > 0);
    assert!(meter.peak_bytes() > 0);
    progress.configure(64 * 1024 * 1024, controller.work());
    assert_eq!(
        progress.memory_metrics().0,
        0,
        "measured-only cache was adopted without governor admission"
    );
    let mut finished = false;
    for pass in 0..8 {
        // Production reopens the object-store facade each automatic pass;
        // progress must belong to the admitted runtime instead of this handle.
        let mut reopened = ImmutableObjectStore::open(&root).unwrap();
        let report = reopened
            .sweep_unreachable_bounded(
                &[published.manifest()],
                &Default::default(),
                budget,
                &mut || Ok(()),
                Some(&mut progress),
            )
            .unwrap();
        for reference in references.blocks() {
            assert!(
                reopened.object_path(*reference).exists(),
                "live block lost on pass {pass}"
            );
        }
        if pass == 0 {
            assert!(report.retry_required);
            assert!(reopened.object_path(orphan).exists());
            assert!(obsolete
                .iter()
                .all(|reference| reopened.object_path(*reference).exists()));
        }
        if !report.retry_required {
            assert!(!reopened.object_path(orphan).exists());
            assert!(obsolete
                .iter()
                .all(|reference| !reopened.object_path(*reference).exists()));
            finished = true;
            break;
        }
    }
    assert!(
        finished,
        "automatic mark did not complete with its unchanged finite budget"
    );
    verify_checkpoint_block_generation(&store, published.manifest()).unwrap();
    // A second live generation shares the data/table but owns a distinct
    // manifest. Both retained marks must be charged to the same governor and
    // ledger; a refusal inside its table retains the unaccepted child/offset.
    let binding = CheckpointBlockManifest::from_table_and_descriptors(
        &store,
        8,
        10,
        &CheckpointBlockTable::new(plan.entries().copied().collect()).unwrap(),
        published.descriptors().to_vec(),
    )
    .unwrap();
    let encoded = checkpoint_block_manifest::encode(&binding).unwrap();
    let second_root = ObjectReference::for_bytes(
        ObjectKind::CheckpointBlockManifest,
        BLOCK_MANIFEST_FORMAT_VERSION,
        &encoded,
    );
    store.publish(second_root, &encoded).unwrap();
    store.publish(orphan, b"orphan block").unwrap();
    let first_charge = controller.live.load(std::sync::atomic::Ordering::SeqCst);
    let denied_ceiling = first_charge + 2 * 1024 * 1024;
    progress.configure(denied_ceiling as usize, controller.work());
    let error = store
        .sweep_unreachable_bounded(
            &[second_root, published.manifest()],
            &Default::default(),
            budget,
            &mut || Ok(()),
            Some(&mut progress),
        )
        .unwrap_err();
    assert!(
        error.to_string().contains("remaining reservation"),
        "{error}"
    );
    assert!(
        progress.pending_table_child(second_root).is_some(),
        "hard ledger refusal lost the pending entry"
    );
    assert!(store.object_path(orphan).exists());
    controller
        .budget
        .store(denied_ceiling, std::sync::atomic::Ordering::SeqCst);
    progress.configure(64 * 1024 * 1024, controller.work());
    let error = store
        .sweep_unreachable_bounded(
            &[second_root, published.manifest()],
            &Default::default(),
            budget,
            &mut || Ok(()),
            Some(&mut progress),
        )
        .unwrap_err();
    assert!(error.to_string().contains("admission denied"), "{error}");
    let (stopped_offset, _) = progress
        .pending_table_child(second_root)
        .expect("refusal must retain a consumed table entry");
    assert!(stopped_offset >= 64 * 1024);
    assert!(store.object_path(orphan).exists());
    let (live, peak, buffered) = progress.memory_metrics();
    assert_eq!(
        live as u64,
        controller.live.load(std::sync::atomic::Ordering::SeqCst)
    );
    assert!(live > first_charge as usize);
    assert!(peak <= 64 * 1024 * 1024);
    assert!(buffered <= 64 * 1024, "retained a whole table: {buffered}");
    assert!(controller.peak.load(std::sync::atomic::Ordering::SeqCst) <= denied_ceiling);
    controller
        .budget
        .store(64 * 1024 * 1024, std::sync::atomic::Ordering::SeqCst);
    let mut resumed = false;
    for _ in 0..8 {
        progress.configure(64 * 1024 * 1024, controller.work());
        let report = store
            .sweep_unreachable_bounded(
                &[second_root, published.manifest()],
                &Default::default(),
                budget,
                &mut || Ok(()),
                Some(&mut progress),
            )
            .unwrap();
        if !report.retry_required {
            resumed = true;
            break;
        }
    }
    assert!(
        resumed,
        "multiple live roots did not resume after memory refusal"
    );
    assert!(!store.object_path(orphan).exists());
    verify_checkpoint_block_generation(&store, second_root).unwrap();
    let (live, peak, _) = progress.memory_metrics();
    assert!(
        live > first_charge as usize * 3 / 2,
        "second root was not admitted"
    );
    assert!(peak <= 64 * 1024 * 1024);
    assert_eq!(
        live as u64,
        controller.live.load(std::sync::atomic::Ordering::SeqCst)
    );
    // Memory-denied automatic preparation has already dropped its admission.
    // A zero-ceiling cleanup must evict retained charges and defer block GC,
    // then a fresh admitted pass must rebuild and complete safely.
    store.publish(orphan, b"orphan block").unwrap();
    progress.configure(
        64 * 1024 * 1024,
        crate::background::CheckpointWorkContext::new(
            hawdb_core::RuntimeTaskContext::default()
                .with_memory_reservation(hawdb_core::RuntimeMemoryReservation::new(0, 0)),
        ),
    );
    assert_eq!(controller.live.load(std::sync::atomic::Ordering::SeqCst), 0);
    assert!(store
        .sweep_unreachable_bounded(
            &[second_root, published.manifest()],
            &Default::default(),
            budget,
            &mut || Ok(()),
            Some(&mut progress)
        )
        .is_err());
    assert!(store.object_path(orphan).exists());
    let mut rebuilt = false;
    for _ in 0..8 {
        progress.configure(64 * 1024 * 1024, controller.work());
        if !store
            .sweep_unreachable_bounded(
                &[second_root, published.manifest()],
                &Default::default(),
                budget,
                &mut || Ok(()),
                Some(&mut progress),
            )
            .unwrap()
            .retry_required
        {
            rebuilt = true;
            break;
        }
    }
    assert!(rebuilt);
    assert!(!store.object_path(orphan).exists());
    // Dropping a retained root must free its charge before a smaller root
    // inventory grows a new mark, even when the old cache fills that budget.
    let smaller_limit = first_charge as usize + 1024 * 1024;
    let mut pruned = false;
    for _ in 0..8 {
        progress.configure(smaller_limit, controller.work());
        if !store
            .sweep_unreachable_bounded(
                &[published.manifest()],
                &Default::default(),
                budget,
                &mut || Ok(()),
                Some(&mut progress),
            )
            .unwrap()
            .retry_required
        {
            pruned = true;
            break;
        }
    }
    assert!(pruned, "stale roots prevented bounded-cache reclamation");
    assert!(progress.memory_metrics().0 <= smaller_limit);
    assert_eq!(
        progress.memory_metrics().0 as u64,
        controller.live.load(std::sync::atomic::Ordering::SeqCst)
    );
    // A same-length metadata mutation invalidates the completed mark. No
    // cached closure may authorize unlink after the native stamp changes.
    let path = store.object_path(references.table());
    let mut bytes = std::fs::read(&path).unwrap();
    bytes[20] ^= 1;
    std::fs::write(&path, bytes).unwrap();
    store.publish(orphan, b"orphan block").unwrap();
    // Streaming validates the first corrupt entry immediately, before the
    // whole-table digest is available on the next bounded pass.
    let error = store
        .sweep_unreachable_bounded(
            &[published.manifest()],
            &Default::default(),
            budget,
            &mut || Ok(()),
            Some(&mut progress),
        )
        .unwrap_err();
    assert!(
        error
            .to_string()
            .contains("bucket range endpoints are inverted"),
        "{error}"
    );
    assert!(store.object_path(orphan).exists());
    assert!(store
        .sweep_unreachable_bounded(
            &[published.manifest()],
            &Default::default(),
            budget,
            &mut || Ok(()),
            Some(&mut progress)
        )
        .is_err());
    assert!(store.object_path(orphan).exists());
    drop(progress);
    assert_eq!(controller.live.load(std::sync::atomic::Ordering::SeqCst), 0);
    cleanup(&root);
}
