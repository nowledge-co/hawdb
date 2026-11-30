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
use crate::checkpoint_block::{CheckpointBlockKind, BLOCK_FORMAT_VERSION};
use crate::checkpoint_block_descriptor;
use crate::checkpoint_block_table::{CheckpointBlockEntry, CheckpointBlockTable};
use crate::immutable_object::{ImmutableObjectStore, PublishOutcome};
use std::path::{Path, PathBuf};
use std::time::{SystemTime, UNIX_EPOCH};

fn digest(byte: u8) -> Sha256Digest {
    Sha256Digest::from_bytes([byte; SHA256_BYTES])
}

fn table_entries(entry_count: u64) -> ObjectReference {
    ObjectReference {
        kind: ObjectKind::CheckpointBlockTable,
        format_version: BLOCK_TABLE_FORMAT_VERSION,
        byte_length: EMPTY_TABLE_BYTES + entry_count * BLOCK_TABLE_ENTRY_BYTES as u64,
        sha256: digest(7),
    }
}

fn table_entry(part: u32, byte: u8, namespace: Option<u8>) -> CheckpointBlockEntry {
    let first_key = u64::from(part) * 2;
    CheckpointBlockEntry {
        kind: CheckpointBlockKind::CanonicalNodes,
        bucket_start: 0,
        bucket_end: 7,
        first_key,
        last_key: first_key + 1,
        part,
        record_count: 1,
        block: ObjectReference {
            kind: ObjectKind::CheckpointBlock,
            format_version: BLOCK_FORMAT_VERSION,
            byte_length: 128,
            sha256: digest(byte),
        },
        spill_namespace: namespace.map(digest),
    }
}

fn fixture_table() -> CheckpointBlockTable {
    CheckpointBlockTable::new(vec![
        table_entry(0, 10, Some(1)),
        table_entry(1, 11, Some(2)),
        table_entry(2, 12, Some(1)),
    ])
    .unwrap()
}

fn block(byte: u8) -> ObjectReference {
    ObjectReference {
        kind: ObjectKind::CheckpointBlock,
        format_version: BLOCK_FORMAT_VERSION,
        byte_length: 128,
        sha256: digest(byte),
    }
}

fn binding_table(id: u8) -> CheckpointBlockTable {
    CheckpointBlockTable::new(vec![
        CheckpointBlockEntry {
            kind: CheckpointBlockKind::CanonicalNodes,
            bucket_start: 0,
            bucket_end: 10,
            first_key: 0,
            last_key: 5,
            part: 0,
            record_count: 2,
            block: block(id),
            spill_namespace: None,
        },
        CheckpointBlockEntry {
            kind: CheckpointBlockKind::CanonicalRelationships,
            bucket_start: 0,
            bucket_end: 10,
            first_key: 0,
            last_key: 3,
            part: 0,
            record_count: 2,
            block: block(id + 1),
            spill_namespace: None,
        },
    ])
    .unwrap()
}

fn publish_descriptors(
    store: &mut ImmutableObjectStore,
    table: &CheckpointBlockTable,
) -> Vec<CheckpointBlockDescriptorReference> {
    let kinds: std::collections::BTreeSet<_> =
        table.entries().iter().map(|entry| entry.kind).collect();
    kinds
        .into_iter()
        .map(|kind| {
            let built = checkpoint_block_descriptor::build(kind, table).unwrap();
            let published = checkpoint_block_descriptor::publish(store, built).unwrap();
            CheckpointBlockDescriptorReference::new(kind, published.root())
        })
        .collect()
}

fn test_root(label: &str) -> PathBuf {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    std::env::temp_dir().join(format!("hawdb-checkpoint-block-manifest-{label}-{nanos}"))
}

fn cleanup(root: &Path) {
    let _ = std::fs::remove_dir_all(root);
}

#[test]
fn roundtrips_empty_and_non_empty_manifests() {
    let empty = CheckpointBlockManifest::new(7, 9, table_entries(0), vec![], vec![]).unwrap();
    assert_eq!(empty.block_count(), 0);
    let encoded = encode(&empty).unwrap();
    assert_eq!(decode(&encoded).unwrap(), empty);
    let reference = empty.object_reference().unwrap();
    assert_eq!(reference.kind, ObjectKind::CheckpointBlockManifest);
    assert_eq!(reference.format_version, BLOCK_MANIFEST_FORMAT_VERSION);
    assert_eq!(reference.byte_length, encoded.len() as u64);

    let manifest =
        CheckpointBlockManifest::new(11, 13, table_entries(3), vec![], vec![digest(1), digest(5)])
            .unwrap();
    assert_eq!(manifest.generation(), 11);
    assert_eq!(manifest.source_commit_epoch(), 13);
    assert_eq!(manifest.table(), table_entries(3));
    assert_eq!(manifest.block_count(), 3);
    assert_eq!(manifest.spill_namespaces(), &[digest(1), digest(5)]);
    let encoded = encode(&manifest).unwrap();
    assert_eq!(
        encoded.len(),
        BLOCK_MANIFEST_HEADER_BYTES
            + 2 * BLOCK_MANIFEST_NAMESPACE_BYTES
            + BLOCK_MANIFEST_DIGEST_BYTES
    );
    assert_eq!(decode(&encoded).unwrap(), manifest);
}

#[test]
fn rejects_invalid_table_bindings() {
    let mut table = table_entries(1);
    table.kind = ObjectKind::CheckpointBlock;
    assert!(matches!(
        CheckpointBlockManifest::new(1, 1, table, vec![], vec![]),
        Err(CheckpointBlockManifestError::Corrupt(
            "checkpoint block manifest table is not a block table"
        ))
    ));

    let mut table = table_entries(1);
    table.format_version = BLOCK_TABLE_FORMAT_VERSION + 1;
    assert!(matches!(
        CheckpointBlockManifest::new(1, 1, table, vec![], vec![]),
        Err(CheckpointBlockManifestError::Corrupt(
            "checkpoint block manifest table format version is unsupported"
        ))
    ));

    for length in [EMPTY_TABLE_BYTES - 1, MAX_CHECKPOINT_BLOCK_TABLE_BYTES + 1] {
        let mut table = table_entries(1);
        table.byte_length = length;
        assert!(matches!(
            CheckpointBlockManifest::new(1, 1, table, vec![], vec![]),
            Err(CheckpointBlockManifestError::Corrupt(
                "checkpoint block manifest table length is outside the table bounds"
            ))
        ));
    }

    let mut table = table_entries(1);
    table.byte_length += 1;
    assert!(matches!(
        CheckpointBlockManifest::new(1, 1, table, vec![], vec![]),
        Err(CheckpointBlockManifestError::Corrupt(
            "checkpoint block manifest table length is not entry aligned"
        ))
    ));
}

#[test]
fn rejects_invalid_spill_namespaces() {
    assert!(matches!(
        CheckpointBlockManifest::new(1, 1, table_entries(1), vec![], vec![digest(0)]),
        Err(CheckpointBlockManifestError::Corrupt(
            "checkpoint block manifest has an empty spill namespace"
        ))
    ));
    assert!(matches!(
        CheckpointBlockManifest::new(1, 1, table_entries(2), vec![], vec![digest(5), digest(1)]),
        Err(CheckpointBlockManifestError::Corrupt(
            "checkpoint block manifest spill namespaces are not strictly increasing"
        ))
    ));
    assert!(matches!(
        CheckpointBlockManifest::new(1, 1, table_entries(2), vec![], vec![digest(1), digest(1)]),
        Err(CheckpointBlockManifestError::Corrupt(
            "checkpoint block manifest spill namespaces are not strictly increasing"
        ))
    ));
    assert!(matches!(
        CheckpointBlockManifest::new(1, 1, table_entries(0), vec![], vec![digest(1)]),
        Err(CheckpointBlockManifestError::Corrupt(
            "checkpoint block manifest names more spill namespaces than blocks"
        ))
    ));
}

#[test]
fn rejects_too_many_spill_namespaces() {
    let count = MAX_CHECKPOINT_BLOCK_MANIFEST_NAMESPACES + 1;
    let namespaces = (0..count)
        .map(|index| {
            let mut bytes = [0u8; SHA256_BYTES];
            bytes[SHA256_BYTES - 8..].copy_from_slice(&(index as u64).to_le_bytes());
            Sha256Digest::from_bytes(bytes)
        })
        .collect::<Vec<_>>();
    assert!(matches!(
        CheckpointBlockManifest::new(1, 1, table_entries(count as u64), vec![], namespaces),
        Err(CheckpointBlockManifestError::TooManySpillNamespaces { .. })
    ));
}

#[test]
fn rejects_corrupt_encodings() {
    let manifest =
        CheckpointBlockManifest::new(3, 4, table_entries(2), vec![], vec![digest(1)]).unwrap();
    let encoded = encode(&manifest).unwrap();

    let mut damaged = encoded.clone();
    damaged[0] ^= 1;
    assert!(decode(&damaged).is_err());

    let mut damaged = encoded.clone();
    damaged[8..10].copy_from_slice(&(BLOCK_MANIFEST_FORMAT_VERSION + 1).to_le_bytes());
    assert!(matches!(
        decode(&damaged),
        Err(CheckpointBlockManifestError::UnsupportedVersion { .. })
    ));

    let mut damaged = encoded.clone();
    damaged[10] = 1;
    assert!(decode(&damaged).is_err());

    let mut damaged = encoded.clone();
    damaged[42] = ObjectKind::CheckpointBlock as u8;
    assert!(decode(&damaged).is_err());

    let mut damaged = encoded.clone();
    damaged[43] = 1;
    assert!(decode(&damaged).is_err());

    let mut damaged = encoded.clone();
    let last = damaged.len() - 1;
    damaged[last] ^= 1;
    assert!(decode(&damaged).is_err());

    assert!(decode(&encoded[..encoded.len() - 1]).is_err());
    assert!(decode(&[encoded.as_slice(), b"x"].concat()).is_err());

    let mut damaged = encoded.clone();
    damaged[12..16].copy_from_slice(&2u32.to_le_bytes());
    assert!(decode(&damaged).is_err());
}

#[test]
fn publishes_and_reuses_the_manifest_object() {
    let root = test_root("store");
    let mut store = ImmutableObjectStore::open(&root).unwrap();
    let manifest =
        CheckpointBlockManifest::new(5, 6, table_entries(4), vec![], vec![digest(2), digest(3)])
            .unwrap();
    let reference = manifest.object_reference().unwrap();
    let encoded = encode(&manifest).unwrap();

    assert_eq!(
        store.publish(reference, &encoded).unwrap(),
        PublishOutcome::Published
    );
    assert_eq!(decode(&store.read(reference).unwrap()).unwrap(), manifest);
    assert_eq!(
        store.publish(reference, &encoded).unwrap(),
        PublishOutcome::Reused
    );
    store.verify_stored(reference).unwrap();
    drop(store);

    let mut reopened = ImmutableObjectStore::open(&root).unwrap();
    let inventory = reopened.inventory(16, 1024 * 1024).unwrap();
    assert_eq!(inventory.objects, vec![reference]);
    reopened.verify_stored(reference).unwrap();
    let report = reopened
        .reclaim_unreachable(&inventory.objects, &[reference])
        .unwrap();
    assert_eq!(report.retained_objects, 1);
    assert_eq!(report.reclaimed_objects, 0);
    let report = reopened
        .reclaim_unreachable(&inventory.objects, &[])
        .unwrap();
    assert_eq!(report.reclaimed_objects, 1);
    assert!(reopened.verify_stored(reference).is_err());

    cleanup(&root);
}

#[test]
fn rejects_an_empty_table_digest() {
    let mut table = table_entries(0);
    table.sha256 = Sha256Digest::from_bytes([0; SHA256_BYTES]);
    assert!(matches!(
        CheckpointBlockManifest::new(1, 1, table, vec![], vec![]),
        Err(CheckpointBlockManifestError::Corrupt(
            "checkpoint block manifest table digest is empty"
        ))
    ));

    let valid = CheckpointBlockManifest::new(1, 1, table_entries(0), vec![], vec![]).unwrap();
    let mut encoded = encode(&valid).unwrap();
    encoded[52..84].fill(0);
    let content_len = encoded.len() - BLOCK_MANIFEST_DIGEST_BYTES;
    let mut hasher = IntegrityHasher::new();
    hasher.update(&encoded[..content_len]);
    let resealed = hasher.finish().sha256;
    encoded[content_len..].copy_from_slice(resealed.as_bytes());
    assert!(matches!(
        decode(&encoded),
        Err(CheckpointBlockManifestError::Corrupt(
            "checkpoint block manifest table digest is empty"
        ))
    ));
}

#[test]
fn derives_and_verifies_the_table_spill_closure() {
    let table = fixture_table();
    let manifest = CheckpointBlockManifest::from_table(7, 9, &table).unwrap();
    assert_eq!(manifest.table(), table.object_reference().unwrap());
    assert_eq!(manifest.block_count(), table.entries().len() as u64);
    assert_eq!(manifest.spill_namespaces(), &[digest(1), digest(2)]);
    manifest.verify_table(&table).unwrap();

    let encoded = encode(&manifest).unwrap();
    let decoded = decode(&encoded).unwrap();
    assert_eq!(decoded, manifest);
    decoded.verify_table(&table).unwrap();

    let empty = CheckpointBlockTable::new(vec![]).unwrap();
    let empty_manifest = CheckpointBlockManifest::from_table(1, 1, &empty).unwrap();
    assert!(empty_manifest.spill_namespaces().is_empty());
    empty_manifest.verify_table(&empty).unwrap();
}

#[test]
fn rejects_manifests_that_disagree_with_the_table() {
    let table = fixture_table();
    let table_reference = table.object_reference().unwrap();

    let missing = CheckpointBlockManifest::new(1, 1, table_reference, vec![], vec![]).unwrap();
    assert!(matches!(
        missing.verify_table(&table),
        Err(CheckpointBlockManifestError::Corrupt(
            "checkpoint block manifest spill namespaces do not match the bound table"
        ))
    ));

    let extra = CheckpointBlockManifest::new(
        1,
        1,
        table_reference,
        vec![],
        vec![digest(1), digest(2), digest(3)],
    )
    .unwrap();
    assert!(matches!(
        extra.verify_table(&table),
        Err(CheckpointBlockManifestError::Corrupt(
            "checkpoint block manifest spill namespaces do not match the bound table"
        ))
    ));

    let mismatched =
        CheckpointBlockManifest::new(1, 1, table_reference, vec![], vec![digest(9)]).unwrap();
    assert!(matches!(
        mismatched.verify_table(&table),
        Err(CheckpointBlockManifestError::Corrupt(
            "checkpoint block manifest spill namespaces do not match the bound table"
        ))
    ));

    let wrong_table = CheckpointBlockManifest::new(1, 1, table_entries(0), vec![], vec![]).unwrap();
    assert!(matches!(
        wrong_table.verify_table(&table),
        Err(CheckpointBlockManifestError::Corrupt(
            "checkpoint block manifest table identity does not match the supplied table"
        ))
    ));
}

#[test]
fn binds_and_verifies_descriptor_roots() {
    let root = test_root("descriptors");
    let mut store = ImmutableObjectStore::open(&root).unwrap();
    let table = binding_table(20);
    let descriptors = publish_descriptors(&mut store, &table);
    assert_eq!(descriptors.len(), 2);

    let manifest = CheckpointBlockManifest::from_table_and_descriptors(
        &store,
        7,
        9,
        &table,
        descriptors.clone(),
    )
    .unwrap();
    assert_eq!(manifest.descriptors(), descriptors.as_slice());
    manifest.verify(&store, &table).unwrap();
    let decoded = decode(&encode(&manifest).unwrap()).unwrap();
    decoded.verify(&store, &table).unwrap();

    let table_only = CheckpointBlockManifest::from_table(7, 9, &table).unwrap();
    assert!(matches!(
        table_only.verify(&store, &table),
        Err(CheckpointBlockManifestError::Corrupt(
            "checkpoint block manifest descriptors do not match the table block kinds"
        ))
    ));

    assert!(matches!(
        CheckpointBlockManifest::from_table_and_descriptors(
            &store,
            7,
            9,
            &table,
            vec![descriptors[0]],
        ),
        Err(CheckpointBlockManifestError::Corrupt(
            "checkpoint block manifest descriptors do not match the table block kinds"
        ))
    ));

    let empty = CheckpointBlockTable::new(vec![]).unwrap();
    let adjacency = checkpoint_block_descriptor::build(CheckpointBlockKind::Adjacency, &empty)
        .and_then(|built| checkpoint_block_descriptor::publish(&mut store, built))
        .unwrap();
    let mut extra = descriptors.clone();
    extra.push(CheckpointBlockDescriptorReference::new(
        CheckpointBlockKind::Adjacency,
        adjacency.root(),
    ));
    assert!(matches!(
        CheckpointBlockManifest::from_table_and_descriptors(&store, 7, 9, &table, extra),
        Err(CheckpointBlockManifestError::Corrupt(
            "checkpoint block manifest descriptors do not match the table block kinds"
        ))
    ));

    let mut duplicate = descriptors.clone();
    duplicate.push(descriptors[0]);
    assert!(matches!(
        CheckpointBlockManifest::from_table_and_descriptors(&store, 7, 9, &table, duplicate),
        Err(CheckpointBlockManifestError::Corrupt(
            "checkpoint block manifest has duplicate descriptor kinds"
        ))
    ));

    let other = binding_table(40);
    let other_descriptors = publish_descriptors(&mut store, &other);
    assert!(matches!(
        CheckpointBlockManifest::from_table_and_descriptors(
            &store,
            7,
            9,
            &table,
            other_descriptors,
        ),
        Err(CheckpointBlockManifestError::Corrupt(
            "checkpoint block descriptor root does not match the descriptor derived from the table"
        ))
    ));

    let mismatched = vec![
        CheckpointBlockDescriptorReference::new(
            CheckpointBlockKind::CanonicalNodes,
            descriptors[1].reference(),
        ),
        CheckpointBlockDescriptorReference::new(
            CheckpointBlockKind::CanonicalRelationships,
            descriptors[1].reference(),
        ),
    ];
    assert!(matches!(
        CheckpointBlockManifest::from_table_and_descriptors(&store, 7, 9, &table, mismatched),
        Err(CheckpointBlockManifestError::Corrupt(
            "checkpoint block descriptor root does not match the descriptor derived from the table"
        ))
    ));

    cleanup(&root);
}

fn reseal(encoded: &mut [u8]) {
    let content_len = encoded.len() - BLOCK_MANIFEST_DIGEST_BYTES;
    let mut hasher = IntegrityHasher::new();
    hasher.update(&encoded[..content_len]);
    let digest = hasher.finish().sha256;
    encoded[content_len..].copy_from_slice(digest.as_bytes());
}

#[test]
fn rejects_corrupt_descriptor_entries() {
    let root = test_root("corrupt-descriptors");
    let mut store = ImmutableObjectStore::open(&root).unwrap();
    let table = binding_table(20);
    let descriptors = publish_descriptors(&mut store, &table);
    let manifest =
        CheckpointBlockManifest::from_table_and_descriptors(&store, 7, 9, &table, descriptors)
            .unwrap();
    let encoded = encode(&manifest).unwrap();
    let offset = BLOCK_MANIFEST_HEADER_BYTES;

    let mut damaged = encoded.clone();
    damaged[offset] = 0;
    reseal(&mut damaged);
    assert!(decode(&damaged).is_err());

    let mut damaged = encoded.clone();
    damaged[offset + 1] = 1;
    reseal(&mut damaged);
    assert!(decode(&damaged).is_err());

    let mut damaged = encoded.clone();
    damaged[offset + 2..offset + 4]
        .copy_from_slice(&(BLOCK_DESCRIPTOR_FORMAT_VERSION + 1).to_le_bytes());
    reseal(&mut damaged);
    assert!(decode(&damaged).is_err());

    let mut damaged = encoded.clone();
    damaged[offset + 4..offset + 12].copy_from_slice(&0u64.to_le_bytes());
    reseal(&mut damaged);
    assert!(decode(&damaged).is_err());

    let mut damaged = encoded.clone();
    damaged[offset + 12..offset + 44].fill(0);
    reseal(&mut damaged);
    assert!(decode(&damaged).is_err());

    let mut damaged = encoded.clone();
    damaged[16..20].copy_from_slice(&1u32.to_le_bytes());
    reseal(&mut damaged);
    assert!(decode(&damaged).is_err());

    cleanup(&root);
}
