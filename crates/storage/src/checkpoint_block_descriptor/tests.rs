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
use crate::checkpoint_block_manifest::{
    CheckpointBlockDescriptorReference, CheckpointBlockManifest, CheckpointBlockManifestError,
};
use crate::checkpoint_block_table::CheckpointBlockTable;
use hawdb_integrity::IntegrityHasher;
use std::path::{Path, PathBuf};
use std::time::{SystemTime, UNIX_EPOCH};

fn block(index: usize) -> ObjectReference {
    let mut digest = [1u8; SHA256_BYTES];
    digest[..8].copy_from_slice(&(index as u64).to_le_bytes());
    ObjectReference {
        kind: ObjectKind::CheckpointBlock,
        format_version: BLOCK_FORMAT_VERSION,
        byte_length: 128,
        sha256: Sha256Digest::from_bytes(digest),
    }
}

fn table_with_offset(
    count: usize,
    kind: CheckpointBlockKind,
    offset: usize,
) -> CheckpointBlockTable {
    CheckpointBlockTable::new(
        (0..count)
            .map(|index| CheckpointBlockEntry {
                kind,
                bucket_start: 0,
                bucket_end: u64::MAX,
                first_key: index as u64 * 4,
                last_key: index as u64 * 4 + 1,
                part: index as u32,
                record_count: 2,
                block: block(offset + index + 1),
                spill_namespace: None,
            })
            .collect(),
    )
    .unwrap()
}

fn table(count: usize, kind: CheckpointBlockKind) -> CheckpointBlockTable {
    table_with_offset(count, kind, 0)
}

fn publish_page(store: &mut ImmutableObjectStore, encoded: &[u8]) -> ObjectReference {
    let reference = descriptor_reference(encoded);
    store.publish(reference, encoded).unwrap();
    reference
}

fn test_root(label: &str) -> PathBuf {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    std::env::temp_dir().join(format!("hawdb-block-descriptor-{label}-{nanos}"))
}

fn cleanup(root: &Path) {
    let _ = std::fs::remove_dir_all(root);
}

#[test]
fn finds_every_entry_across_leaf_pages_after_reopen() {
    let root = test_root("leaves");
    let table = table(300, CheckpointBlockKind::CanonicalNodes);
    let table_reference = table.object_reference().unwrap();
    let built = build(CheckpointBlockKind::CanonicalNodes, &table).unwrap();
    let pages = built.pages().len();
    let root_page = decode_root(built.root_encoded()).unwrap();
    assert_eq!(root_page.kind, CheckpointBlockKind::CanonicalNodes);
    assert_eq!(root_page.table, table.object_reference().unwrap());
    assert!(!root_page.directories.is_empty());
    let descriptor = {
        let mut store = ImmutableObjectStore::open(&root).unwrap();
        publish(&mut store, built).unwrap().root()
    };
    assert!(pages > 1);

    let store = ImmutableObjectStore::open(&root).unwrap();
    for index in 0..300u64 {
        let entry = &table.entries()[index as usize];
        assert_eq!(
            find(
                &store,
                descriptor,
                table_reference,
                CheckpointBlockKind::CanonicalNodes,
                entry.first_key,
            )
            .unwrap(),
            Some(entry.block)
        );
        assert_eq!(
            find(
                &store,
                descriptor,
                table_reference,
                CheckpointBlockKind::CanonicalNodes,
                entry.last_key,
            )
            .unwrap(),
            Some(entry.block)
        );
        assert_eq!(
            find(
                &store,
                descriptor,
                table_reference,
                CheckpointBlockKind::CanonicalNodes,
                entry.first_key + 2,
            )
            .unwrap(),
            None
        );
    }
    assert!(matches!(
        find(
            &store,
            descriptor,
            table_reference,
            CheckpointBlockKind::CanonicalRelationships,
            0,
        ),
        Err(CheckpointBlockDescriptorError::Corrupt(_))
    ));

    cleanup(&root);
}

#[test]
fn finds_across_directory_pages() {
    let root = test_root("directories");
    let count = MAX_CHECKPOINT_BLOCK_DESCRIPTOR_LEAF_ENTRIES
        * MAX_CHECKPOINT_BLOCK_DESCRIPTOR_DIRECTORY_ENTRIES
        + 1;
    let table = table(count, CheckpointBlockKind::CanonicalNodes);
    let table_reference = table.object_reference().unwrap();
    let built = build(CheckpointBlockKind::CanonicalNodes, &table).unwrap();
    let descriptor = {
        let mut store = ImmutableObjectStore::open(&root).unwrap();
        publish(&mut store, built).unwrap().root()
    };

    let store = ImmutableObjectStore::open(&root).unwrap();
    for index in [0usize, count - 1] {
        let entry = &table.entries()[index];
        assert_eq!(
            find(
                &store,
                descriptor,
                table_reference,
                CheckpointBlockKind::CanonicalNodes,
                entry.first_key,
            )
            .unwrap(),
            Some(entry.block)
        );
    }

    cleanup(&root);
}

#[test]
fn empty_descriptor_finds_nothing() {
    let root = test_root("empty");
    let table = table(0, CheckpointBlockKind::CanonicalNodes);
    let table_reference = table.object_reference().unwrap();
    let built = build(CheckpointBlockKind::CanonicalNodes, &table).unwrap();
    assert_eq!(built.pages().len(), 0);
    let descriptor = {
        let mut store = ImmutableObjectStore::open(&root).unwrap();
        publish(&mut store, built).unwrap().root()
    };
    let store = ImmutableObjectStore::open(&root).unwrap();
    assert_eq!(
        find(
            &store,
            descriptor,
            table_reference,
            CheckpointBlockKind::CanonicalNodes,
            0,
        )
        .unwrap(),
        None
    );
    cleanup(&root);
}

#[test]
fn rejects_missing_and_corrupt_pages() {
    for corrupt in [false, true] {
        let root = test_root(if corrupt { "corrupt" } else { "missing" });
        let table = table(300, CheckpointBlockKind::CanonicalNodes);
        let table_reference = table.object_reference().unwrap();
        let built = build(CheckpointBlockKind::CanonicalNodes, &table).unwrap();
        let first_page = built.pages()[0].0;
        let descriptor = {
            let mut store = ImmutableObjectStore::open(&root).unwrap();
            let published = publish(&mut store, built).unwrap();
            let path = store.object_path(first_page);
            if corrupt {
                std::fs::write(&path, b"corrupt page").unwrap();
            } else {
                std::fs::remove_file(&path).unwrap();
            }
            published.root()
        };
        let store = ImmutableObjectStore::open(&root).unwrap();
        assert!(find(
            &store,
            descriptor,
            table_reference,
            CheckpointBlockKind::CanonicalNodes,
            0,
        )
        .is_err());
        cleanup(&root);
    }
}

#[test]
fn rejects_corrupt_page_encodings() {
    let page = LeafPage {
        kind: CheckpointBlockKind::CanonicalNodes,
        blocks: vec![RangeEntry {
            first_key: 0,
            last_key: 1,
            reference: block(1),
        }],
    };
    let encoded = encode_page(PageKind::Leaf, &page).unwrap();
    assert_eq!(decode_leaf(&encoded).unwrap(), page);

    let mut damaged = encoded.clone();
    damaged[0] ^= 1;
    assert!(decode_leaf(&damaged).is_err());

    let mut damaged = encoded.clone();
    damaged[8..10].copy_from_slice(&(BLOCK_DESCRIPTOR_FORMAT_VERSION + 1).to_le_bytes());
    assert!(matches!(
        decode_leaf(&damaged),
        Err(CheckpointBlockDescriptorError::UnsupportedVersion { .. })
    ));

    let mut damaged = encoded.clone();
    damaged[10] = PAGE_KIND_DIRECTORY;
    assert!(decode_leaf(&damaged).is_err());

    let mut damaged = encoded.clone();
    damaged[11] = 0;
    assert!(decode_leaf(&damaged).is_err());

    let mut damaged = encoded.clone();
    damaged[16] = 1;
    assert!(decode_leaf(&damaged).is_err());

    let mut damaged = encoded.clone();
    damaged[12..16].copy_from_slice(&2u32.to_le_bytes());
    assert!(decode_leaf(&damaged).is_err());

    let mut damaged = encoded.clone();
    let last = damaged.len() - 1;
    damaged[last] ^= 1;
    assert!(decode_leaf(&damaged).is_err());
    assert!(decode_leaf(&encoded[..encoded.len() - 1]).is_err());
    assert!(decode_leaf(&[encoded.as_slice(), b"x"].concat()).is_err());
}

#[test]
fn rejects_unordered_keys_after_a_valid_page_digest() {
    let page = LeafPage {
        kind: CheckpointBlockKind::CanonicalNodes,
        blocks: vec![
            RangeEntry {
                first_key: 0,
                last_key: 4,
                reference: block(1),
            },
            RangeEntry {
                first_key: 5,
                last_key: 9,
                reference: block(2),
            },
        ],
    };
    let mut encoded = encode_page(PageKind::Leaf, &page).unwrap();
    let second_first_key = BLOCK_DESCRIPTOR_PAGE_HEADER_BYTES + BLOCK_DESCRIPTOR_ENTRY_BYTES;
    encoded[second_first_key..second_first_key + 8].copy_from_slice(&4u64.to_le_bytes());
    let content_len = encoded.len() - BLOCK_DESCRIPTOR_DIGEST_BYTES;
    let mut hasher = IntegrityHasher::new();
    hasher.update(&encoded[..content_len]);
    encoded[content_len..].copy_from_slice(hasher.finish().sha256.as_bytes());
    assert!(matches!(
        decode_leaf(&encoded),
        Err(CheckpointBlockDescriptorError::Corrupt(
            "checkpoint block descriptor entry key ranges are not ordered"
        ))
    ));
}

#[test]
fn rejects_a_descriptor_bound_to_a_different_table() {
    let root = test_root("table-mismatch");
    let table_a = table(300, CheckpointBlockKind::CanonicalNodes);
    let table_b = table_with_offset(300, CheckpointBlockKind::CanonicalNodes, 1_000);
    let table_a_reference = table_a.object_reference().unwrap();
    let table_b_reference = table_b.object_reference().unwrap();
    let built = build(CheckpointBlockKind::CanonicalNodes, &table_b).unwrap();
    let descriptor = {
        let mut store = ImmutableObjectStore::open(&root).unwrap();
        publish(&mut store, built).unwrap().root()
    };
    let store = ImmutableObjectStore::open(&root).unwrap();
    let key = table_b.entries()[0].first_key;

    assert!(matches!(
        find(
            &store,
            descriptor,
            table_a_reference,
            CheckpointBlockKind::CanonicalNodes,
            key,
        ),
        Err(CheckpointBlockDescriptorError::Corrupt(
            "checkpoint block descriptor table identity does not match the expected table"
        ))
    ));
    assert_eq!(
        find(
            &store,
            descriptor,
            table_b_reference,
            CheckpointBlockKind::CanonicalNodes,
            key,
        )
        .unwrap(),
        Some(table_b.entries()[0].block)
    );

    cleanup(&root);
}

#[test]
fn rejects_an_oversized_root_before_reading_it() {
    let root = test_root("oversized-root");
    let mut store = ImmutableObjectStore::open(&root).unwrap();
    let bytes = vec![0x5a; (MAX_CHECKPOINT_BLOCK_DESCRIPTOR_PAGE_BYTES + 1) as usize];
    let reference = ObjectReference::for_bytes(
        ObjectKind::CheckpointBlockDescriptor,
        BLOCK_DESCRIPTOR_FORMAT_VERSION,
        &bytes,
    );
    store.publish(reference, &bytes).unwrap();
    let table = table(0, CheckpointBlockKind::CanonicalNodes);
    let table_reference = table.object_reference().unwrap();

    assert!(matches!(
        find(
            &store,
            reference,
            table_reference,
            CheckpointBlockKind::CanonicalNodes,
            0,
        ),
        Err(CheckpointBlockDescriptorError::Corrupt(
            "checkpoint block descriptor root length is outside the root bounds"
        ))
    ));

    cleanup(&root);
}

#[test]
fn rejects_parent_and_child_range_disagreement_at_each_level() {
    let root = test_root("range-mismatch");
    let table = table(0, CheckpointBlockKind::CanonicalNodes);
    let table_reference = table.object_reference().unwrap();
    let mut store = ImmutableObjectStore::open(&root).unwrap();

    let leaf = LeafPage {
        kind: CheckpointBlockKind::CanonicalNodes,
        blocks: vec![RangeEntry {
            first_key: 0,
            last_key: 100,
            reference: block(1),
        }],
    };
    let leaf_reference = publish_page(&mut store, &encode_page(PageKind::Leaf, &leaf).unwrap());

    let root_range_mismatch = RootPage {
        kind: CheckpointBlockKind::CanonicalNodes,
        table: table_reference,
        directories: vec![RangeEntry {
            first_key: 0,
            last_key: 200,
            reference: publish_page(
                &mut store,
                &encode_page(
                    PageKind::Directory,
                    &DirectoryPage {
                        kind: CheckpointBlockKind::CanonicalNodes,
                        leaves: vec![RangeEntry {
                            first_key: 0,
                            last_key: 100,
                            reference: leaf_reference,
                        }],
                    },
                )
                .unwrap(),
            ),
        }],
    };
    let root_reference = publish_page(
        &mut store,
        &encode_page(PageKind::Root, &root_range_mismatch).unwrap(),
    );
    assert!(matches!(
        find(
            &store,
            root_reference,
            table_reference,
            CheckpointBlockKind::CanonicalNodes,
            150,
        ),
        Err(CheckpointBlockDescriptorError::Corrupt(
            "checkpoint block descriptor directory range does not match its root entry"
        ))
    ));

    let leaf_range_mismatch = RootPage {
        kind: CheckpointBlockKind::CanonicalNodes,
        table: table_reference,
        directories: vec![RangeEntry {
            first_key: 0,
            last_key: 50,
            reference: publish_page(
                &mut store,
                &encode_page(
                    PageKind::Directory,
                    &DirectoryPage {
                        kind: CheckpointBlockKind::CanonicalNodes,
                        leaves: vec![RangeEntry {
                            first_key: 0,
                            last_key: 50,
                            reference: leaf_reference,
                        }],
                    },
                )
                .unwrap(),
            ),
        }],
    };
    let root_reference = publish_page(
        &mut store,
        &encode_page(PageKind::Root, &leaf_range_mismatch).unwrap(),
    );
    assert!(matches!(
        find(
            &store,
            root_reference,
            table_reference,
            CheckpointBlockKind::CanonicalNodes,
            25,
        ),
        Err(CheckpointBlockDescriptorError::Corrupt(
            "checkpoint block descriptor leaf range does not match its directory entry"
        ))
    ));

    cleanup(&root);
}

#[test]
fn validates_a_descriptor_binding_without_a_key() {
    let root = test_root("binding");
    let table = table(300, CheckpointBlockKind::CanonicalNodes);
    let table_reference = table.object_reference().unwrap();
    let built = build(CheckpointBlockKind::CanonicalNodes, &table).unwrap();
    let descriptor = {
        let mut store = ImmutableObjectStore::open(&root).unwrap();
        publish(&mut store, built).unwrap().root()
    };
    let store = ImmutableObjectStore::open(&root).unwrap();
    let binding = validate_binding(
        &store,
        descriptor,
        table_reference,
        CheckpointBlockKind::CanonicalNodes,
    )
    .unwrap();
    assert_eq!(binding.kind(), CheckpointBlockKind::CanonicalNodes);
    assert_eq!(binding.table(), table_reference);

    let other = table_with_offset(1, CheckpointBlockKind::CanonicalNodes, 1_000);
    assert!(matches!(
        validate_binding(
            &store,
            descriptor,
            other.object_reference().unwrap(),
            CheckpointBlockKind::CanonicalNodes,
        ),
        Err(CheckpointBlockDescriptorError::Corrupt(
            "checkpoint block descriptor table identity does not match the expected table"
        ))
    ));
    assert!(matches!(
        validate_binding(
            &store,
            descriptor,
            table_reference,
            CheckpointBlockKind::CanonicalRelationships,
        ),
        Err(CheckpointBlockDescriptorError::Corrupt(
            "checkpoint block descriptor kind does not match the requested kind"
        ))
    ));

    cleanup(&root);
}

#[test]
fn manifest_rejects_self_consistent_roots_that_do_not_match_the_table() {
    let root = test_root("manifest-mismatch");
    let mut store = ImmutableObjectStore::open(&root).unwrap();

    let table_many = table(300, CheckpointBlockKind::CanonicalNodes);
    let table_reference = table_many.object_reference().unwrap();
    let empty_root = RootPage {
        kind: CheckpointBlockKind::CanonicalNodes,
        table: table_reference,
        directories: vec![],
    };
    let empty_reference = publish_page(
        &mut store,
        &encode_page(PageKind::Root, &empty_root).unwrap(),
    );
    assert!(matches!(
        CheckpointBlockManifest::from_table_and_descriptors(
            &store,
            1,
            1,
            &table_many,
            vec![CheckpointBlockDescriptorReference::new(
                CheckpointBlockKind::CanonicalNodes,
                empty_reference,
            )],
        ),
        Err(CheckpointBlockManifestError::Corrupt(
            "checkpoint block descriptor root does not match the descriptor derived from the table"
        ))
    ));

    let table_one = table(1, CheckpointBlockKind::CanonicalNodes);
    let table_reference = table_one.object_reference().unwrap();
    let leaf = LeafPage {
        kind: CheckpointBlockKind::CanonicalNodes,
        blocks: vec![RangeEntry {
            first_key: 0,
            last_key: 1,
            reference: block(999),
        }],
    };
    let leaf_reference = publish_page(&mut store, &encode_page(PageKind::Leaf, &leaf).unwrap());
    let directory = DirectoryPage {
        kind: CheckpointBlockKind::CanonicalNodes,
        leaves: vec![RangeEntry {
            first_key: 0,
            last_key: 1,
            reference: leaf_reference,
        }],
    };
    let directory_reference = publish_page(
        &mut store,
        &encode_page(PageKind::Directory, &directory).unwrap(),
    );
    let root_page = RootPage {
        kind: CheckpointBlockKind::CanonicalNodes,
        table: table_reference,
        directories: vec![RangeEntry {
            first_key: 0,
            last_key: 1,
            reference: directory_reference,
        }],
    };
    let root_reference = publish_page(
        &mut store,
        &encode_page(PageKind::Root, &root_page).unwrap(),
    );
    assert!(matches!(
        CheckpointBlockManifest::from_table_and_descriptors(
            &store,
            1,
            1,
            &table_one,
            vec![CheckpointBlockDescriptorReference::new(
                CheckpointBlockKind::CanonicalNodes,
                root_reference,
            )],
        ),
        Err(CheckpointBlockManifestError::Corrupt(
            "checkpoint block descriptor root does not match the descriptor derived from the table"
        ))
    ));

    cleanup(&root);
}

#[test]
fn verifies_the_complete_descriptor_closure() {
    let root = test_root("closure");
    let table_many = table(300, CheckpointBlockKind::CanonicalNodes);
    let table_reference = table_many.object_reference().unwrap();
    let built = build(CheckpointBlockKind::CanonicalNodes, &table_many).unwrap();
    let descriptor = {
        let mut store = ImmutableObjectStore::open(&root).unwrap();
        publish(&mut store, built).unwrap().root()
    };
    let store = ImmutableObjectStore::open(&root).unwrap();
    let closure = verify_closure(
        &store,
        descriptor,
        table_reference,
        CheckpointBlockKind::CanonicalNodes,
    )
    .unwrap();
    assert_eq!(closure.block_count(), 300);
    assert!(closure.pages().len() >= 4);
    for page in closure.pages() {
        store.verify_stored(*page).unwrap();
    }

    let empty_table = self::table(0, CheckpointBlockKind::CanonicalNodes);
    let empty_built = build(CheckpointBlockKind::CanonicalNodes, &empty_table).unwrap();
    let empty_reference = empty_table.object_reference().unwrap();
    let empty_descriptor = {
        let mut store = ImmutableObjectStore::open(&root).unwrap();
        publish(&mut store, empty_built).unwrap().root()
    };
    let closure = verify_closure(
        &store,
        empty_descriptor,
        empty_reference,
        CheckpointBlockKind::CanonicalNodes,
    )
    .unwrap();
    assert_eq!(closure.block_count(), 0);
    assert!(closure.pages().is_empty());

    assert!(verify_closure(
        &store,
        descriptor,
        table_reference,
        CheckpointBlockKind::CanonicalRelationships,
    )
    .is_err());

    cleanup(&root);
}

#[test]
fn rejects_missing_or_corrupt_descriptor_closure_pages() {
    for corrupt in [false, true] {
        let root = test_root(if corrupt {
            "closure-corrupt"
        } else {
            "closure-missing"
        });
        let table = table(300, CheckpointBlockKind::CanonicalNodes);
        let table_reference = table.object_reference().unwrap();
        let built = build(CheckpointBlockKind::CanonicalNodes, &table).unwrap();
        let descriptor = {
            let mut store = ImmutableObjectStore::open(&root).unwrap();
            publish(&mut store, built).unwrap().root()
        };
        let store = ImmutableObjectStore::open(&root).unwrap();
        let closure = verify_closure(
            &store,
            descriptor,
            table_reference,
            CheckpointBlockKind::CanonicalNodes,
        )
        .unwrap();
        let page = if corrupt {
            *closure.pages().last().unwrap()
        } else {
            closure.pages()[0]
        };
        let path = store.object_path(page);
        if corrupt {
            std::fs::write(path, b"corrupt page").unwrap();
        } else {
            std::fs::remove_file(path).unwrap();
        }
        assert!(verify_closure(
            &store,
            descriptor,
            table_reference,
            CheckpointBlockKind::CanonicalNodes,
        )
        .is_err());
        cleanup(&root);
    }
}
