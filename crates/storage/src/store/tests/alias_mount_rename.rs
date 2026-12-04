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

//! A failed checkpoint alias rename in a branch checkpoint (#2217).
//!
//! A branch checkpoint mounts its sealed artifacts as aliases after the local
//! manifest rotation and before the branch head selects it. A failure there
//! already poisons the handle (the local WAL generation differs from the
//! head's), so this handle neither reads nor writes until it is readmitted;
//! it is not fenced. These tests pin that and the readmitted state.

use super::*;
use crate::immutable_files::{AliasRenameFailure, NEXT_ALIAS_RENAME_FAILURE};

fn checkpoint(branch: &mut AdmittedBranchStore) -> hawdb_core::Result<()> {
    let (store, catalog) = branch.store_and_catalog_mut();
    store.checkpoint(catalog)
}

fn message_rows(branch: &AdmittedBranchStore) -> usize {
    branch.store().relational_state().row_count("messages")
}

/// Alias candidates (`<alias>.alias-<pid>-<n>`) anywhere in the project.
fn alias_candidates(root: &Path) -> Vec<PathBuf> {
    let mut found = Vec::new();
    let mut pending = vec![root.to_path_buf()];
    while let Some(directory) = pending.pop() {
        for entry in std::fs::read_dir(directory).unwrap() {
            let entry = entry.unwrap();
            let path = entry.path();
            if entry.file_type().unwrap().is_dir() {
                pending.push(path);
            } else if entry.file_name().to_string_lossy().contains(".alias-") {
                found.push(path);
            }
        }
    }
    found
}

/// Every stored immutable object still hashes to its name: no alias left
/// behind let a write reach a shared object's inode.
fn assert_objects_intact(fixture: &BranchFixture) {
    let objects = ImmutableObjectStore::open(&fixture.objects).unwrap();
    let inventory = objects.inventory(1 << 20, u64::MAX).unwrap();
    assert!(!inventory.objects.is_empty());
    for reference in inventory.objects {
        objects.verify_stored(reference).unwrap();
    }
}

fn failed_checkpoint_alias_rename_poisons_until_readmission(failure: AliasRenameFailure) {
    let fixture = BranchFixture::new();
    let mut main = fixture.admit(fixture.main, DurabilityPolicy::SyncOnEveryWrite);
    write_schema_and_graph(&mut main);
    checkpoint(&mut main).unwrap();
    // A child branch shares the main branch's checkpoint objects; its view
    // must not change whatever happens to main's aliases (#2217).
    let child = branch_id(2);
    fixture.fork(&main, child, "child");
    let child_view = || {
        let branch = fixture.admit(child, DurabilityPolicy::SyncOnEveryWrite);
        let view = (
            branch.store().commit_epoch(),
            message_rows(&branch),
            branch.store().node_count_for_label(None),
        );
        drop(branch);
        view
    };
    let child_before = child_view();
    let object_bytes = || {
        let mut files = Vec::new();
        let mut pending = vec![fixture.objects.clone()];
        while let Some(directory) = pending.pop() {
            for entry in std::fs::read_dir(directory).unwrap() {
                let entry = entry.unwrap();
                if entry.file_type().unwrap().is_dir() {
                    pending.push(entry.path());
                } else {
                    files.push((entry.path(), std::fs::read(entry.path()).unwrap()));
                }
            }
        }
        files.sort();
        files
    };
    let objects_before = object_bytes();
    write_row(&mut main, "acknowledged");
    let head = *main.head();
    let epoch = main.store().commit_epoch();

    NEXT_ALIAS_RENAME_FAILURE.with(|slot| slot.set(Some(failure)));
    let error = checkpoint(&mut main).unwrap_err();
    assert_eq!(
        NEXT_ALIAS_RENAME_FAILURE.with(|slot| slot.take()),
        None,
        "{failure:?}: the checkpoint did not reach an alias rename"
    );
    let expected = match failure {
        AliasRenameFailure::BeforeRename => "injected alias rename failure",
        AliasRenameFailure::AfterRename => "injected alias rename reply loss",
    };
    assert!(error.to_string().contains(expected), "{failure:?}: {error}");
    // Not fenced: the existing branch rule poisons the whole handle, so it
    // serves no read that could open an unbound alias, and no write.
    assert_eq!(main.store().writes_fenced(), None);
    assert!(main.store().ensure_usable().is_err());
    let (store, catalog) = main.store_and_catalog_mut();
    assert!(store
        .create_node(catalog, "Blocked", BTreeMap::new())
        .is_err());
    assert_eq!(*main.head(), head);
    assert!(alias_candidates(&fixture.project).is_empty(), "{failure:?}");
    assert_objects_intact(&fixture);
    // Every object that existed before the failure still has its bytes, and
    // the branch sharing them reads exactly what it read before.
    let objects_after = object_bytes();
    for (path, bytes) in &objects_before {
        let after = objects_after.iter().find(|(found, _)| found == path);
        assert_eq!(
            after.map(|(_, after)| after),
            Some(bytes),
            "{failure:?}: {}",
            path.display()
        );
    }
    assert_eq!(child_view(), child_before, "{failure:?}");
    drop(main);

    // Readmission recovers the head's root, then retries the checkpoint.
    let mut main = fixture.admit(fixture.main, DurabilityPolicy::SyncOnEveryWrite);
    assert_eq!(main.store().writes_fenced(), None);
    assert_eq!(main.store().commit_epoch(), epoch);
    assert_eq!(message_rows(&main), 2);
    checkpoint(&mut main).unwrap();
    write_row(&mut main, "after-retry");
    checkpoint(&mut main).unwrap();
    assert!(alias_candidates(&fixture.project).is_empty(), "{failure:?}");
    assert_objects_intact(&fixture);
    drop(main);
    let main = fixture.admit(fixture.main, DurabilityPolicy::SyncOnEveryWrite);
    assert_eq!(message_rows(&main), 3);
    assert_eq!(main.store().node_count_for_label(None), 3);
    drop(main);
    assert_objects_intact(&fixture);
    assert_eq!(child_view(), child_before, "{failure:?}");
}

#[test]
fn branch_checkpoint_alias_rename_refused_before_rename_poisons_until_readmission() {
    failed_checkpoint_alias_rename_poisons_until_readmission(AliasRenameFailure::BeforeRename);
}

#[test]
fn branch_checkpoint_alias_rename_reply_lost_after_rename_poisons_until_readmission() {
    failed_checkpoint_alias_rename_poisons_until_readmission(AliasRenameFailure::AfterRename);
}
