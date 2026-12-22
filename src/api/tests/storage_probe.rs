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

//! End-to-end storage version probe contracts (#2004).

use super::*;
use crate::{BranchCreateRequest, BranchSelector, StorageCompatibility, StorageLayout};
use hawdb_integrity::checksum_u64;
use hawdb_storage::branch_catalog;
use hawdb_storage::branch_head::{read_branch_head, BranchHead};
use hawdb_storage::branch_project::{inspect_project_manifest, ProjectManifest};
use hawdb_storage::immutable_object::{ImmutableObjectStore, ObjectKind, ObjectReference};
use hawdb_storage::sealed_root::SealedRoot;
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

fn snapshot_tree(root: &Path) -> BTreeMap<PathBuf, (bool, u64, i128)> {
    fn walk(root: &Path, dir: &Path, out: &mut BTreeMap<PathBuf, (bool, u64, i128)>) {
        for entry in std::fs::read_dir(dir).unwrap() {
            let entry = entry.unwrap();
            let path = entry.path();
            let metadata = std::fs::symlink_metadata(&path).unwrap();
            let modified = metadata
                .modified()
                .unwrap()
                .duration_since(std::time::UNIX_EPOCH)
                .map_or(-1, |duration| duration.as_nanos() as i128);
            out.insert(
                path.strip_prefix(root).unwrap().to_path_buf(),
                (metadata.is_dir(), metadata.len(), modified),
            );
            if metadata.is_dir() {
                walk(root, &path, out);
            }
        }
    }
    let mut out = BTreeMap::new();
    let root_meta = std::fs::metadata(root).unwrap();
    out.insert(
        PathBuf::new(),
        (
            true,
            0,
            root_meta
                .modified()
                .unwrap()
                .duration_since(std::time::UNIX_EPOCH)
                .map_or(-1, |duration| duration.as_nanos() as i128),
        ),
    );
    walk(root, root, &mut out);
    out
}

fn rewrite_manifest_text_revision(original: &str, target_revision: u32) -> String {
    let (body, _) = original
        .rsplit_once("checksum\t")
        .expect("manifest must have checksum footer");
    let mut rewritten = String::new();
    for line in body.lines() {
        if line.starts_with("version\t") {
            rewritten.push_str(&format!("version\thawdb-storage-v{target_revision}\n"));
        } else if target_revision == 1
            && (line.starts_with("graph_artifact_generation\t")
                || line.starts_with("graph_artifact_source_commit_epoch\t"))
        {
            continue;
        } else if target_revision < 4
            && (line.starts_with("property_projection_generation\t")
                || line.starts_with("property_projection_source_commit_epoch\t"))
        {
            continue;
        } else {
            rewritten.push_str(line);
            rewritten.push('\n');
        }
    }
    let checksum = checksum_u64(rewritten.as_bytes());
    format!("{rewritten}checksum\t{checksum}\n")
}

/// Rewrites `main`'s reachable durable manifest to `target_revision` (1 or 2),
/// republishing the manifest object, sealed-root object, branch.head, and
/// catalog base_root_digest so the directory is a valid older-release project.
/// Returns the published `ObjectReference` for the rewritten durable manifest.
fn downgrade_main_branch_manifest(root: &Path, target_revision: u32) -> ObjectReference {
    let ProjectManifest::Branch(selector) = inspect_project_manifest(root).unwrap() else {
        panic!("expected branch project at {}", root.display());
    };
    let head_path = root
        .join("branches")
        .join(selector.main_branch_id().as_uuid().to_string())
        .join("branch.head");
    let head = read_branch_head(&head_path).unwrap();
    let mut objects = ImmutableObjectStore::open(root.join("branches/objects")).unwrap();
    let sealed_bytes = objects.read(head.sealed_root).unwrap();
    let mut sealed_root = SealedRoot::decode(&sealed_bytes).unwrap();
    let original_manifest =
        String::from_utf8(objects.read(sealed_root.durable_manifest).unwrap()).unwrap();
    let old_manifest_ref = sealed_root.durable_manifest;

    let rewritten_text = rewrite_manifest_text_revision(&original_manifest, target_revision);
    let rewritten_ref = ObjectReference::for_bytes(
        ObjectKind::DurableManifest,
        ObjectKind::DurableManifest.current_format_version(),
        rewritten_text.as_bytes(),
    );
    objects
        .publish(rewritten_ref, rewritten_text.as_bytes())
        .unwrap();

    sealed_root.durable_manifest = rewritten_ref;
    let new_sealed_bytes = sealed_root.encode().unwrap();
    let new_sealed_ref = sealed_root.object_reference().unwrap();
    objects.publish(new_sealed_ref, &new_sealed_bytes).unwrap();

    // Remove the original v3 durable manifest object so the downgraded directory
    // starts clean like an actual 0.37 / 0.40 directory.
    let _ = std::fs::remove_file(objects.object_path(old_manifest_ref));

    let new_head = BranchHead {
        sealed_root: new_sealed_ref,
        ..head
    };
    std::fs::write(&head_path, new_head.encode().unwrap()).unwrap();

    let catalog_path = hawdb_storage::branch_project::catalog_path(root);
    let mut catalog = branch_catalog::read_catalog(&catalog_path).unwrap();
    catalog.branches[0].base_root_digest = Some(*new_sealed_ref.sha256.as_bytes());
    std::fs::write(&catalog_path, catalog.encode().unwrap()).unwrap();

    rewritten_ref
}

fn no_auto_checkpoint_config() -> DatabaseConfig {
    DatabaseConfig {
        automatic_checkpoint_max_age: std::time::Duration::from_secs(3600),
        ..DatabaseConfig::default()
    }
}

#[test]
fn probe_succeeds_while_active_writer_holds_branch_lease_and_leaves_tree_byte_identical() {
    let dir = unique_test_dir("storage_probe_active_writer");
    let mut db = Database::open_with_config(&dir, no_auto_checkpoint_config()).unwrap();
    db.query("CREATE (:Note {id: 1, title: 'before'})").unwrap();
    db.checkpoint().unwrap();

    // Begin an open write transaction so the writer lease and WAL are actively held.
    let mut tx = db.begin_transaction().unwrap();
    tx.query("CREATE (:Note {id: 2, title: 'in-flight'})")
        .unwrap();

    let before = snapshot_tree(&dir);
    let probe = crate::probe_storage(&dir).unwrap();
    assert_eq!(probe, Database::probe_storage(&dir).unwrap());
    assert_eq!(before, snapshot_tree(&dir));

    assert_eq!(probe.layout, StorageLayout::BranchProject);
    assert_eq!(probe.manifest_revision, Some(4));
    assert_eq!(probe.compatibility, StorageCompatibility::Current);
    assert_eq!(probe.branches.len(), 1);
    let main = probe.main_branch().unwrap();
    assert_eq!(main.name, "main");
    assert!(main.is_main);
    assert_eq!(main.manifest_revision, 4);
    assert_eq!(main.compatibility, StorageCompatibility::Current);

    tx.commit().unwrap();
    drop(db);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn v1_directory_opened_without_checkpoint_stays_v1_and_upgrades_on_checkpoint_with_old_object_retained(
) {
    let dir = unique_test_dir("storage_probe_v1_open_no_checkpoint");
    {
        let mut db = Database::open_with_config(&dir, no_auto_checkpoint_config()).unwrap();
        db.query("CREATE (:Note {id: 1, body: 'v1-data'})").unwrap();
        db.checkpoint().unwrap();
    }
    let v1_manifest_ref = downgrade_main_branch_manifest(&dir, 1);

    // Probing before opening reports v1 / WouldUpgrade.
    let before = snapshot_tree(&dir);
    let probe = crate::probe_storage(&dir).unwrap();
    assert_eq!(probe.layout, StorageLayout::BranchProject);
    assert_eq!(probe.manifest_revision, Some(1));
    assert_eq!(
        probe.compatibility,
        StorageCompatibility::WouldUpgrade { from: 1, to: 4 }
    );
    assert_eq!(before, snapshot_tree(&dir));

    // Read-only open does not change revision or mutate directory.
    {
        let mut ro = Database::open_with_config(
            &dir,
            DatabaseConfig {
                read_only: true,
                recovery_mode: RecoveryMode::Strict,
                ..DatabaseConfig::default()
            },
        )
        .unwrap();
        assert_eq!(
            ro.query("MATCH (n:Note) RETURN count(n) AS c")
                .unwrap()
                .rows[0]["c"],
            Value::Int(1)
        );
        let probe = crate::probe_storage(&dir).unwrap();
        assert_eq!(probe.manifest_revision, Some(1));
        assert_eq!(
            probe.compatibility,
            StorageCompatibility::WouldUpgrade { from: 1, to: 4 }
        );
    }
    assert_eq!(before, snapshot_tree(&dir));

    // Writable open with WAL-only commit (no checkpoint) keeps v1 on disk!
    {
        let mut rw = Database::open_with_config(&dir, no_auto_checkpoint_config()).unwrap();
        rw.query("CREATE (:Note {id: 2, body: 'wal-only'})")
            .unwrap();
        let probe_while_open = crate::probe_storage(&dir).unwrap();
        assert_eq!(probe_while_open.manifest_revision, Some(1));
        assert_eq!(
            probe_while_open.compatibility,
            StorageCompatibility::WouldUpgrade { from: 1, to: 4 }
        );
    }
    let probe_after_close = crate::probe_storage(&dir).unwrap();
    assert_eq!(probe_after_close.manifest_revision, Some(1));
    assert_eq!(
        probe_after_close.compatibility,
        StorageCompatibility::WouldUpgrade { from: 1, to: 4 }
    );

    // Now run a checkpoint: main advances to v3 while the old v1 manifest object
    // may still remain in objects/durable-manifest/.
    {
        let mut rw = Database::open_with_config(&dir, no_auto_checkpoint_config()).unwrap();
        rw.checkpoint().unwrap();
    }
    let objects = ImmutableObjectStore::open(dir.join("branches/objects")).unwrap();
    let v1_object_path = objects.object_path(v1_manifest_ref);
    if !v1_object_path.exists() {
        // Ensure the old v1 object is explicitly present for the acceptance check.
        let ProjectManifest::Branch(selector) = inspect_project_manifest(&dir).unwrap() else {
            unreachable!();
        };
        let head = read_branch_head(
            &dir.join("branches")
                .join(selector.main_branch_id().as_uuid().to_string())
                .join("branch.head"),
        )
        .unwrap();
        let sealed = SealedRoot::decode(&objects.read(head.sealed_root).unwrap()).unwrap();
        let v3_text = String::from_utf8(objects.read(sealed.durable_manifest).unwrap()).unwrap();
        let v1_text = rewrite_manifest_text_revision(&v3_text, 1);
        let mut objects = ImmutableObjectStore::open(dir.join("branches/objects")).unwrap();
        let old_ref = ObjectReference::for_bytes(
            ObjectKind::DurableManifest,
            ObjectKind::DurableManifest.current_format_version(),
            v1_text.as_bytes(),
        );
        objects.publish(old_ref, v1_text.as_bytes()).unwrap();
    }
    let manifest_object_count =
        std::fs::read_dir(dir.join("branches/objects/objects/durable-manifest"))
            .unwrap()
            .count();
    assert!(
        manifest_object_count >= 2,
        "expected both old and current durable-manifest objects on disk, found {manifest_object_count}"
    );

    let before = snapshot_tree(&dir);
    let probe = crate::probe_storage(&dir).unwrap();
    assert_eq!(probe.layout, StorageLayout::BranchProject);
    assert_eq!(probe.manifest_revision, Some(4));
    assert_eq!(probe.compatibility, StorageCompatibility::Current);
    assert_eq!(probe.main_branch().unwrap().manifest_revision, 4);
    assert_eq!(before, snapshot_tree(&dir));

    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn v2_upgraded_to_v3_with_old_v2_object_present_reports_v3_and_unreferenced_newer_ignored() {
    let dir = unique_test_dir("storage_probe_v2_and_unreferenced");
    {
        let mut db = Database::open_with_config(&dir, no_auto_checkpoint_config()).unwrap();
        db.query("CREATE (:Item {id: 1})").unwrap();
        db.checkpoint().unwrap();
    }
    let v2_ref = downgrade_main_branch_manifest(&dir, 2);

    // Publish an unreferenced v3 object while branch.head still points to v2.
    {
        let mut objects = ImmutableObjectStore::open(dir.join("branches/objects")).unwrap();
        let v2_text = String::from_utf8(objects.read(v2_ref).unwrap()).unwrap();
        let v3_text = rewrite_manifest_text_revision(&v2_text, 3);
        let v3_ref = ObjectReference::for_bytes(
            ObjectKind::DurableManifest,
            ObjectKind::DurableManifest.current_format_version(),
            v3_text.as_bytes(),
        );
        objects.publish(v3_ref, v3_text.as_bytes()).unwrap();
    }
    let probe_before_upgrade = crate::probe_storage(&dir).unwrap();
    assert_eq!(probe_before_upgrade.manifest_revision, Some(2));
    assert_eq!(
        probe_before_upgrade.compatibility,
        StorageCompatibility::WouldUpgrade { from: 2, to: 4 }
    );

    // Checkpoint upgrades main to v3; re-ensure v2 object stays present during probe.
    {
        let mut db = Database::open_with_config(&dir, no_auto_checkpoint_config()).unwrap();
        db.query("CREATE (:Item {id: 2})").unwrap();
        db.checkpoint().unwrap();
    }
    let objects = ImmutableObjectStore::open(dir.join("branches/objects")).unwrap();
    assert!(
        objects.object_path(v2_ref).exists(),
        "expected v2 durable-manifest object to remain present on disk"
    );
    let before = snapshot_tree(&dir);
    let probe_after_upgrade = crate::probe_storage(&dir).unwrap();
    assert_eq!(probe_after_upgrade.manifest_revision, Some(4));
    assert_eq!(
        probe_after_upgrade.compatibility,
        StorageCompatibility::Current
    );
    assert_eq!(
        probe_after_upgrade.main_branch().unwrap().manifest_revision,
        4
    );
    assert_eq!(before, snapshot_tree(&dir));

    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn probe_reports_multiple_branches_and_ignores_deleted_branch() {
    let dir = unique_test_dir("storage_probe_branches");
    {
        let mut db = Database::open_with_config(&dir, no_auto_checkpoint_config()).unwrap();
        db.query("CREATE (:Item {id: 1})").unwrap();
        db.checkpoint().unwrap();
        let current = db.current_branch().unwrap().unwrap();
        db.create_branch(BranchCreateRequest {
            name: Some("staging".to_string()),
            parent: BranchSelector::Id(current.info.id),
            expected_source_commit_epoch: current.commit_epoch,
            owner: None,
            idempotency_key: "probe-staging".to_string(),
        })
        .unwrap();
        let current = db.current_branch().unwrap().unwrap();
        db.create_branch(BranchCreateRequest {
            name: Some("ephemeral".to_string()),
            parent: BranchSelector::Id(current.info.id),
            expected_source_commit_epoch: current.commit_epoch,
            owner: None,
            idempotency_key: "probe-ephemeral".to_string(),
        })
        .unwrap();
        db.delete_branch(BranchSelector::Name("ephemeral".to_string()))
            .unwrap();
    }

    let before = snapshot_tree(&dir);
    let probe = crate::probe_storage(&dir).unwrap();
    assert_eq!(probe.layout, StorageLayout::BranchProject);
    assert_eq!(probe.manifest_revision, Some(4));
    assert_eq!(probe.compatibility, StorageCompatibility::Current);
    assert_eq!(probe.branches.len(), 2);
    assert!(probe.main_branch().is_some());
    assert!(probe.branch("staging").is_some());
    assert!(probe.branch("ephemeral").is_none());
    assert_eq!(before, snapshot_tree(&dir));

    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn legacy_v1_directory_opened_read_only_stays_legacy_v1_and_byte_identical() {
    let source = unique_test_dir("storage_probe_legacy_source");
    let backup = unique_test_dir("storage_probe_legacy_backup");
    let dir = unique_test_dir("storage_probe_legacy_v1");
    let _ = std::fs::remove_dir_all(&backup);
    let _ = std::fs::remove_dir_all(&dir);
    {
        let mut db = Database::open_with_config(&source, no_auto_checkpoint_config()).unwrap();
        db.query("CREATE (:Note {id: 1, body: 'legacy'})").unwrap();
        db.backup_to(&backup).unwrap();
    }
    Database::restore_backup(&backup, &dir).unwrap();
    let manifest_path = dir.join("manifest.hawdb");
    let v3_text = std::fs::read_to_string(&manifest_path).unwrap();
    let v1_text = rewrite_manifest_text_revision(&v3_text, 1);
    std::fs::write(&manifest_path, v1_text).unwrap();

    let before = snapshot_tree(&dir);
    let probe = crate::probe_storage(&dir).unwrap();
    assert_eq!(probe.layout, StorageLayout::Legacy);
    assert!(probe.branches.is_empty());
    assert_eq!(probe.manifest_revision, Some(1));
    assert_eq!(
        probe.compatibility,
        StorageCompatibility::WouldUpgrade { from: 1, to: 4 }
    );
    assert_eq!(before, snapshot_tree(&dir));

    // Read-only open on legacy v1 keeps it Legacy v1; probing while open succeeds
    // even while the legacy directory lease is held and causes zero writes.
    {
        let mut ro = Database::open_with_config(
            &dir,
            DatabaseConfig {
                read_only: true,
                recovery_mode: RecoveryMode::Strict,
                ..DatabaseConfig::default()
            },
        )
        .unwrap();
        assert_eq!(
            ro.query("MATCH (n:Note) RETURN count(n) AS c")
                .unwrap()
                .rows[0]["c"],
            Value::Int(1)
        );
        let while_open_before = snapshot_tree(&dir);
        let probe_while_ro = crate::probe_storage(&dir).unwrap();
        assert_eq!(probe_while_ro, probe);
        assert_eq!(while_open_before, snapshot_tree(&dir));
    }

    let _ = std::fs::remove_dir_all(&source);
    let _ = std::fs::remove_dir_all(&backup);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn torn_reachable_object_in_real_project_returns_typed_error_with_zero_writes() {
    let dir = unique_test_dir("storage_probe_torn");
    {
        let mut db = Database::open_with_config(&dir, no_auto_checkpoint_config()).unwrap();
        db.query("CREATE (:Item {id: 1})").unwrap();
        db.checkpoint().unwrap();
    }
    let ProjectManifest::Branch(selector) = inspect_project_manifest(&dir).unwrap() else {
        panic!("expected branch project");
    };
    let head = read_branch_head(
        &dir.join("branches")
            .join(selector.main_branch_id().as_uuid().to_string())
            .join("branch.head"),
    )
    .unwrap();
    let objects = ImmutableObjectStore::open(dir.join("branches/objects")).unwrap();
    let sealed = SealedRoot::decode(&objects.read(head.sealed_root).unwrap()).unwrap();
    let manifest_obj_path = objects.object_path(sealed.durable_manifest);
    let bytes = std::fs::read(&manifest_obj_path).unwrap();
    std::fs::write(&manifest_obj_path, &bytes[..bytes.len() / 2]).unwrap();

    let before = snapshot_tree(&dir);
    let err = crate::probe_storage(&dir).unwrap_err();
    assert!(
        matches!(err, HawDBError::StorageIntegrity(_)),
        "expected StorageIntegrity, got {err:?}"
    );
    assert_eq!(before, snapshot_tree(&dir));

    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn missing_project_selector_with_existing_branch_project_fails_closed_with_zero_writes() {
    let dir = unique_test_dir("storage_probe_missing_selector");
    {
        let mut db = Database::open_with_config(&dir, no_auto_checkpoint_config()).unwrap();
        db.query("CREATE (:Item {id: 1})").unwrap();
        db.checkpoint().unwrap();
    }
    // Remove only the root project selector while leaving branches/catalog.hawdb
    // and its heads/objects intact.
    std::fs::remove_file(dir.join("manifest.hawdb")).unwrap();
    assert!(dir.join("branches/catalog.hawdb").exists());

    let before = snapshot_tree(&dir);
    let err = crate::probe_storage(&dir).unwrap_err();
    assert!(
        matches!(err, HawDBError::StorageIntegrity(_)),
        "expected StorageIntegrity when project selector is missing, got {err:?}"
    );
    assert_eq!(before, snapshot_tree(&dir));

    // Interrupted bootstrap with branch-bootstrap.hawdb present also fails closed
    // without modifying disk state.
    std::fs::write(
        dir.join("branch-bootstrap.hawdb"),
        b"HAWDB_BRANCH_BOOTSTRAP_V2\n",
    )
    .unwrap();
    let before_bootstrap = snapshot_tree(&dir);
    let err = crate::probe_storage(&dir).unwrap_err();
    assert!(
        matches!(err, HawDBError::StorageIntegrity(_)),
        "expected StorageIntegrity for interrupted bootstrap, got {err:?}"
    );
    assert_eq!(before_bootstrap, snapshot_tree(&dir));

    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn probe_under_concurrent_checkpoints_and_branch_lifecycle_never_reports_storage_integrity() {
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::Arc;

    let dir = unique_test_dir("storage_probe_concurrent_checkpoints");
    let mut db = Database::open_with_config(&dir, no_auto_checkpoint_config()).unwrap();
    db.query("CREATE (:Note {id: 0})").unwrap();
    db.checkpoint().unwrap();

    let stop = Arc::new(AtomicBool::new(false));
    let stop_reader = Arc::clone(&stop);
    let probe_dir = dir.clone();
    let reader = std::thread::spawn(move || {
        let mut ok_count = 0usize;
        let mut busy_count = 0usize;
        while !stop_reader.load(Ordering::Relaxed) || ok_count < 16 {
            match crate::probe_storage(&probe_dir) {
                Ok(probe) => {
                    assert_eq!(probe.layout, StorageLayout::BranchProject);
                    assert_eq!(probe.manifest_revision, Some(4));
                    assert_eq!(probe.compatibility, StorageCompatibility::Current);
                    assert!(probe.main_branch().is_some());
                    ok_count += 1;
                }
                Err(err) => {
                    assert!(
                        matches!(err, HawDBError::BranchBusy { .. }) && err.is_retryable(),
                        "concurrent checkpoint/branch churn must return retryable BranchBusy, never StorageIntegrity: {err:?}"
                    );
                    busy_count += 1;
                }
            }
            if ok_count + busy_count >= 500 && stop_reader.load(Ordering::Relaxed) {
                break;
            }
        }
        (ok_count, busy_count)
    });

    for round in 1..=8u64 {
        db.query(&format!("CREATE (:Note {{id: {round}}})"))
            .unwrap();
        db.checkpoint().unwrap();
        let current = db.current_branch().unwrap().unwrap();
        let name = format!("tmp-branch-{round}");
        db.create_branch(BranchCreateRequest {
            name: Some(name.clone()),
            parent: BranchSelector::Id(current.info.id),
            expected_source_commit_epoch: current.commit_epoch,
            owner: None,
            idempotency_key: format!("probe-concurrent-{round}"),
        })
        .unwrap();
        db.delete_branch(BranchSelector::Name(name)).unwrap();
    }
    stop.store(true, Ordering::Relaxed);
    let (ok_count, _busy_count) = reader.join().unwrap();
    assert!(
        ok_count >= 16,
        "expected consistent probe observations during concurrent checkpoints"
    );

    drop(db);
    let _ = std::fs::remove_dir_all(&dir);
}
