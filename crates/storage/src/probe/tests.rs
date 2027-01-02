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
use crate::branch_catalog::{
    BranchId, BranchName, BranchRecord, BranchState, Catalog, CreateOutcome,
};
use crate::branch_head::{ActiveWalIdentity, BranchHead};
use crate::branch_project::ProjectSelector;
use crate::durable_manifest::DurableManifest;
use crate::immutable_object::{ImmutableObjectStore, ObjectKind, ObjectReference};
use crate::sealed_root::{CheckpointArtifactBinding, SealedRoot};
use hawdb_core::Uuid;
use hawdb_integrity::{checksum_u64, sha256};
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

static NEXT_DIR: AtomicU64 = AtomicU64::new(1);

struct TestDir(PathBuf);

impl TestDir {
    fn new(label: &str) -> Self {
        let path = std::env::temp_dir().join(format!(
            "hawdb-storage-probe-{label}-{}-{}",
            std::process::id(),
            NEXT_DIR.fetch_add(1, Ordering::Relaxed)
        ));
        let _ = std::fs::remove_dir_all(&path);
        std::fs::create_dir_all(&path).unwrap();
        Self(path)
    }

    fn path(&self) -> &Path {
        &self.0
    }
}

impl Drop for TestDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

/// Recursive file list with file/dir flag, byte length, and mtime in nanoseconds.
fn directory_snapshot(root: &Path) -> BTreeMap<PathBuf, (bool, u64, i128)> {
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

fn manifest_text_for_revision(revision: u32) -> String {
    match revision {
        1 => {
            // Strip v2/v3-only graph_artifact_* fields from the encoded initial manifest.
            let encoded = DurableManifest::initial_generation().encode();
            let (body, _) = encoded.rsplit_once("checksum\t").unwrap();
            let mut rewritten = String::new();
            for line in body.lines() {
                if line.starts_with("version\t") {
                    rewritten.push_str("version\thawdb-storage-v1\n");
                } else if line.starts_with("graph_artifact_generation\t")
                    || line.starts_with("graph_artifact_source_commit_epoch\t")
                    || line.starts_with("property_projection_generation\t")
                    || line.starts_with("property_projection_source_commit_epoch\t")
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
        2 => {
            let encoded = DurableManifest::initial_generation().encode();
            let (body, _) = encoded.rsplit_once("checksum\t").unwrap();
            let mut rewritten = String::new();
            for line in body.lines() {
                if line.starts_with("version\t") {
                    rewritten.push_str("version\thawdb-storage-v2\n");
                } else if line.starts_with("property_projection_generation\t")
                    || line.starts_with("property_projection_source_commit_epoch\t")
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
        3 => {
            let encoded = DurableManifest::initial_generation().encode();
            let (body, _) = encoded.rsplit_once("checksum\t").unwrap();
            let mut rewritten = String::new();
            for line in body.lines() {
                if line.starts_with("version\t") {
                    rewritten.push_str("version\thawdb-storage-v3\n");
                } else if line.starts_with("property_projection_generation\t")
                    || line.starts_with("property_projection_source_commit_epoch\t")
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
        4 => DurableManifest::initial_generation().encode(),
        other => {
            // Intact future/older envelope with an unknown future field to ensure
            // probing classifies it as Unsupported without failing on new fields.
            let body = format!(
                "HAWDB_MANIFEST_V1\nversion\thawdb-storage-v{other}\nfuture_feature_flag\tenabled\n"
            );
            let checksum = checksum_u64(body.as_bytes());
            format!("{body}checksum\t{checksum}\n")
        }
    }
}

fn publish_sealed_root_for_manifest(
    objects: &mut ImmutableObjectStore,
    manifest_bytes: &[u8],
) -> (ObjectReference, ObjectReference) {
    publish_sealed_root_for_manifest_at_epoch(objects, manifest_bytes, 1)
}

fn publish_sealed_root_for_manifest_at_epoch(
    objects: &mut ImmutableObjectStore,
    manifest_bytes: &[u8],
    epoch: u64,
) -> (ObjectReference, ObjectReference) {
    let manifest_ref = ObjectReference::for_bytes(
        ObjectKind::DurableManifest,
        ObjectKind::DurableManifest.current_format_version(),
        manifest_bytes,
    );
    objects.publish(manifest_ref, manifest_bytes).unwrap();

    let dummy_checkpoint = b"probe-checkpoint-placeholder";
    let checkpoint_ref = ObjectReference::for_bytes(
        ObjectKind::Checkpoint,
        ObjectKind::Checkpoint.current_format_version(),
        dummy_checkpoint,
    );
    objects.publish(checkpoint_ref, dummy_checkpoint).unwrap();

    let sealed_root = SealedRoot {
        checkpoint_epoch: epoch,
        commit_epoch: epoch,
        wal_replay_start_lsn: epoch,
        durable_manifest: manifest_ref,
        checkpoint_references: vec![checkpoint_ref],
        checkpoint_bindings: vec![CheckpointArtifactBinding {
            relative_path: format!("checkpoint.{epoch}.hawdb"),
            reference: checkpoint_ref,
        }],
        sealed_wals: Vec::new(),
    };
    let encoded_root = sealed_root.encode().unwrap();
    let root_ref = sealed_root.object_reference().unwrap();
    objects.publish(root_ref, &encoded_root).unwrap();
    (root_ref, manifest_ref)
}

struct SyntheticProject {
    dir: TestDir,
    project_id: BranchId,
    main_id: BranchId,
    main_root: ObjectReference,
    main_manifest: ObjectReference,
}

fn write_synthetic_branch_project(label: &str, main_revision: u32) -> SyntheticProject {
    let dir = TestDir::new(label);
    let project_id =
        BranchId::new(Uuid::from_u128(0x1000_0000_0000_0000_0000_0000_0000_0001)).unwrap();
    let main_id =
        BranchId::new(Uuid::from_u128(0x2000_0000_0000_0000_0000_0000_0000_0002)).unwrap();
    let selector = ProjectSelector::new(project_id, main_id).unwrap();

    let mut objects = ImmutableObjectStore::open(dir.path().join("branches/objects")).unwrap();
    let manifest_text = manifest_text_for_revision(main_revision);
    let (main_root, main_manifest) =
        publish_sealed_root_for_manifest(&mut objects, manifest_text.as_bytes());

    let mut catalog = Catalog::bootstrap(project_id, main_id).unwrap();
    catalog.branches[0].base_root_digest = Some(*main_root.sha256.as_bytes());

    let branches_dir = dir.path().join("branches");
    std::fs::create_dir_all(&branches_dir).unwrap();
    std::fs::write(
        branches_dir.join("catalog.hawdb"),
        catalog.encode().unwrap(),
    )
    .unwrap();

    let main_dir = branches_dir.join(main_id.as_uuid().to_string());
    std::fs::create_dir_all(&main_dir).unwrap();
    let head = BranchHead {
        project_id: project_id.as_uuid().into_bytes(),
        branch_id: main_id.as_uuid().into_bytes(),
        physical_generation: 1,
        sealed_root: main_root,
        logical_commit_epoch: 1,
        active_wal: ActiveWalIdentity {
            generation: 1,
            replay_start_lsn: 1,
            byte_length: 0,
            sha256: sha256(&[]),
        },
    };
    std::fs::write(main_dir.join("branch.head"), head.encode().unwrap()).unwrap();
    std::fs::write(dir.path().join("manifest.hawdb"), selector.encode()).unwrap();

    SyntheticProject {
        dir,
        project_id,
        main_id,
        main_root,
        main_manifest,
    }
}

#[test]
fn missing_path_and_empty_directory_report_missing_without_creating_files() {
    let dir = TestDir::new("missing");
    let absent = dir.path().join("does-not-exist");

    let probe = probe_storage(&absent).unwrap();
    assert_eq!(probe.layout, StorageLayout::Missing);
    assert!(probe.branches.is_empty());
    assert_eq!(probe.manifest_revision, None);
    assert_eq!(probe.compatibility, StorageCompatibility::Current);
    assert!(
        !absent.exists(),
        "probe must never create a missing directory"
    );

    let empty = dir.path().join("empty");
    std::fs::create_dir_all(&empty).unwrap();
    let before = directory_snapshot(&empty);
    let probe = probe_storage(&empty).unwrap();
    assert_eq!(probe.layout, StorageLayout::Missing);
    assert!(probe.branches.is_empty());
    assert_eq!(probe.manifest_revision, None);
    assert_eq!(probe.compatibility, StorageCompatibility::Current);
    assert_eq!(before, directory_snapshot(&empty));
}

#[test]
fn non_directory_and_empty_path_return_typed_integrity_error() {
    let dir = TestDir::new("non-dir");
    let file_path = dir.path().join("plain-file");
    std::fs::write(&file_path, b"not a database").unwrap();
    let before = directory_snapshot(dir.path());

    assert!(matches!(
        probe_storage(&file_path),
        Err(HawDBError::StorageIntegrity(_))
    ));
    assert!(matches!(
        probe_storage(""),
        Err(HawDBError::StorageIntegrity(_))
    ));
    assert_eq!(before, directory_snapshot(dir.path()));
}

#[test]
fn legacy_layout_classifies_v0_v1_v2_v3_and_future_v4_without_mutating() {
    let cases = [
        (
            0u32,
            StorageCompatibility::Unsupported {
                found: 0,
                supported: 4,
            },
        ),
        (1, StorageCompatibility::WouldUpgrade { from: 1, to: 4 }),
        (2, StorageCompatibility::WouldUpgrade { from: 2, to: 4 }),
        (3, StorageCompatibility::WouldUpgrade { from: 3, to: 4 }),
        (4, StorageCompatibility::Current),
        (
            5,
            StorageCompatibility::Unsupported {
                found: 5,
                supported: 4,
            },
        ),
        (
            99,
            StorageCompatibility::Unsupported {
                found: 99,
                supported: 4,
            },
        ),
    ];
    for (revision, expected_compat) in cases {
        let dir = TestDir::new(&format!("legacy-v{revision}"));
        std::fs::write(
            dir.path().join("manifest.hawdb"),
            manifest_text_for_revision(revision),
        )
        .unwrap();
        let before = directory_snapshot(dir.path());

        let probe = probe_storage(dir.path()).unwrap();
        assert_eq!(probe.layout, StorageLayout::Legacy);
        assert!(probe.branches.is_empty());
        assert_eq!(probe.manifest_revision, Some(revision));
        assert_eq!(probe.compatibility, expected_compat);
        assert_eq!(before, directory_snapshot(dir.path()));
    }
}

#[test]
fn branch_project_classifies_revisions_and_ignores_unreferenced_manifests() {
    let project = write_synthetic_branch_project("unreferenced-newer", 1);

    // Leave unreferenced v2, v3, v4, and v5 durable-manifest objects in objects/durable-manifest/.
    let mut objects =
        ImmutableObjectStore::open(project.dir.path().join("branches/objects")).unwrap();
    for unreferenced_rev in [2u32, 3, 4, 5] {
        let text = manifest_text_for_revision(unreferenced_rev);
        let reference = ObjectReference::for_bytes(
            ObjectKind::DurableManifest,
            ObjectKind::DurableManifest.current_format_version(),
            text.as_bytes(),
        );
        objects.publish(reference, text.as_bytes()).unwrap();
    }
    let before = directory_snapshot(project.dir.path());

    let probe = probe_storage(project.dir.path()).unwrap();
    assert_eq!(probe.layout, StorageLayout::BranchProject);
    assert_eq!(probe.manifest_revision, Some(1));
    assert_eq!(
        probe.compatibility,
        StorageCompatibility::WouldUpgrade { from: 1, to: 4 }
    );
    assert_eq!(probe.branches.len(), 1);
    let main = probe.main_branch().unwrap();
    assert_eq!(main.id, project.main_id.as_uuid());
    assert_eq!(main.name, "main");
    assert!(main.is_main);
    assert_eq!(main.manifest_revision, 1);
    assert_eq!(
        main.compatibility,
        StorageCompatibility::WouldUpgrade { from: 1, to: 4 }
    );
    assert_eq!(before, directory_snapshot(project.dir.path()));

    // Counterpart: branch head points to v4 while older v1, v2, and v3 durable-manifest
    // objects remain on disk in objects/durable-manifest/.
    let current = write_synthetic_branch_project("unreferenced-older", 4);
    let mut objects =
        ImmutableObjectStore::open(current.dir.path().join("branches/objects")).unwrap();
    for older_rev in [1u32, 2, 3] {
        let text = manifest_text_for_revision(older_rev);
        let reference = ObjectReference::for_bytes(
            ObjectKind::DurableManifest,
            ObjectKind::DurableManifest.current_format_version(),
            text.as_bytes(),
        );
        objects.publish(reference, text.as_bytes()).unwrap();
    }
    let before = directory_snapshot(current.dir.path());
    let probe = probe_storage(current.dir.path()).unwrap();
    assert_eq!(probe.layout, StorageLayout::BranchProject);
    assert_eq!(probe.manifest_revision, Some(4));
    assert_eq!(probe.compatibility, StorageCompatibility::Current);
    assert_eq!(probe.main_branch().unwrap().manifest_revision, 4);
    assert_eq!(before, directory_snapshot(current.dir.path()));
}

#[test]
fn multi_branch_project_aggregates_ready_branches_and_skips_deleted_branches() {
    let project = write_synthetic_branch_project("multi-branch", 4);
    let child_id =
        BranchId::new(Uuid::from_u128(0x3000_0000_0000_0000_0000_0000_0000_0003)).unwrap();
    let deleted_id =
        BranchId::new(Uuid::from_u128(0x4000_0000_0000_0000_0000_0000_0000_0004)).unwrap();

    let mut objects =
        ImmutableObjectStore::open(project.dir.path().join("branches/objects")).unwrap();
    let v1_manifest = manifest_text_for_revision(1);
    let (child_root, _) = publish_sealed_root_for_manifest(&mut objects, v1_manifest.as_bytes());

    let mut catalog =
        branch_catalog::read_catalog(&branch_project::catalog_path(project.dir.path())).unwrap();
    catalog.revision += 2;
    catalog.branches.push(BranchRecord {
        id: child_id,
        name: BranchName::new("feature-v1").unwrap(),
        parent_id: Some(project.main_id),
        source_commit_epoch: 1,
        base_root_digest: Some(*child_root.sha256.as_bytes()),
        metadata_revision: 2,
        state: BranchState::Ready,
        owner: None,
        create_request_key: "req-child".to_string(),
        request_fingerprint: [1u8; 32],
        create_outcome: CreateOutcome::Succeeded,
    });
    // Deleted branch has no directory on disk (already reclaimed).
    catalog.branches.push(BranchRecord {
        id: deleted_id,
        name: BranchName::new("reclaimed-deleted").unwrap(),
        parent_id: Some(project.main_id),
        source_commit_epoch: 1,
        base_root_digest: Some(*project.main_root.sha256.as_bytes()),
        metadata_revision: 3,
        state: BranchState::Deleted,
        owner: None,
        create_request_key: "req-deleted".to_string(),
        request_fingerprint: [2u8; 32],
        create_outcome: CreateOutcome::Succeeded,
    });
    std::fs::write(
        branch_project::catalog_path(project.dir.path()),
        catalog.encode().unwrap(),
    )
    .unwrap();

    let child_dir = project
        .dir
        .path()
        .join("branches")
        .join(child_id.as_uuid().to_string());
    std::fs::create_dir_all(&child_dir).unwrap();
    let child_head = BranchHead {
        project_id: project.project_id.as_uuid().into_bytes(),
        branch_id: child_id.as_uuid().into_bytes(),
        physical_generation: 1,
        sealed_root: child_root,
        logical_commit_epoch: 1,
        active_wal: ActiveWalIdentity {
            generation: 1,
            replay_start_lsn: 1,
            byte_length: 0,
            sha256: sha256(&[]),
        },
    };
    std::fs::write(child_dir.join("branch.head"), child_head.encode().unwrap()).unwrap();

    let before = directory_snapshot(project.dir.path());
    let probe = probe_storage(project.dir.path()).unwrap();
    assert_eq!(probe.layout, StorageLayout::BranchProject);
    assert_eq!(probe.manifest_revision, Some(4));
    assert_eq!(
        probe.compatibility,
        StorageCompatibility::WouldUpgrade { from: 1, to: 4 }
    );
    assert_eq!(probe.branches.len(), 2);
    assert_eq!(probe.main_branch().unwrap().manifest_revision, 4);
    assert_eq!(
        probe.main_branch().unwrap().compatibility,
        StorageCompatibility::Current
    );
    let child = probe.branch("feature-v1").unwrap();
    assert_eq!(child.id, child_id.as_uuid());
    assert!(!child.is_main);
    assert_eq!(child.manifest_revision, 1);
    assert_eq!(
        child.compatibility,
        StorageCompatibility::WouldUpgrade { from: 1, to: 4 }
    );
    assert_eq!(probe.branch_by_id(child_id.as_uuid()), Some(child));
    assert!(probe.branch("reclaimed-deleted").is_none());
    assert_eq!(before, directory_snapshot(project.dir.path()));
}

#[test]
fn torn_corrupt_or_missing_reachable_objects_return_typed_error_without_writing() {
    // 1. Corrupt project selector.
    {
        let project = write_synthetic_branch_project("corrupt-selector", 3);
        std::fs::write(
            project.dir.path().join("manifest.hawdb"),
            b"HAWDB_BRANCH_PROJECT_V2\ntorn",
        )
        .unwrap();
        let before = directory_snapshot(project.dir.path());
        assert!(matches!(
            probe_storage(project.dir.path()),
            Err(HawDBError::StorageIntegrity(_))
        ));
        assert_eq!(before, directory_snapshot(project.dir.path()));
    }

    // 2. Missing branch catalog.
    {
        let project = write_synthetic_branch_project("missing-catalog", 3);
        std::fs::remove_file(branch_project::catalog_path(project.dir.path())).unwrap();
        let before = directory_snapshot(project.dir.path());
        assert!(matches!(
            probe_storage(project.dir.path()),
            Err(HawDBError::StorageIntegrity(_))
        ));
        assert_eq!(before, directory_snapshot(project.dir.path()));
    }

    // 3. Torn branch.head.
    {
        let project = write_synthetic_branch_project("torn-head", 3);
        let head_path = project
            .dir
            .path()
            .join("branches")
            .join(project.main_id.as_uuid().to_string())
            .join("branch.head");
        let bytes = std::fs::read(&head_path).unwrap();
        std::fs::write(&head_path, &bytes[..bytes.len() / 2]).unwrap();
        let before = directory_snapshot(project.dir.path());
        assert!(matches!(
            probe_storage(project.dir.path()),
            Err(HawDBError::StorageIntegrity(_))
        ));
        assert_eq!(before, directory_snapshot(project.dir.path()));
    }

    // 4. Missing sealed-root object.
    {
        let project = write_synthetic_branch_project("missing-sealed-root", 3);
        let objects = ImmutableObjectStore::open_existing(
            project.dir.path().join("branches/objects"),
            DEFAULT_MAX_OBJECT_BYTES,
        );
        std::fs::remove_file(objects.object_path(project.main_root)).unwrap();
        let before = directory_snapshot(project.dir.path());
        assert!(matches!(
            probe_storage(project.dir.path()),
            Err(HawDBError::StorageIntegrity(_))
        ));
        assert_eq!(before, directory_snapshot(project.dir.path()));
    }

    // 5. Corrupted sealed-root object (flipped byte).
    {
        let project = write_synthetic_branch_project("corrupt-sealed-root", 3);
        let objects = ImmutableObjectStore::open_existing(
            project.dir.path().join("branches/objects"),
            DEFAULT_MAX_OBJECT_BYTES,
        );
        let path = objects.object_path(project.main_root);
        let mut bytes = std::fs::read(&path).unwrap();
        bytes[0] ^= 0xff;
        std::fs::write(&path, bytes).unwrap();
        let before = directory_snapshot(project.dir.path());
        assert!(matches!(
            probe_storage(project.dir.path()),
            Err(HawDBError::StorageIntegrity(_))
        ));
        assert_eq!(before, directory_snapshot(project.dir.path()));
    }

    // 6. Missing durable-manifest object.
    {
        let project = write_synthetic_branch_project("missing-durable-manifest", 3);
        let objects = ImmutableObjectStore::open_existing(
            project.dir.path().join("branches/objects"),
            DEFAULT_MAX_OBJECT_BYTES,
        );
        std::fs::remove_file(objects.object_path(project.main_manifest)).unwrap();
        let before = directory_snapshot(project.dir.path());
        assert!(matches!(
            probe_storage(project.dir.path()),
            Err(HawDBError::StorageIntegrity(_))
        ));
        assert_eq!(before, directory_snapshot(project.dir.path()));
    }

    // 7. Corrupted durable-manifest object (flipped byte).
    {
        let project = write_synthetic_branch_project("corrupt-durable-manifest", 3);
        let objects = ImmutableObjectStore::open_existing(
            project.dir.path().join("branches/objects"),
            DEFAULT_MAX_OBJECT_BYTES,
        );
        let path = objects.object_path(project.main_manifest);
        let mut bytes = std::fs::read(&path).unwrap();
        let mid = bytes.len() / 2;
        bytes[mid] ^= 0xff;
        std::fs::write(&path, bytes).unwrap();
        let before = directory_snapshot(project.dir.path());
        assert!(matches!(
            probe_storage(project.dir.path()),
            Err(HawDBError::StorageIntegrity(_))
        ));
        assert_eq!(before, directory_snapshot(project.dir.path()));
    }

    // 8. Legacy manifest with malformed version string or invalid checksum.
    for bad_body in [
        "HAWDB_MANIFEST_V1\nversion\tgarbage\n",
        "HAWDB_MANIFEST_V1\nversion\thawdb-storage-v\n",
        "HAWDB_MANIFEST_V1\nversion\thawdb-storage-v01\n",
        "HAWDB_MANIFEST_V1\nversion\thawdb-storage-v1\nversion\thawdb-storage-v1\n",
        "HAWDB_MANIFEST_V1\ncheckpoint_epoch\t0\n",
        // Supported v4 version but missing required fields.
        "HAWDB_MANIFEST_V1\nversion\thawdb-storage-v4\n",
    ] {
        let dir = TestDir::new("bad-legacy");
        let checksum = checksum_u64(bad_body.as_bytes());
        std::fs::write(
            dir.path().join("manifest.hawdb"),
            format!("{bad_body}checksum\t{checksum}\n"),
        )
        .unwrap();
        let before = directory_snapshot(dir.path());
        assert!(
            matches!(
                probe_storage(dir.path()),
                Err(HawDBError::StorageIntegrity(_))
            ),
            "expected StorageIntegrity for: {bad_body}"
        );
        assert_eq!(before, directory_snapshot(dir.path()));
    }
}

#[test]
fn missing_manifest_with_existing_artifacts_fails_closed_without_writing() {
    // 1. Existing branch project whose root selector manifest.hawdb was removed.
    {
        let project = write_synthetic_branch_project("missing-selector-existing-project", 3);
        std::fs::remove_file(project.dir.path().join("manifest.hawdb")).unwrap();
        let before = directory_snapshot(project.dir.path());
        let err = probe_storage(project.dir.path()).unwrap_err();
        assert!(
            matches!(err, HawDBError::StorageIntegrity(_)),
            "expected StorageIntegrity when branches/ remains without manifest.hawdb, got {err:?}"
        );
        assert_eq!(before, directory_snapshot(project.dir.path()));
    }

    // 2. Interrupted branch bootstrap leaving branch-bootstrap.hawdb without manifest.hawdb.
    {
        let dir = TestDir::new("interrupted-bootstrap");
        std::fs::write(
            dir.path().join("branch-bootstrap.hawdb"),
            b"HAWDB_BRANCH_BOOTSTRAP_V2\n",
        )
        .unwrap();
        let before = directory_snapshot(dir.path());
        let err = probe_storage(dir.path()).unwrap_err();
        assert!(
            matches!(err, HawDBError::StorageIntegrity(_)),
            "expected StorageIntegrity for interrupted bootstrap, got {err:?}"
        );
        assert_eq!(before, directory_snapshot(dir.path()));
    }

    // 3. Legacy WAL/checkpoint artifacts remaining without manifest.hawdb.
    {
        let dir = TestDir::new("orphaned-legacy-wal");
        std::fs::write(dir.path().join("wal.log"), b"partial-wal").unwrap();
        let before = directory_snapshot(dir.path());
        let err = probe_storage(dir.path()).unwrap_err();
        assert!(
            matches!(err, HawDBError::StorageIntegrity(_)),
            "expected StorageIntegrity for orphaned wal.log, got {err:?}"
        );
        assert_eq!(before, directory_snapshot(dir.path()));
    }
}

fn advance_main_head_to_revision(
    project: &SyntheticProject,
    new_revision: u32,
    new_epoch: u64,
    reclaim_old_root: Option<ObjectReference>,
    reclaim_old_manifest: Option<ObjectReference>,
) -> (ObjectReference, ObjectReference) {
    let mut objects =
        ImmutableObjectStore::open(project.dir.path().join("branches/objects")).unwrap();
    let new_manifest_text = manifest_text_for_revision(new_revision);
    let (new_root, new_manifest) = publish_sealed_root_for_manifest_at_epoch(
        &mut objects,
        new_manifest_text.as_bytes(),
        new_epoch,
    );
    let head_path = project
        .dir
        .path()
        .join("branches")
        .join(project.main_id.as_uuid().to_string())
        .join("branch.head");
    let new_head = BranchHead {
        project_id: project.project_id.as_uuid().into_bytes(),
        branch_id: project.main_id.as_uuid().into_bytes(),
        physical_generation: new_epoch,
        sealed_root: new_root,
        logical_commit_epoch: new_epoch,
        active_wal: ActiveWalIdentity {
            generation: new_epoch,
            replay_start_lsn: new_epoch,
            byte_length: 0,
            sha256: sha256(&[]),
        },
    };
    std::fs::write(&head_path, new_head.encode().unwrap()).unwrap();
    if let Some(old_root) = reclaim_old_root {
        let _ = std::fs::remove_file(objects.object_path(old_root));
    }
    if let Some(old_manifest) = reclaim_old_manifest {
        let _ = std::fs::remove_file(objects.object_path(old_manifest));
    }
    (new_root, new_manifest)
}

#[test]
fn concurrent_head_advance_and_reclamation_retries_to_consistent_observation() {
    // 1. Writer advances main head from v1 -> v3 and reclaims old sealed_root +
    //    durable_manifest right after the probe reads branch.head.
    {
        let project = write_synthetic_branch_project("concurrent-reclaim-sealed-root", 1);
        let main_uuid = project.main_id.as_uuid();
        let mut after_writer_snapshot = None;
        let mut observed_attempts = Vec::new();
        let probe = probe_storage_with_observer(project.dir.path(), &mut |point| {
            if let ProbeAfterRead::BranchHead { attempt, branch_id } = point
                && branch_id == main_uuid
            {
                observed_attempts.push(attempt);
                if attempt == 0 {
                    advance_main_head_to_revision(
                        &project,
                        4,
                        2,
                        Some(project.main_root),
                        Some(project.main_manifest),
                    );
                    after_writer_snapshot = Some(directory_snapshot(project.dir.path()));
                }
            }
        })
        .expect("probe must retry after concurrent head advance and sealed_root reclamation");

        assert_eq!(observed_attempts, vec![0, 1]);
        assert_eq!(probe.layout, StorageLayout::BranchProject);
        assert_eq!(probe.manifest_revision, Some(4));
        assert_eq!(probe.compatibility, StorageCompatibility::Current);
        assert_eq!(probe.main_branch().unwrap().manifest_revision, 4);
        assert_eq!(
            after_writer_snapshot.unwrap(),
            directory_snapshot(project.dir.path()),
            "probe must not mutate disk while retrying"
        );
    }

    // 2. Writer advances main head from v1 -> v4 and reclaims old durable_manifest
    //    after sealed_root has already been read.
    {
        let project = write_synthetic_branch_project("concurrent-reclaim-manifest", 1);
        let main_uuid = project.main_id.as_uuid();
        let mut after_writer_snapshot = None;
        let mut retries = 0usize;
        let probe = probe_storage_with_observer(project.dir.path(), &mut |point| {
            if let ProbeAfterRead::SealedRoot { attempt, branch_id } = point
                && branch_id == main_uuid
                && attempt == 0
            {
                retries += 1;
                advance_main_head_to_revision(&project, 4, 2, None, Some(project.main_manifest));
                after_writer_snapshot = Some(directory_snapshot(project.dir.path()));
            }
        })
        .expect("probe must retry after concurrent durable_manifest reclamation");

        assert_eq!(retries, 1);
        assert_eq!(probe.manifest_revision, Some(4));
        assert_eq!(probe.compatibility, StorageCompatibility::Current);
        assert_eq!(
            after_writer_snapshot.unwrap(),
            directory_snapshot(project.dir.path())
        );
    }

    // 3. Writer advances main head from v1 -> v4 without deleting old objects after
    //    manifest bytes are read; stability recheck detects the change and retries.
    {
        let project = write_synthetic_branch_project("concurrent-advance-no-reclaim", 1);
        let main_uuid = project.main_id.as_uuid();
        let mut observed_attempts = Vec::new();
        let probe = probe_storage_with_observer(project.dir.path(), &mut |point| {
            if let ProbeAfterRead::DurableManifest { attempt, branch_id } = point
                && branch_id == main_uuid
            {
                observed_attempts.push(attempt);
                if attempt == 0 {
                    advance_main_head_to_revision(&project, 4, 2, None, None);
                }
            }
        })
        .expect("probe must retry when stability recheck sees an advanced head");

        assert_eq!(observed_attempts, vec![0, 1]);
        assert_eq!(probe.manifest_revision, Some(4));
        assert_eq!(probe.compatibility, StorageCompatibility::Current);
    }

    // 4. Concurrent non-main branch deletion + directory removal after reading catalog.
    {
        let project = write_synthetic_branch_project("concurrent-branch-delete", 4);
        let ephemeral_id =
            BranchId::new(Uuid::from_u128(0x5000_0000_0000_0000_0000_0000_0000_0005)).unwrap();
        let mut objects =
            ImmutableObjectStore::open(project.dir.path().join("branches/objects")).unwrap();
        let v1_text = manifest_text_for_revision(1);
        let (ephemeral_root, _) =
            publish_sealed_root_for_manifest_at_epoch(&mut objects, v1_text.as_bytes(), 1);
        let catalog_path = branch_project::catalog_path(project.dir.path());
        let mut catalog = branch_catalog::read_catalog(&catalog_path).unwrap();
        catalog.revision += 1;
        catalog.branches.push(BranchRecord {
            id: ephemeral_id,
            name: BranchName::new("ephemeral").unwrap(),
            parent_id: Some(project.main_id),
            source_commit_epoch: 1,
            base_root_digest: Some(*ephemeral_root.sha256.as_bytes()),
            metadata_revision: 2,
            state: BranchState::Ready,
            owner: None,
            create_request_key: "req-ephemeral".to_string(),
            request_fingerprint: [9u8; 32],
            create_outcome: CreateOutcome::Succeeded,
        });
        std::fs::write(&catalog_path, catalog.encode().unwrap()).unwrap();
        let ephemeral_dir = project
            .dir
            .path()
            .join("branches")
            .join(ephemeral_id.as_uuid().to_string());
        std::fs::create_dir_all(&ephemeral_dir).unwrap();
        let ephemeral_head = BranchHead {
            project_id: project.project_id.as_uuid().into_bytes(),
            branch_id: ephemeral_id.as_uuid().into_bytes(),
            physical_generation: 1,
            sealed_root: ephemeral_root,
            logical_commit_epoch: 1,
            active_wal: ActiveWalIdentity {
                generation: 1,
                replay_start_lsn: 1,
                byte_length: 0,
                sha256: sha256(&[]),
            },
        };
        std::fs::write(
            ephemeral_dir.join("branch.head"),
            ephemeral_head.encode().unwrap(),
        )
        .unwrap();

        let mut catalog_reads = 0usize;
        let probe = probe_storage_with_observer(project.dir.path(), &mut |point| {
            if let ProbeAfterRead::Catalog { attempt } = point {
                catalog_reads += 1;
                if attempt == 0 {
                    let mut updated = branch_catalog::read_catalog(&catalog_path).unwrap();
                    updated.revision += 1;
                    updated
                        .branches
                        .iter_mut()
                        .find(|branch| branch.id == ephemeral_id)
                        .unwrap()
                        .state = BranchState::Deleted;
                    std::fs::write(&catalog_path, updated.encode().unwrap()).unwrap();
                    std::fs::remove_dir_all(&ephemeral_dir).unwrap();
                }
            }
        })
        .expect("probe must retry after concurrent branch deletion");

        assert_eq!(catalog_reads, 2);
        assert_eq!(probe.branches.len(), 1);
        assert!(probe.main_branch().is_some());
        assert!(probe.branch("ephemeral").is_none());
        assert_eq!(probe.compatibility, StorageCompatibility::Current);
    }
}

#[test]
fn sustained_concurrent_head_churn_returns_distinct_retryable_branch_busy() {
    let project = write_synthetic_branch_project("concurrent-sustained-churn", 1);
    let main_uuid = project.main_id.as_uuid();
    let mut current_root = project.main_root;
    let mut attempts = 0usize;
    let mut final_writer_snapshot = None;

    let err = probe_storage_with_observer(project.dir.path(), &mut |point| {
        if let ProbeAfterRead::BranchHead { attempt, branch_id } = point
            && branch_id == main_uuid
        {
            attempts += 1;
            let (next_root, _) = advance_main_head_to_revision(
                &project,
                3,
                (attempt as u64) + 2,
                Some(current_root),
                None,
            );
            current_root = next_root;
            final_writer_snapshot = Some(directory_snapshot(project.dir.path()));
        }
    })
    .unwrap_err();

    assert_eq!(attempts, MAX_CONCURRENT_PROBE_ATTEMPTS);
    assert!(
        matches!(err, HawDBError::BranchBusy { .. }),
        "expected distinct retryable BranchBusy error, got {err:?}"
    );
    assert!(err.is_retryable(), "churn error must be retryable: {err:?}");
    assert_eq!(err.code(), "branch_busy");
    assert_eq!(
        final_writer_snapshot.unwrap(),
        directory_snapshot(project.dir.path()),
        "probe must leave directory untouched when returning BranchBusy"
    );
}

#[test]
fn still_current_missing_object_or_mismatched_recheck_head_still_fails_closed() {
    // 1. Sealed root disappears while branch.head still points to it -> StorageIntegrity.
    {
        let project = write_synthetic_branch_project("missing-live-sealed-root", 3);
        let main_uuid = project.main_id.as_uuid();
        let objects = ImmutableObjectStore::open_existing(
            project.dir.path().join("branches/objects"),
            DEFAULT_MAX_OBJECT_BYTES,
        );
        let mut attempts = 0usize;
        let err = probe_storage_with_observer(project.dir.path(), &mut |point| {
            if let ProbeAfterRead::BranchHead { attempt, branch_id } = point
                && branch_id == main_uuid
            {
                attempts += 1;
                if attempt == 0 {
                    std::fs::remove_file(objects.object_path(project.main_root)).unwrap();
                }
            }
        })
        .unwrap_err();

        assert_eq!(attempts, 1, "must not retry when head did not advance");
        assert!(
            matches!(err, HawDBError::StorageIntegrity(_)),
            "expected StorageIntegrity, got {err:?}"
        );
        assert!(!err.is_retryable());
    }

    // 2. Durable manifest disappears while branch.head still points to the same sealed_root.
    {
        let project = write_synthetic_branch_project("missing-live-manifest", 3);
        let main_uuid = project.main_id.as_uuid();
        let objects = ImmutableObjectStore::open_existing(
            project.dir.path().join("branches/objects"),
            DEFAULT_MAX_OBJECT_BYTES,
        );
        let mut attempts = 0usize;
        let err = probe_storage_with_observer(project.dir.path(), &mut |point| {
            if let ProbeAfterRead::SealedRoot { attempt, branch_id } = point
                && branch_id == main_uuid
            {
                attempts += 1;
                if attempt == 0 {
                    std::fs::remove_file(objects.object_path(project.main_manifest)).unwrap();
                }
            }
        })
        .unwrap_err();

        assert_eq!(attempts, 1);
        assert!(matches!(err, HawDBError::StorageIntegrity(_)));
        assert!(!err.is_retryable());
    }

    // 3. Only active_wal changes while sealed_root stays identical: sealed_root is still
    //    reachable from the live head, so its absence must still fail closed.
    {
        let project = write_synthetic_branch_project("missing-live-root-after-wal-update", 3);
        let main_uuid = project.main_id.as_uuid();
        let objects = ImmutableObjectStore::open_existing(
            project.dir.path().join("branches/objects"),
            DEFAULT_MAX_OBJECT_BYTES,
        );
        let head_path = project
            .dir
            .path()
            .join("branches")
            .join(main_uuid.to_string())
            .join("branch.head");
        let mut attempts = 0usize;
        let err = probe_storage_with_observer(project.dir.path(), &mut |point| {
            if let ProbeAfterRead::BranchHead { attempt, branch_id } = point
                && branch_id == main_uuid
            {
                attempts += 1;
                if attempt == 0 {
                    let mut head = branch_head::read_branch_head(&head_path).unwrap();
                    head.active_wal.generation += 1;
                    std::fs::write(&head_path, head.encode().unwrap()).unwrap();
                    std::fs::remove_file(objects.object_path(project.main_root)).unwrap();
                }
            }
        })
        .unwrap_err();

        assert_eq!(attempts, 1);
        assert!(matches!(err, HawDBError::StorageIntegrity(_)));
        assert!(!err.is_retryable());
    }

    // 4. Rechecked branch.head with mismatched project identity fails closed immediately.
    {
        let project = write_synthetic_branch_project("recheck-head-bad-identity", 3);
        let main_uuid = project.main_id.as_uuid();
        let objects = ImmutableObjectStore::open_existing(
            project.dir.path().join("branches/objects"),
            DEFAULT_MAX_OBJECT_BYTES,
        );
        let head_path = project
            .dir
            .path()
            .join("branches")
            .join(main_uuid.to_string())
            .join("branch.head");
        let mut attempts = 0usize;
        let err = probe_storage_with_observer(project.dir.path(), &mut |point| {
            if let ProbeAfterRead::BranchHead { attempt, branch_id } = point
                && branch_id == main_uuid
            {
                attempts += 1;
                if attempt == 0 {
                    let mut head = branch_head::read_branch_head(&head_path).unwrap();
                    head.project_id = [0xff; 16];
                    std::fs::write(&head_path, head.encode().unwrap()).unwrap();
                    std::fs::remove_file(objects.object_path(project.main_root)).unwrap();
                }
            }
        })
        .unwrap_err();

        assert_eq!(attempts, 1);
        assert!(matches!(err, HawDBError::StorageIntegrity(_)));
        assert!(!err.is_retryable());
    }

    // 5. Ready branch head removed without deleting the branch in catalog -> StorageIntegrity.
    {
        let project = write_synthetic_branch_project("missing-live-head-no-catalog-delete", 3);
        let head_path = project
            .dir
            .path()
            .join("branches")
            .join(project.main_id.as_uuid().to_string())
            .join("branch.head");
        let mut catalog_reads = 0usize;
        let err = probe_storage_with_observer(project.dir.path(), &mut |point| {
            if let ProbeAfterRead::Catalog { attempt } = point {
                catalog_reads += 1;
                if attempt == 0 {
                    std::fs::remove_file(&head_path).unwrap();
                }
            }
        })
        .unwrap_err();

        assert_eq!(catalog_reads, 1);
        assert!(matches!(err, HawDBError::StorageIntegrity(_)));
        assert!(!err.is_retryable());
    }
}
