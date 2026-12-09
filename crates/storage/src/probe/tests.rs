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
            let rewritten = body.replacen(
                "version\thawdb-storage-v3\n",
                "version\thawdb-storage-v2\n",
                1,
            );
            let checksum = checksum_u64(rewritten.as_bytes());
            format!("{rewritten}checksum\t{checksum}\n")
        }
        3 => DurableManifest::initial_generation().encode(),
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
        checkpoint_epoch: 1,
        commit_epoch: 1,
        wal_replay_start_lsn: 1,
        durable_manifest: manifest_ref,
        checkpoint_references: vec![checkpoint_ref],
        checkpoint_bindings: vec![CheckpointArtifactBinding {
            relative_path: "checkpoint.1.hawdb".to_string(),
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
                supported: 3,
            },
        ),
        (1, StorageCompatibility::WouldUpgrade { from: 1, to: 3 }),
        (2, StorageCompatibility::WouldUpgrade { from: 2, to: 3 }),
        (3, StorageCompatibility::Current),
        (
            4,
            StorageCompatibility::Unsupported {
                found: 4,
                supported: 3,
            },
        ),
        (
            99,
            StorageCompatibility::Unsupported {
                found: 99,
                supported: 3,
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

    // Leave unreferenced v2, v3, and v4 durable-manifest objects in objects/durable-manifest/.
    let mut objects =
        ImmutableObjectStore::open(project.dir.path().join("branches/objects")).unwrap();
    for unreferenced_rev in [2u32, 3, 4] {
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
        StorageCompatibility::WouldUpgrade { from: 1, to: 3 }
    );
    assert_eq!(probe.branches.len(), 1);
    let main = probe.main_branch().unwrap();
    assert_eq!(main.id, project.main_id.as_uuid());
    assert_eq!(main.name, "main");
    assert!(main.is_main);
    assert_eq!(main.manifest_revision, 1);
    assert_eq!(
        main.compatibility,
        StorageCompatibility::WouldUpgrade { from: 1, to: 3 }
    );
    assert_eq!(before, directory_snapshot(project.dir.path()));

    // Counterpart: branch head points to v3 while older v1 and v2 durable-manifest
    // objects remain on disk in objects/durable-manifest/.
    let current = write_synthetic_branch_project("unreferenced-older", 3);
    let mut objects =
        ImmutableObjectStore::open(current.dir.path().join("branches/objects")).unwrap();
    for older_rev in [1u32, 2] {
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
    assert_eq!(probe.manifest_revision, Some(3));
    assert_eq!(probe.compatibility, StorageCompatibility::Current);
    assert_eq!(probe.main_branch().unwrap().manifest_revision, 3);
    assert_eq!(before, directory_snapshot(current.dir.path()));
}

#[test]
fn multi_branch_project_aggregates_ready_branches_and_skips_deleted_branches() {
    let project = write_synthetic_branch_project("multi-branch", 3);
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
    assert_eq!(probe.manifest_revision, Some(3));
    assert_eq!(
        probe.compatibility,
        StorageCompatibility::WouldUpgrade { from: 1, to: 3 }
    );
    assert_eq!(probe.branches.len(), 2);
    assert_eq!(probe.main_branch().unwrap().manifest_revision, 3);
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
        StorageCompatibility::WouldUpgrade { from: 1, to: 3 }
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
        // Supported v3 version but missing required fields.
        "HAWDB_MANIFEST_V1\nversion\thawdb-storage-v3\n",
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
