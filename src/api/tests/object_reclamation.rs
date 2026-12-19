// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

//! `Database::checkpoint` reclaims superseded immutable objects while every
//! branch head, creation base root and pinned reader keeps its closure
//! (#1736).

use crate::{BranchCreateRequest, BranchSelector, Database, DatabaseConfig, Value};
use hawdb_storage::immutable_object::ImmutableObjectStore;
use hawdb_storage::sealed_root::SealedRoot;
use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;

fn sealed_root_digests(path: &Path) -> BTreeSet<String> {
    std::fs::read_dir(path.join("branches/objects/objects/sealed-root"))
        .unwrap()
        .map(|entry| entry.unwrap().file_name().into_string().unwrap())
        .collect()
}

fn head_root(
    path: &Path,
    branch: hawdb_core::Uuid,
) -> hawdb_storage::immutable_object::ObjectReference {
    hawdb_storage::branch_head::read_branch_head(
        &path
            .join("branches")
            .join(branch.to_string())
            .join("branch.head"),
    )
    .unwrap()
    .sealed_root
}

fn assert_closure_present(
    path: &Path,
    root: hawdb_storage::immutable_object::ObjectReference,
    context: &str,
) {
    let objects = ImmutableObjectStore::open(path.join("branches/objects")).unwrap();
    let sealed = SealedRoot::decode(&objects.read(root).unwrap()).unwrap();
    for reference in std::iter::once(sealed.durable_manifest)
        .chain(sealed.checkpoint_references.iter().copied())
        .chain(sealed.sealed_wals.iter().map(|wal| wal.object))
    {
        objects
            .verify_stored(reference)
            .unwrap_or_else(|error| panic!("{context}: {reference:?}: {error}"));
    }
}

fn memory_ids(rows: Vec<std::collections::BTreeMap<String, Value>>) -> Vec<Value> {
    let mut ids = rows
        .into_iter()
        .map(|row| row["m.id"].clone())
        .collect::<Vec<_>>();
    ids.sort_by_key(|value| format!("{value:?}"));
    ids
}

fn string_ids(ids: &[&str]) -> Vec<Value> {
    let mut ids = ids
        .iter()
        .map(|id| Value::String((*id).to_string()))
        .collect::<Vec<_>>();
    ids.sort_by_key(|value| format!("{value:?}"));
    ids
}

/// A child created from an older parent root, and a reader pinned on that
/// root, survive repeated parent checkpoints and their automatic sweeps; the
/// child then checkpoints (and sweeps) itself, and both branches reopen.
#[test]
fn parent_checkpoints_keep_child_from_older_root_and_pinned_reader() {
    let path = super::unique_test_dir("object_reclamation_child");
    let mut database = Database::open(&path).unwrap();
    database.query("CREATE (:Memory {id: 'root'})").unwrap();
    database.checkpoint().unwrap();
    let main = database
        .describe_branch(BranchSelector::Name("main".into()))
        .unwrap();
    let old_root = head_root(&path, main.id);
    let mut reader = database.begin_read_transaction().unwrap();
    let current = database.current_branch().unwrap().unwrap();
    let child = database
        .create_branch(BranchCreateRequest {
            name: Some("child".into()),
            parent: BranchSelector::Id(main.id),
            expected_source_commit_epoch: current.commit_epoch,
            owner: None,
            idempotency_key: "create-child".into(),
        })
        .unwrap();
    let child_head = head_root(&path, child.id);

    let mut superseded = BTreeSet::new();
    for round in 0..5 {
        superseded.insert(head_root(&path, main.id).sha256.to_string());
        database
            .query(&format!("CREATE (:Memory {{id: 'main-{round}'}})"))
            .unwrap();
        database.checkpoint().unwrap();
        let context = format!("round {round}");
        assert_closure_present(&path, old_root, &context);
        assert_closure_present(&path, child_head, &context);
        assert_closure_present(&path, head_root(&path, main.id), &context);
        let pressure = database.storage_pressure_snapshot().unwrap();
        assert!(!pressure.object_reclamation_retry_required, "{pressure:?}");
        assert!(pressure.object_store_bytes > 0);
    }
    // Superseded parent heads are gone except the one the reader pins and
    // the most recent predecessor.
    let roots = sealed_root_digests(&path);
    let retained_superseded = superseded
        .iter()
        .filter(|digest| roots.contains(*digest))
        .count();
    assert!(
        retained_superseded <= 2,
        "{retained_superseded} of {superseded:?}"
    );
    assert_eq!(
        memory_ids(
            reader
                .query("MATCH (m:Memory) RETURN m.id")
                .unwrap()
                .rows
                .into_rows()
        ),
        string_ids(&["root"])
    );

    database.query_sql("USE BRANCH child").unwrap();
    assert_eq!(
        memory_ids(
            database
                .query("MATCH (m:Memory) RETURN m.id")
                .unwrap()
                .rows
                .into_rows()
        ),
        string_ids(&["root"])
    );
    database
        .query("CREATE (:Memory {id: 'child-only'})")
        .unwrap();
    database.checkpoint().unwrap();
    assert!(
        !database
            .storage_pressure_snapshot()
            .unwrap()
            .object_reclamation_retry_required
    );
    assert_closure_present(&path, old_root, "after child sweep");
    assert_closure_present(&path, head_root(&path, main.id), "after child sweep");
    assert_eq!(
        memory_ids(
            reader
                .query("MATCH (m:Memory) RETURN m.id")
                .unwrap()
                .rows
                .into_rows()
        ),
        string_ids(&["root"])
    );
    drop(reader);
    database.query_sql("USE BRANCH main").unwrap();
    database
        .query("CREATE (:Memory {id: 'main-last'})")
        .unwrap();
    database.checkpoint().unwrap();
    drop(database);

    let mut database = Database::open(&path).unwrap();
    assert_eq!(
        memory_ids(
            database
                .query("MATCH (m:Memory) RETURN m.id")
                .unwrap()
                .rows
                .into_rows()
        ),
        string_ids(&[
            "root",
            "main-0",
            "main-1",
            "main-2",
            "main-3",
            "main-4",
            "main-last"
        ])
    );
    database.query_sql("USE BRANCH child").unwrap();
    assert_eq!(
        memory_ids(
            database
                .query("MATCH (m:Memory) RETURN m.id")
                .unwrap()
                .rows
                .into_rows()
        ),
        string_ids(&["root", "child-only"])
    );
    drop(database);
    let _ = std::fs::remove_dir_all(path);
}

// Legacy root-layout bootstrap (#2162): the adopted legacy generation is
// unlinked from the project root once the selector is durable, and main's
// bootstrap root stops being a reclamation root once main's head moved on.

#[cfg(unix)]
const LEGACY_NODES: usize = 400;

/// Writes `nodes` memories through the legacy root layout and checkpoints,
/// as an import or a pre-branch release leaves a store before its first
/// branch-layout open.
fn write_legacy_root_layout(path: &Path, nodes: usize) {
    use hawdb_storage::store::GraphStore;
    let mut catalog = crate::schema::Catalog::default();
    let mut legacy = GraphStore::open(path, &mut catalog).unwrap();
    let body = "b".repeat(2048);
    for id in 0..nodes {
        legacy
            .create_node(
                &mut catalog,
                "Memory",
                std::collections::BTreeMap::from([
                    ("id".into(), Value::String(format!("legacy-{id}"))),
                    ("body".into(), Value::String(format!("{body}{id}"))),
                ]),
            )
            .unwrap();
    }
    legacy.checkpoint(&catalog).unwrap();
}

fn main_record(path: &Path) -> hawdb_storage::branch_catalog::BranchRecord {
    hawdb_storage::branch_catalog::read_catalog(&hawdb_storage::branch_project::catalog_path(path))
        .unwrap()
        .branches
        .into_iter()
        .find(|record| record.parent_id.is_none())
        .unwrap()
}

/// Main's catalog creation baseline, its bootstrap sealed root.
fn main_base_digest(path: &Path) -> String {
    hawdb_integrity::Sha256Digest::from_bytes(main_record(path).base_root_digest.unwrap())
        .to_string()
}

fn sealed_root_path(path: &Path, digest: &str) -> std::path::PathBuf {
    path.join("branches/objects/objects/sealed-root")
        .join(digest)
}

fn decode_root(path: &Path, digest: &str) -> SealedRoot {
    SealedRoot::decode(&std::fs::read(sealed_root_path(path, digest)).unwrap()).unwrap()
}

fn object_kind_directory(kind: hawdb_storage::immutable_object::ObjectKind) -> &'static str {
    use hawdb_storage::immutable_object::ObjectKind;
    match kind {
        ObjectKind::Checkpoint => "checkpoint",
        ObjectKind::SealedWal => "sealed-wal",
        ObjectKind::SealedRoot => "sealed-root",
        ObjectKind::CheckpointArtifact => "checkpoint-artifact",
        ObjectKind::DurableManifest => "durable-manifest",
        ObjectKind::CheckpointBlock => "checkpoint-block",
        ObjectKind::CheckpointBlockTable => "checkpoint-block-table",
        ObjectKind::CheckpointBlockManifest => "checkpoint-block-manifest",
        ObjectKind::CheckpointBlockDescriptor => "checkpoint-block-descriptor",
    }
}

/// Recreates the legacy root file `name` of the bootstrap root `digest` from
/// its bound immutable object, as if its unlink had not happened.
fn restore_legacy_file(path: &Path, digest: &str, name: &str) {
    assert!(
        !path.join(name).exists(),
        "fixture restoration must not overwrite a retained bootstrap link"
    );
    let binding = decode_root(path, digest)
        .checkpoint_bindings
        .into_iter()
        .find(|binding| binding.relative_path == name)
        .unwrap();
    std::fs::copy(
        path.join("branches/objects/objects")
            .join(object_kind_directory(binding.reference.kind))
            .join(binding.reference.sha256.to_string()),
        path.join(name),
    )
    .unwrap();
}

/// Every object of a sealed root's closure (root included), by kind/name.
#[cfg(unix)]
fn closure_objects(path: &Path, digest: &str) -> BTreeSet<(String, String)> {
    let kind = object_kind_directory;
    let root = decode_root(path, digest);
    let mut objects = BTreeSet::from([("sealed-root".to_string(), digest.to_string())]);
    for reference in std::iter::once(root.durable_manifest)
        .chain(root.checkpoint_references.iter().copied())
        .chain(root.sealed_wals.iter().map(|wal| wal.object))
    {
        objects.insert((
            kind(reference.kind).to_string(),
            reference.sha256.to_string(),
        ));
    }
    objects
}

/// Every object in the project immutable namespace (staging excluded).
#[cfg(unix)]
fn object_inventory(path: &Path) -> BTreeMap<(String, String), u64> {
    let mut inventory = BTreeMap::new();
    for kind in std::fs::read_dir(path.join("branches/objects/objects")).unwrap() {
        let kind = kind.unwrap();
        let kind_name = kind.file_name().into_string().unwrap();
        if kind_name.starts_with('.') {
            continue;
        }
        for object in std::fs::read_dir(kind.path()).unwrap() {
            let object = object.unwrap();
            inventory.insert(
                (kind_name.clone(), object.file_name().into_string().unwrap()),
                object.metadata().unwrap().len(),
            );
        }
    }
    inventory
}

/// Every inode in the project with its length; hard links count once.
#[cfg(unix)]
fn project_inodes(path: &Path) -> BTreeMap<(u64, u64), u64> {
    use std::os::unix::fs::MetadataExt;
    let mut inodes = BTreeMap::new();
    let mut stack = vec![path.to_path_buf()];
    while let Some(directory) = stack.pop() {
        for entry in std::fs::read_dir(&directory).unwrap() {
            let entry = entry.unwrap();
            let metadata = std::fs::symlink_metadata(entry.path()).unwrap();
            if metadata.is_dir() {
                stack.push(entry.path());
            } else {
                inodes.insert((metadata.dev(), metadata.ino()), metadata.len());
            }
        }
    }
    inodes
}

#[cfg(unix)]
fn object_inode(path: &Path, object: &(String, String)) -> (u64, u64) {
    use std::os::unix::fs::MetadataExt;
    let metadata = std::fs::metadata(
        path.join("branches/objects/objects")
            .join(&object.0)
            .join(&object.1),
    )
    .unwrap();
    (metadata.dev(), metadata.ino())
}

/// Root-relative legacy artifact names adopted by the bootstrap root.
fn legacy_bindings(path: &Path, digest: &str) -> Vec<String> {
    decode_root(path, digest)
        .checkpoint_bindings
        .into_iter()
        .map(|binding| binding.relative_path)
        .collect()
}

fn present_legacy_files(path: &Path, bindings: &[String]) -> Vec<String> {
    bindings
        .iter()
        .filter(|name| path.join(name).exists())
        .cloned()
        .collect()
}

fn memory_count(database: &mut Database) -> i64 {
    match &database
        .query("MATCH (m:Memory) RETURN count(m) AS c")
        .unwrap()
        .rows[0]["c"]
    {
        Value::Int(count) => *count,
        other => panic!("unexpected count {other:?}"),
    }
}

fn assert_legacy_row(database: &mut Database, id: usize) {
    let rows = database
        .query(&format!(
            "MATCH (m:Memory {{id: 'legacy-{id}'}}) RETURN m.body AS body"
        ))
        .unwrap()
        .rows;
    assert_eq!(rows.len(), 1, "legacy-{id}");
    assert_eq!(
        rows[0]["body"],
        Value::String(format!("{}{id}", "b".repeat(2048)))
    );
}

fn main_head_digest(database: &Database, path: &Path) -> String {
    let main = database
        .describe_branch(BranchSelector::Name("main".into()))
        .unwrap();
    head_root(path, main.id).sha256.to_string()
}

/// A store written in the legacy root layout is bootstrapped, indexed and
/// checkpointed twice: the legacy root files are gone after the bootstrap
/// open, the bootstrap closure is reclaimed once main's head moved on, the
/// object store holds exactly the retained heads' closures, the project
/// occupies about one generation, and everything reads back after reopen.
#[test]
#[cfg(unix)]
fn legacy_bootstrap_generation_is_reclaimed_after_main_moves_on() {
    use std::os::unix::fs::MetadataExt;

    let path = super::unique_test_dir("legacy_bootstrap_reclaim");
    write_legacy_root_layout(&path, LEGACY_NODES);
    let mut database = Database::open(&path).unwrap();
    database.commit_epoch().unwrap();
    let base = main_base_digest(&path);
    let bindings = legacy_bindings(&path, &base);
    assert!(bindings.iter().any(|name| name.starts_with("canonical.")));
    assert_eq!(present_legacy_files(&path, &bindings), Vec::<String>::new());
    // Main still selects its bootstrap root, which therefore stays live.
    assert_eq!(main_head_digest(&database, &path), base);
    let bootstrap_closure = closure_objects(&path, &base);
    // Keep the original inode identities alive until the link audit. Without
    // these handles, an unlinked inode may be reused by a later generation.
    let bootstrap_handles = bootstrap_closure
        .iter()
        .map(|(kind, name)| {
            std::fs::File::open(path.join("branches/objects/objects").join(kind).join(name))
                .unwrap()
        })
        .collect::<Vec<_>>();
    let inventory = object_inventory(&path);
    let bootstrap_inodes = bootstrap_closure
        .iter()
        .map(|object| (object_inode(&path, object), inventory[object]))
        .collect::<BTreeMap<_, _>>();
    let bootstrap_bytes: u64 = bootstrap_inodes.values().sum();
    assert!(
        bootstrap_bytes > (LEGACY_NODES * 2048) as u64,
        "{bootstrap_bytes}"
    );

    database.query("CREATE INDEX ON :Memory(id)").unwrap();
    database
        .query("CREATE (:Memory {id: 'after-bootstrap'})")
        .unwrap();
    database.checkpoint().unwrap();
    let previous = main_head_digest(&database, &path);
    assert_ne!(previous, base);
    database.query("CREATE (:Memory {id: 'second'})").unwrap();
    database.checkpoint().unwrap();
    let report = database
        .reclaim_branch_storage(crate::BranchReclamationLimits::default())
        .unwrap();
    assert!(
        !report.retry_required && report.pending_objects == 0,
        "{report:?}"
    );
    let head = main_head_digest(&database, &path);
    assert!(!sealed_root_path(&path, &base).exists());
    // The catalog binding is unchanged; only its liveness ended.
    assert_eq!(main_base_digest(&path), base);

    // The object store holds exactly the retained heads' closures.
    let mut live = closure_objects(&path, &head);
    if sealed_root_path(&path, &previous).exists() {
        live.extend(closure_objects(&path, &previous));
    }
    let inventory = object_inventory(&path);
    assert_eq!(inventory.keys().cloned().collect::<BTreeSet<_>>(), live);
    let live_inodes = live
        .iter()
        .map(|object| object_inode(&path, object))
        .collect::<BTreeSet<_>>();
    let head_bytes: u64 = closure_objects(&path, &head)
        .iter()
        .map(|object| inventory[object])
        .sum();
    // No link anywhere in the project (legacy root files, branch data
    // directory, object store) keeps a bootstrap inode that no retained head
    // carried.
    let inodes = project_inodes(&path);
    let stale = bootstrap_inodes
        .keys()
        .filter(|inode| inodes.contains_key(*inode) && !live_inodes.contains(*inode))
        .collect::<Vec<_>>();
    assert!(stale.is_empty(), "{stale:?}");
    for file in &bootstrap_handles {
        let metadata = file.metadata().unwrap();
        if !live_inodes.contains(&(metadata.dev(), metadata.ino())) {
            assert_eq!(
                metadata.nlink(),
                0,
                "unselected bootstrap object is still linked"
            );
        }
    }
    // Open unlinked files retain their blocks on Unix; release them before
    // checking the project's remaining storage.
    drop(bootstrap_handles);
    // What remains is the current generation plus the predecessor that
    // `CurrentAndPrevious` keeps in the branch data directory; the bootstrap
    // generation no longer adds a third copy.
    let project_bytes: u64 = inodes.values().sum();
    assert!(
        project_bytes < 2 * head_bytes + 128 * 1024,
        "project {project_bytes} head {head_bytes} bootstrap {bootstrap_bytes}"
    );
    assert_eq!(present_legacy_files(&path, &bindings), Vec::<String>::new());
    drop(database);

    let mut database = Database::open(&path).unwrap();
    database.commit_epoch().unwrap();
    assert_eq!(memory_count(&mut database), LEGACY_NODES as i64 + 2);
    assert_legacy_row(&mut database, 0);
    assert_legacy_row(&mut database, LEGACY_NODES - 1);
    // Branch creation from main and a further sweep do not dereference the
    // reclaimed bootstrap root.
    let current = database.current_branch().unwrap().unwrap();
    database
        .create_branch(BranchCreateRequest {
            name: Some("after_reclaim".into()),
            parent: BranchSelector::Name("main".into()),
            expected_source_commit_epoch: current.commit_epoch,
            owner: None,
            idempotency_key: "after-reclaim".into(),
        })
        .unwrap();
    database
        .reclaim_branch_storage(crate::BranchReclamationLimits::default())
        .unwrap();
    database.query_sql("USE BRANCH after_reclaim").unwrap();
    assert_eq!(memory_count(&mut database), LEGACY_NODES as i64 + 2);
    drop(database);
    let _ = std::fs::remove_dir_all(path);
}

/// A crash after the selector was published, with none or only some of the
/// legacy root files unlinked, reopens with all data; that open removes the
/// rest, and the next checkpoints and reclamation free the bootstrap root.
#[test]
fn interrupted_legacy_retirement_is_completed_by_the_next_open() {
    let path = super::unique_test_dir("legacy_bootstrap_interrupted");
    write_legacy_root_layout(&path, 32);
    let database = Database::open(&path).unwrap();
    database.commit_epoch().unwrap();
    drop(database);
    let base = main_base_digest(&path);
    let bindings = legacy_bindings(&path, &base);
    assert!(bindings.len() > 2);
    assert_eq!(present_legacy_files(&path, &bindings), Vec::<String>::new());
    // Restore every adopted file (crash before the first unlink), then only
    // half of them (crash part way through), and reopen each time.
    for restored in [bindings.len(), bindings.len() / 2] {
        for name in &bindings[..restored] {
            restore_legacy_file(&path, &base, name);
        }
        assert_eq!(present_legacy_files(&path, &bindings).len(), restored);
        let mut database = Database::open(&path).unwrap();
        database.commit_epoch().unwrap();
        assert_eq!(present_legacy_files(&path, &bindings), Vec::<String>::new());
        assert_eq!(
            database.legacy_bootstrap_retirement_report(),
            Some(&crate::LegacyBootstrapRetirementReport {
                removed_files: restored as u64,
                ..Default::default()
            })
        );
        assert_eq!(memory_count(&mut database), 32);
        assert_legacy_row(&mut database, 31);
    }
    // Files that reappear while the database is open keep the bootstrap root
    // until a later open retires them.
    let mut database = Database::open(&path).unwrap();
    database.commit_epoch().unwrap();
    restore_legacy_file(&path, &base, &bindings[0]);
    database.query("CREATE (:Memory {id: 'a'})").unwrap();
    database.checkpoint().unwrap();
    database.query("CREATE (:Memory {id: 'b'})").unwrap();
    database.checkpoint().unwrap();
    let reclaimed = database
        .reclaim_branch_storage(crate::BranchReclamationLimits::default())
        .unwrap();
    assert_eq!(reclaimed.legacy_bootstrap_files_pending, 1);
    assert!(sealed_root_path(&path, &base).exists());
    drop(database);
    let mut database = Database::open(&path).unwrap();
    database.commit_epoch().unwrap();
    assert_eq!(present_legacy_files(&path, &bindings), Vec::<String>::new());
    let reclaimed = database
        .reclaim_branch_storage(crate::BranchReclamationLimits::default())
        .unwrap();
    assert_eq!(reclaimed.legacy_bootstrap_files_pending, 0);
    assert!(!sealed_root_path(&path, &base).exists());
    assert_eq!(memory_count(&mut database), 34);
    drop(database);
    let mut database = Database::open(&path).unwrap();
    database.commit_epoch().unwrap();
    assert_eq!(memory_count(&mut database), 34);
    assert_legacy_row(&mut database, 0);
    drop(database);
    let _ = std::fs::remove_dir_all(path);
}

fn snapshot(root: &Path) -> BTreeMap<std::path::PathBuf, (Vec<u8>, std::time::SystemTime)> {
    let mut files = BTreeMap::new();
    let mut pending = vec![root.to_path_buf()];
    while let Some(directory) = pending.pop() {
        for entry in std::fs::read_dir(&directory).unwrap() {
            let entry = entry.unwrap();
            let file_type = entry.file_type().unwrap();
            if file_type.is_dir() {
                pending.push(entry.path());
            } else if file_type.is_file() {
                let metadata = entry.metadata().unwrap();
                files.insert(
                    entry.path().strip_prefix(root).unwrap().to_path_buf(),
                    (
                        std::fs::read(entry.path()).unwrap(),
                        metadata.modified().unwrap(),
                    ),
                );
            }
        }
    }
    files
}

fn restored_legacy_project(name: &str) -> (std::path::PathBuf, Vec<String>) {
    let path = super::unique_test_dir(name);
    write_legacy_root_layout(&path, 2);
    let database = Database::open(&path).unwrap();
    database.commit_epoch().unwrap();
    drop(database);
    let base = main_base_digest(&path);
    let bindings = legacy_bindings(&path, &base);
    assert!(bindings.len() > 2);
    for name in &bindings {
        restore_legacy_file(&path, &base, name);
    }
    (path, bindings)
}

#[test]
fn legacy_admission_metadata_only_open_preserves_all_files() {
    for explicit_main in [false, true] {
        let (path, bindings) = restored_legacy_project("legacy_metadata_only");
        let before = snapshot(&path);
        let database = Database::open(&path).unwrap();
        assert_eq!(database.legacy_bootstrap_retirement_report(), None);
        assert!(
            before == snapshot(&path),
            "metadata open must not retire files"
        );
        drop(database);
        assert!(
            before == snapshot(&path),
            "metadata close must not retire files"
        );
        let mut database = Database::open(&path).unwrap();
        if explicit_main {
            database.query_sql("USE BRANCH main").unwrap();
        } else {
            database.commit_epoch().unwrap();
        }
        assert!(present_legacy_files(&path, &bindings).is_empty());
        let report = database.legacy_bootstrap_retirement_report().unwrap();
        assert_eq!(report.removed_files, bindings.len() as u64);
        assert_eq!(report.pending_files, 0);
        drop(database);
        std::fs::remove_dir_all(path).unwrap();
    }
}

#[test]
fn legacy_admission_retirement_report_survives_child_selection() {
    let (path, bindings) = restored_legacy_project("legacy_report_selection");
    let mut database = Database::open(&path).unwrap();
    assert_eq!(database.legacy_bootstrap_retirement_report(), None);
    let current = database.current_branch().unwrap().unwrap();
    let report = database
        .legacy_bootstrap_retirement_report()
        .unwrap()
        .clone();
    assert_eq!(report.removed_files, bindings.len() as u64);
    database
        .create_branch(BranchCreateRequest {
            name: Some("child".into()),
            parent: BranchSelector::Name("main".into()),
            expected_source_commit_epoch: current.commit_epoch,
            owner: None,
            idempotency_key: "legacy-report-child".into(),
        })
        .unwrap();
    database.query_sql("USE BRANCH child").unwrap();
    assert_eq!(database.legacy_bootstrap_retirement_report(), Some(&report));
    drop(database);
    std::fs::remove_dir_all(path).unwrap();
}

#[test]
fn legacy_admission_refusal_preserves_all_files() {
    for explicit_main in [false, true] {
        let (path, bindings) = restored_legacy_project("legacy_admission_refused");
        let main = main_record(&path);
        let head = path
            .join("branches")
            .join(main.id.as_uuid().to_string())
            .join("branch.head");
        std::fs::write(&head, b"truncated head").unwrap();
        let before = snapshot(&path);
        let mut database = Database::open_with_config(
            &path,
            DatabaseConfig {
                recovery_mode: crate::RecoveryMode::Strict,
                ..Default::default()
            },
        )
        .unwrap();
        let error = if explicit_main {
            database.query_sql("USE BRANCH main").unwrap_err()
        } else {
            database.commit_epoch().unwrap_err()
        };
        assert!(
            matches!(&error, crate::HawDBError::Storage(message) if message == "branch head is truncated"),
            "{error:?}"
        );
        drop(database);
        assert_eq!(present_legacy_files(&path, &bindings).len(), bindings.len());
        assert!(
            before == snapshot(&path),
            "refused admission must preserve every file"
        );
        std::fs::remove_dir_all(path).unwrap();
    }
}

#[test]
fn legacy_admission_format_refusal_preserves_durable_files() {
    use hawdb_storage::config::RelationalIndexMode;
    let (path, bindings) = restored_legacy_project("legacy_format_refused");
    let mut database = Database::open(&path).unwrap();
    database.commit_epoch().unwrap();
    let base = main_base_digest(&path);
    // Keep the adopted generation live while the branch WAL declares a future
    // binary format revision that admission refuses with UnsupportedStorageFormat.
    for name in &bindings {
        restore_legacy_file(&path, &base, name);
    }
    database
        .query_sql("CREATE TABLE docs (id BIGINT PRIMARY KEY, body TEXT NOT NULL)")
        .unwrap();
    database
        .query_sql("INSERT INTO docs VALUES (1, 'retained')")
        .unwrap();
    database.checkpoint().unwrap();
    drop(database);

    let main = main_record(&path);
    let main_dir = path.join("branches").join(main.id.as_uuid().to_string());
    let head_path = main_dir.join("branch.head");
    let mut head = hawdb_storage::branch_head::read_branch_head(&head_path).unwrap();
    let wal_path = main_dir.join(hawdb_storage::artifact_files::wal_generation_file(
        head.active_wal.generation,
    ));
    let mut wal_bytes = std::fs::read(&wal_path).unwrap();
    wal_bytes[..8].copy_from_slice(b"SKWALB99");
    std::fs::write(&wal_path, &wal_bytes).unwrap();
    let expected_generation = head.physical_generation;
    head.physical_generation += 1;
    head.active_wal.byte_length = wal_bytes.len() as u64;
    head.active_wal.sha256 = hawdb_integrity::integrity_digest(&wal_bytes).sha256;
    hawdb_storage::branch_head::publish_branch_head(&head_path, expected_generation, head).unwrap();

    let durable_snapshot = |root: &Path| {
        snapshot(root)
            .into_iter()
            .filter(|(path, _)| !path.components().any(|part| part.as_os_str() == "runtime"))
            .collect::<BTreeMap<_, _>>()
    };
    let before = durable_snapshot(&path);
    let database = Database::open_with_config(
        &path,
        DatabaseConfig {
            relational_index_mode: RelationalIndexMode::Authoritative,
            recovery_mode: crate::RecoveryMode::Strict,
            ..Default::default()
        },
    )
    .unwrap();
    let error = database.commit_epoch().unwrap_err();
    assert!(
        matches!(
            &error,
            crate::HawDBError::UnsupportedStorageFormat(
                crate::StorageFormatError::UnsupportedVersion {
                    format: crate::WAL_FILE_FORMAT,
                    found: 99,
                    ..
                }
            )
        ),
        "{error:?}"
    );
    drop(database);
    assert_eq!(present_legacy_files(&path, &bindings).len(), bindings.len());
    assert!(
        before == durable_snapshot(&path),
        "format refusal must preserve durable files"
    );
    std::fs::remove_dir_all(path).unwrap();
}

#[test]
fn legacy_admission_child_selection_keeps_unadmitted_main_files() {
    let (path, bindings) = restored_legacy_project("legacy_child_selection");
    let mut database = Database::open(&path).unwrap();
    let current = database.current_branch().unwrap().unwrap();
    database
        .create_branch(BranchCreateRequest {
            name: Some("child".into()),
            parent: BranchSelector::Name("main".into()),
            expected_source_commit_epoch: current.commit_epoch,
            owner: None,
            idempotency_key: "legacy-child".into(),
        })
        .unwrap();
    drop(database);
    let base = main_base_digest(&path);
    for name in &bindings {
        restore_legacy_file(&path, &base, name);
    }
    let main = main_record(&path);
    let head = path
        .join("branches")
        .join(main.id.as_uuid().to_string())
        .join("branch.head");
    std::fs::write(head, b"truncated head").unwrap();
    let before = snapshot(&path);
    let mut database = Database::open(&path).unwrap();
    database.query_sql("USE BRANCH child").unwrap();
    assert_eq!(memory_count(&mut database), 2);
    assert_eq!(present_legacy_files(&path, &bindings).len(), bindings.len());
    for name in &bindings {
        assert_eq!(
            std::fs::read(path.join(name)).unwrap(),
            before[Path::new(name)].0
        );
    }
    drop(database);
    std::fs::remove_dir_all(path).unwrap();
}

/// Retiring the adopted legacy files is a writable-open action only: a
/// read-only open of a project whose legacy files are still present (a crash
/// before the unlinks) leaves every file byte, length, and mtime unchanged,
/// and the next writable open removes them (#2162).
#[test]
fn read_only_open_never_retires_legacy_files() {
    let path = super::unique_test_dir("legacy_bootstrap_read_only");
    write_legacy_root_layout(&path, 16);
    Database::open(&path).unwrap().commit_epoch().unwrap();
    let base = main_base_digest(&path);
    let bindings = legacy_bindings(&path, &base);
    assert!(bindings.len() > 2);
    for name in &bindings {
        restore_legacy_file(&path, &base, name);
    }
    assert_eq!(present_legacy_files(&path, &bindings).len(), bindings.len());
    let before = snapshot(&path);
    {
        let mut database = Database::open_with_config(
            &path,
            DatabaseConfig {
                read_only: true,
                recovery_mode: crate::RecoveryMode::Strict,
                ..DatabaseConfig::default()
            },
        )
        .unwrap();
        assert_eq!(database.legacy_bootstrap_retirement_report(), None);
        assert_eq!(memory_count(&mut database), 16);
    }
    assert_eq!(
        present_legacy_files(&path, &bindings).len(),
        bindings.len(),
        "a read-only open must not retire legacy files"
    );
    assert!(
        before == snapshot(&path),
        "a read-only open must not change any file"
    );
    let mut database = Database::open(&path).unwrap();
    database.commit_epoch().unwrap();
    assert_eq!(present_legacy_files(&path, &bindings), Vec::<String>::new());
    assert_eq!(
        database
            .legacy_bootstrap_retirement_report()
            .map(|report| report.removed_files),
        Some(bindings.len() as u64)
    );
    assert_eq!(memory_count(&mut database), 16);
    drop(database);
    let _ = std::fs::remove_dir_all(path);
}

/// A fresh project bootstraps from an empty legacy root: it opens, keeps its
/// bootstrap root while main selects it, releases it after main's first
/// checkpoint, and reopens and forks normally afterwards.
#[test]
fn fresh_empty_bootstrap_root_is_released_after_first_checkpoint() {
    let path = super::unique_test_dir("fresh_bootstrap_release");
    let mut database = Database::open(&path).unwrap();
    database.commit_epoch().unwrap();
    let base = main_base_digest(&path);
    assert_eq!(main_head_digest(&database, &path), base);
    let bindings = legacy_bindings(&path, &base);
    assert_eq!(present_legacy_files(&path, &bindings), Vec::<String>::new());
    database
        .reclaim_branch_storage(crate::BranchReclamationLimits::default())
        .unwrap();
    assert!(sealed_root_path(&path, &base).exists());
    database.query("CREATE (:Memory {id: 'fresh'})").unwrap();
    database.checkpoint().unwrap();
    database.query("CREATE (:Memory {id: 'fresh-2'})").unwrap();
    database.checkpoint().unwrap();
    database
        .reclaim_branch_storage(crate::BranchReclamationLimits::default())
        .unwrap();
    assert!(!sealed_root_path(&path, &base).exists());
    drop(database);
    let mut database = Database::open(&path).unwrap();
    database.commit_epoch().unwrap();
    assert_eq!(memory_count(&mut database), 2);
    let current = database.current_branch().unwrap().unwrap();
    database
        .create_branch(BranchCreateRequest {
            name: Some("child".into()),
            parent: BranchSelector::Name("main".into()),
            expected_source_commit_epoch: current.commit_epoch,
            owner: None,
            idempotency_key: "fresh-child".into(),
        })
        .unwrap();
    database.query_sql("USE BRANCH child").unwrap();
    assert_eq!(memory_count(&mut database), 2);
    drop(database);
    let _ = std::fs::remove_dir_all(path);
}

/// A child forked while main still selected its bootstrap root records that
/// root as its own creation baseline and keeps it live across main's
/// checkpoints and sweeps until the child is deleted.
#[test]
fn child_forked_at_bootstrap_root_keeps_it_until_deleted() {
    let path = super::unique_test_dir("legacy_bootstrap_child");
    write_legacy_root_layout(&path, 16);
    let mut database = Database::open(&path).unwrap();
    database.commit_epoch().unwrap();
    let base = main_base_digest(&path);
    let current = database.current_branch().unwrap().unwrap();
    let child = database
        .create_branch(BranchCreateRequest {
            name: Some("bootstrap_child".into()),
            parent: BranchSelector::Name("main".into()),
            expected_source_commit_epoch: current.commit_epoch,
            owner: None,
            idempotency_key: "bootstrap-child".into(),
        })
        .unwrap();
    let child_record = hawdb_storage::branch_catalog::read_catalog(
        &hawdb_storage::branch_project::catalog_path(&path),
    )
    .unwrap()
    .branches
    .into_iter()
    .find(|record| record.id.as_uuid() == child.id)
    .unwrap();
    assert_eq!(
        hawdb_integrity::Sha256Digest::from_bytes(child_record.base_root_digest.unwrap())
            .to_string(),
        base
    );
    database.query_sql("USE BRANCH main").unwrap();
    for round in 0..3 {
        database
            .query(&format!("CREATE (:Memory {{id: 'main-{round}'}})"))
            .unwrap();
        database.checkpoint().unwrap();
    }
    database
        .reclaim_branch_storage(crate::BranchReclamationLimits::default())
        .unwrap();
    assert_ne!(main_head_digest(&database, &path), base);
    assert!(
        sealed_root_path(&path, &base).exists(),
        "the child keeps it"
    );
    let base_reference = decode_root(&path, &base).object_reference().unwrap();
    assert_closure_present(&path, base_reference, "child base");
    drop(database);

    let mut database = Database::open(&path).unwrap();
    database.commit_epoch().unwrap();
    database.query_sql("USE BRANCH bootstrap_child").unwrap();
    assert_eq!(memory_count(&mut database), 16);
    assert_legacy_row(&mut database, 15);
    database.query_sql("USE BRANCH main").unwrap();
    database
        .delete_branch(BranchSelector::Id(child.id))
        .unwrap();
    database
        .reclaim_branch_storage(crate::BranchReclamationLimits::default())
        .unwrap();
    assert!(!sealed_root_path(&path, &base).exists());
    assert_eq!(memory_count(&mut database), 19);
    drop(database);
    let mut database = Database::open(&path).unwrap();
    database.commit_epoch().unwrap();
    assert_eq!(memory_count(&mut database), 19);
    drop(database);
    let _ = std::fs::remove_dir_all(path);
}

/// Restores the project root's mode when dropped, so a failing assertion
/// cannot leave an undeletable test directory behind.
#[cfg(unix)]
struct RestoreDirectoryMode<'a>(&'a Path);

#[cfg(unix)]
impl Drop for RestoreDirectoryMode<'_> {
    fn drop(&mut self) {
        use std::os::unix::fs::PermissionsExt;
        let _ = std::fs::set_permissions(self.0, std::fs::Permissions::from_mode(0o755));
    }
}

/// Legacy root files that cannot be unlinked (a read-only project root) never
/// fail the writable open (#2170): the open reports every file pending and
/// failed with `storage_permission_denied` and the native `EACCES`, keeps
/// trying after the first failure, and reclamation reports the files that
/// keep `main`'s bootstrap root while keeping it. Once the directory is
/// writable again the next open removes them and reclamation releases it.
#[test]
#[cfg(unix)]
fn undeletable_legacy_files_are_reported_and_keep_the_bootstrap_root() {
    use std::os::unix::fs::PermissionsExt;
    // SAFETY: geteuid has no preconditions.
    if unsafe { libc::geteuid() } == 0 {
        // Permission bits do not stop root from unlinking.
        return;
    }
    let path = super::unique_test_dir("legacy_bootstrap_undeletable");
    write_legacy_root_layout(&path, 16);
    let database = Database::open(&path).unwrap();
    database.commit_epoch().unwrap();
    drop(database);
    let base = main_base_digest(&path);
    let bindings = legacy_bindings(&path, &base);
    assert!(bindings.len() > 2);
    for name in &bindings {
        restore_legacy_file(&path, &base, name);
    }
    let pending = bindings.len() as u64;
    {
        let _restore = RestoreDirectoryMode(&path);
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o555)).unwrap();
        let mut database = Database::open(&path).unwrap();
        database.commit_epoch().unwrap();
        let report = database
            .legacy_bootstrap_retirement_report()
            .unwrap()
            .clone();
        assert_eq!(report.removed_files, 0, "{report:?}");
        assert_eq!(report.pending_files, pending, "{report:?}");
        assert_eq!(report.failed_files, pending, "{report:?}");
        let error = report.last_error.unwrap();
        assert_eq!(error.code, "storage_permission_denied", "{error:?}");
        assert_eq!(error.native_os_error, Some(libc::EACCES), "{error:?}");
        assert_eq!(present_legacy_files(&path, &bindings).len(), bindings.len());
        // Move main's head off its bootstrap root: only the files keep it.
        for round in 0..2 {
            database
                .query(&format!("CREATE (:Memory {{id: 'main-{round}'}})"))
                .unwrap();
            database.checkpoint().unwrap();
        }
        assert_ne!(main_head_digest(&database, &path), base);
        let reclaimed = database
            .reclaim_branch_storage(crate::BranchReclamationLimits::default())
            .unwrap();
        assert_eq!(reclaimed.legacy_bootstrap_files_pending, pending);
        assert!(sealed_root_path(&path, &base).exists());
        assert_eq!(memory_count(&mut database), 18);
    }
    let mut database = Database::open(&path).unwrap();
    database.commit_epoch().unwrap();
    assert_eq!(
        database.legacy_bootstrap_retirement_report(),
        Some(&crate::LegacyBootstrapRetirementReport {
            removed_files: pending,
            ..Default::default()
        })
    );
    assert_eq!(present_legacy_files(&path, &bindings), Vec::<String>::new());
    let reclaimed = database
        .reclaim_branch_storage(crate::BranchReclamationLimits::default())
        .unwrap();
    assert_eq!(reclaimed.legacy_bootstrap_files_pending, 0);
    assert!(!sealed_root_path(&path, &base).exists());
    assert_eq!(memory_count(&mut database), 18);
    assert_legacy_row(&mut database, 15);
    drop(database);
    let _ = std::fs::remove_dir_all(path);
}

/// A legacy root file held open without `FILE_SHARE_DELETE` cannot be
/// unlinked: the writable open still succeeds, removes the other files and
/// reports the held one as `storage_file_in_use` (#2170). After the handle
/// is closed the next open retires it.
#[test]
#[cfg(windows)]
fn legacy_file_held_without_share_delete_is_reported_in_use() {
    use std::os::windows::fs::OpenOptionsExt;
    const FILE_SHARE_READ: u32 = 0x1;
    let path = super::unique_test_dir("legacy_bootstrap_in_use");
    write_legacy_root_layout(&path, 16);
    let database = Database::open(&path).unwrap();
    database.commit_epoch().unwrap();
    drop(database);
    let base = main_base_digest(&path);
    let bindings = legacy_bindings(&path, &base);
    assert!(bindings.len() > 2);
    for name in &bindings {
        restore_legacy_file(&path, &base, name);
    }
    let held = std::fs::OpenOptions::new()
        .read(true)
        .share_mode(FILE_SHARE_READ)
        .open(path.join(&bindings[0]))
        .unwrap();
    let mut database = Database::open(&path).unwrap();
    database.commit_epoch().unwrap();
    let report = database
        .legacy_bootstrap_retirement_report()
        .unwrap()
        .clone();
    assert_eq!(
        report.removed_files,
        bindings.len() as u64 - 1,
        "{report:?}"
    );
    assert_eq!(report.pending_files, 1, "{report:?}");
    assert_eq!(report.failed_files, 1, "{report:?}");
    let error = report.last_error.unwrap();
    assert_eq!(error.code, "storage_file_in_use", "{error:?}");
    assert!(matches!(error.native_os_error, Some(32 | 33)), "{error:?}");
    assert_eq!(
        present_legacy_files(&path, &bindings),
        vec![bindings[0].clone()]
    );
    assert_eq!(memory_count(&mut database), 16);
    drop(database);
    drop(held);
    let mut database = Database::open(&path).unwrap();
    database.commit_epoch().unwrap();
    assert_eq!(
        database.legacy_bootstrap_retirement_report(),
        Some(&crate::LegacyBootstrapRetirementReport {
            removed_files: 1,
            ..Default::default()
        })
    );
    assert_eq!(present_legacy_files(&path, &bindings), Vec::<String>::new());
    assert_eq!(memory_count(&mut database), 16);
    drop(database);
    let _ = std::fs::remove_dir_all(path);
}
