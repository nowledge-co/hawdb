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
use crate::branch_catalog::{bind_main_head_file, initialize_catalog_file};
use crate::ownership::DatabaseDirectoryLease;
use hawdb_core::error::FileDescriptorError;
use hawdb_core::Uuid;
use std::sync::atomic::Ordering;

struct Fixture {
    files: ProjectFileDescriptors,
}

impl Fixture {
    fn new(limit: usize) -> Self {
        static SEQUENCE: AtomicU64 = AtomicU64::new(0);
        let root = std::env::temp_dir().join(format!(
            "hawdb-project-selector-{}-{}",
            std::process::id(),
            SEQUENCE.fetch_add(1, Ordering::Relaxed),
        ));
        Self {
            files: ProjectFileDescriptors::acquire_with_capacity_limit(&root, limit, true).unwrap(),
        }
    }

    fn root(&self) -> &Path {
        self.files.root()
    }

    fn publish_metadata(&self, selector: ProjectSelector) {
        initialize_catalog_file(
            &catalog_path(self.root()),
            selector.project_id,
            selector.main_branch_id,
        )
        .unwrap();
        bind_main_head_file(
            &catalog_path(self.root()),
            selector.project_id,
            selector.main_branch_id,
            [7; 32],
            42,
        )
        .unwrap();
        // This fixture intentionally has no usable head or closure. Metadata
        // admission must not recover data or claim that the main runtime works.
        std::fs::write(self.root().join(MANIFEST_FILE), selector.encode()).unwrap();
    }
}

impl Drop for Fixture {
    fn drop(&mut self) {
        std::fs::remove_dir_all(self.root()).unwrap();
    }
}

fn identity(project: u128, main: u128) -> ProjectSelector {
    ProjectSelector::new(
        BranchId::new(Uuid::from_u128(project)).unwrap(),
        BranchId::new(Uuid::from_u128(main)).unwrap(),
    )
    .unwrap()
}

#[test]
fn selector_rejects_torn_noncanonical_and_unknown_encodings() {
    let selector = identity(1, 2);
    let bytes = selector.encode();
    assert_eq!(
        bytes,
        concat!(
            "HAWDB_BRANCH_PROJECT_V2\n",
            "project_id\t00000000-0000-0000-0000-000000000001\n",
            "main_branch_id\t00000000-0000-0000-0000-000000000002\n",
            "catalog_format\t2\n",
            "checksum\t4233522556\n",
        )
        .as_bytes(),
    );
    assert_eq!(ProjectSelector::decode(&bytes).unwrap(), selector);
    for cut in 0..bytes.len() {
        assert!(ProjectSelector::decode(&bytes[..cut]).is_err(), "cut {cut}");
    }
    let text = String::from_utf8(bytes).unwrap();
    for invalid in [
        text.replace(PROJECT_HEADER, "HAWDB_BRANCH_PROJECT_V3"),
        text.replace("catalog_format\t2", "catalog_format\t1"),
        text.replace("main_branch_id\t", "project_id\t"),
        text.replace(
            "00000000-0000-0000-0000-000000000002",
            "00000000-0000-0000-0000-000000000000",
        ),
        text.replace(
            "00000000-0000-0000-0000-000000000002",
            "00000000-0000-0000-0000-000000000001",
        ),
        format!("{text}project_id\t00000000-0000-0000-0000-000000000001\n"),
        text.replace('\n', "\r\n"),
    ] {
        assert!(ProjectSelector::decode(invalid.as_bytes()).is_err());
    }
    let mut oversized = selector.encode();
    oversized.resize(MAX_SELECTOR_BYTES + 1, b' ');
    assert!(ProjectSelector::decode(&oversized).is_err());
}

#[test]
fn manifest_probe_only_recognizes_the_exact_legacy_header() {
    let fixture = Fixture::new(4);
    assert_eq!(
        inspect_project_manifest(fixture.root()).unwrap(),
        ProjectManifest::Missing,
    );
    let path = fixture.root().join(MANIFEST_FILE);
    let mut legacy = LEGACY_HEADER.to_vec();
    legacy.resize(1024 * 1024, b'x');
    std::fs::write(&path, legacy).unwrap();
    assert_eq!(
        inspect_project_manifest(fixture.root()).unwrap(),
        ProjectManifest::Legacy,
    );
    for invalid in [
        &b"HAWDB_MANIFEST_V1"[..],
        &b"HAWDB_MANIFEST_V2\n"[..],
        &b"HAWDB_BRANCH_PROJECT_V1\n"[..],
        &b"unrecognized manifest\n"[..],
    ] {
        std::fs::write(&path, invalid).unwrap();
        assert!(inspect_project_manifest(fixture.root()).is_err());
    }
    assert_eq!(fixture.files.metrics().open, 0);
}

#[test]
fn metadata_opens_while_main_is_busy_without_reading_its_wal() {
    let fixture = Fixture::new(6);
    let selector = identity(11, 12);
    fixture.publish_metadata(selector);
    let main_directory = fixture
        .root()
        .join(BRANCH_DIRECTORY)
        .join(selector.main_branch_id.as_uuid().to_string());
    std::fs::create_dir(&main_directory).unwrap();
    let wal_path = main_directory.join("wal-1.hawdb");
    std::fs::write(
        &wal_path,
        b"corrupt data; must not be read on metadata open",
    )
    .unwrap();
    let writer = DatabaseDirectoryLease::acquire(&main_directory).unwrap();
    let before = fixture.files.metrics();
    assert_eq!(before.open, 2);
    assert_eq!(before.ownership_locks, 1);
    assert_eq!(before.transient_handles, 1);
    let first = ProjectMetadata::open(fixture.root(), 6).unwrap();
    let second = ProjectMetadata::open(fixture.root(), 6).unwrap();
    assert_eq!(first.selector(), selector);
    assert_eq!(first.main().source_commit_epoch, 42);
    assert_eq!(second.main().id, selector.main_branch_id);
    assert_eq!(first.file_descriptors().metrics().open, before.open + 2);
    assert_eq!(fixture.files.metrics().high_water, 6);
    assert_eq!(fixture.files.metrics().mutable_wals, 0);
    assert_eq!(fixture.files.metrics().admitted_runtimes, 0);
    assert!(!main_directory.join("head.hawdb").exists());
    assert_eq!(
        std::fs::read(&wal_path).unwrap(),
        b"corrupt data; must not be read on metadata open",
    );
    drop(writer);
    assert_eq!(fixture.files.metrics().open, 2);
    assert_eq!(first.refresh().unwrap().catalog().revision, 2);
    drop((first, second));
    assert_eq!(fixture.files.metrics().open, 0);
}

#[test]
fn metadata_failure_never_falls_back_to_an_empty_database() {
    let fixture = Fixture::new(4);
    let selector = identity(21, 22);
    fixture.publish_metadata(selector);
    let manifest = std::fs::read(fixture.root().join(MANIFEST_FILE)).unwrap();
    let path = catalog_path(fixture.root());
    let complete_catalog = std::fs::read(&path).unwrap();
    std::fs::remove_file(&path).unwrap();
    assert!(ProjectMetadata::open(fixture.root(), 4).is_err());
    assert!(!path.exists());
    std::fs::write(&path, &complete_catalog[..complete_catalog.len() / 2]).unwrap();
    assert!(ProjectMetadata::open(fixture.root(), 4).is_err());
    assert_eq!(
        std::fs::read(fixture.root().join(MANIFEST_FILE)).unwrap(),
        manifest,
    );
    assert!(!fixture.root().join("wal-1.hawdb").exists());
    assert_eq!(fixture.files.metrics().open, 0);

    let foreign = branch_catalog::Catalog::bootstrap(
        BranchId::new(Uuid::from_u128(31)).unwrap(),
        BranchId::new(Uuid::from_u128(32)).unwrap(),
    )
    .unwrap();
    std::fs::write(&path, foreign.encode().unwrap()).unwrap();
    assert!(ProjectMetadata::open(fixture.root(), 4).is_err());
    let unbound =
        branch_catalog::Catalog::bootstrap(selector.project_id, selector.main_branch_id).unwrap();
    std::fs::write(&path, unbound.encode().unwrap()).unwrap();
    assert!(ProjectMetadata::open(fixture.root(), 4).is_err());
    std::fs::write(&path, complete_catalog).unwrap();
    assert_eq!(
        ProjectMetadata::open(fixture.root(), 4).unwrap().selector(),
        selector
    );
}

#[test]
fn internal_metadata_progress_preserves_files_at_strict_capacity() {
    let fixture = Fixture::new(4);
    let selector = identity(41, 42);
    fixture.publish_metadata(selector);
    let manifest_path = fixture.root().join(MANIFEST_FILE);
    let original = std::fs::read(&manifest_path).unwrap();
    let handles = (0..4)
        .map(|_| File::open(&manifest_path).unwrap())
        .collect::<Vec<_>>();
    let metadata = ProjectMetadata::open(fixture.root(), 4).unwrap();
    assert_eq!(metadata.selector(), selector);
    assert_eq!(fixture.files.metrics().open, 5);
    assert!(fixture.files.metrics().high_water > 4);
    assert_eq!(fixture.files.metrics().budget_rejections, 0);
    assert_eq!(std::fs::read(&manifest_path).unwrap(), original);
    drop(metadata);
    assert_eq!(fixture.files.metrics().open, 4);
    drop(handles);
    let metadata = ProjectMetadata::open(fixture.root(), 4).unwrap();
    assert_eq!(metadata.selector(), selector);
    assert_eq!(metadata.file_descriptors().metrics().open, 1);
    assert_eq!(metadata.file_descriptors().metrics().budget_rejections, 0);
    assert!(matches!(
        ProjectMetadata::open(fixture.root(), 5).unwrap_err(),
        HawDBError::FileDescriptors(FileDescriptorError::ConfigurationConflict { .. }),
    ));
}

#[test]
fn bootstrap_lost_response_reuses_the_original_durable_identity() {
    let fixture = Fixture::new(8);
    let original = identity(51, 52);
    reserve_bootstrap_identity(&fixture.files, original).unwrap();
    let path = fixture.root().join(BOOTSTRAP_FILE);
    let acknowledged_bytes = std::fs::read(&path).unwrap();
    // The host did not observe the first return and proposes newly generated
    // UUIDs on restart. The synchronized reservation remains authoritative.
    assert_eq!(
        reserve_bootstrap_identity(&fixture.files, identity(61, 62)).unwrap(),
        original,
    );
    assert_eq!(std::fs::read(&path).unwrap(), acknowledged_bytes);
    assert!(!fixture.root().join(MANIFEST_FILE).exists());
    assert!(!catalog_path(fixture.root()).exists());
    assert_eq!(fixture.files.metrics().open, 0);
}

#[test]
fn bootstrap_uses_reserved_development_catalog_identity_and_checks_conflicts() {
    let fixture = Fixture::new(8);
    let existing = identity(71, 72);
    reserve_bootstrap_identity(&fixture.files, existing).unwrap();
    initialize_catalog_file(
        &catalog_path(fixture.root()),
        existing.project_id,
        existing.main_branch_id,
    )
    .unwrap();
    assert_eq!(
        reserve_bootstrap_identity(&fixture.files, identity(81, 82)).unwrap(),
        existing,
    );
    let conflicting = branch_catalog::Catalog::bootstrap(
        BranchId::new(Uuid::from_u128(91)).unwrap(),
        BranchId::new(Uuid::from_u128(92)).unwrap(),
    )
    .unwrap();
    std::fs::write(catalog_path(fixture.root()), conflicting.encode().unwrap()).unwrap();
    assert!(reserve_bootstrap_identity(&fixture.files, existing).is_err());
    assert_eq!(
        ProjectSelector::decode_with_header(
            &std::fs::read(fixture.root().join(BOOTSTRAP_FILE)).unwrap(),
            BOOTSTRAP_HEADER,
        )
        .unwrap(),
        existing,
    );
}

#[test]
fn damaged_bootstrap_intent_is_retained_instead_of_replaced() {
    let fixture = Fixture::new(8);
    let original = identity(101, 102);
    reserve_bootstrap_identity(&fixture.files, original).unwrap();
    let path = fixture.root().join(BOOTSTRAP_FILE);
    let mut bytes = std::fs::read(&path).unwrap();
    bytes.truncate(bytes.len() / 2);
    std::fs::write(&path, &bytes).unwrap();
    assert!(reserve_bootstrap_identity(&fixture.files, identity(111, 112)).is_err());
    assert_eq!(std::fs::read(&path).unwrap(), bytes);
    assert!(!catalog_path(fixture.root()).exists());
    assert_eq!(fixture.files.metrics().open, 0);
}

#[test]
#[cfg(not(windows))]
fn uncertain_intent_publication_keeps_identity_available_for_reopen() {
    let fixture = Fixture::new(8);
    let selector = identity(121, 122);
    AFTER_BOOTSTRAP_INTENT.with(|hook| {
        *hook.borrow_mut() = Some(Box::new(|| Err(integrity("lost intent response"))))
    });
    assert!(reserve_bootstrap_identity(&fixture.files, selector).is_err());
    assert_eq!(
        reserve_bootstrap_identity(&fixture.files, identity(131, 132)).unwrap(),
        selector,
    );
    assert_eq!(fixture.files.metrics().open, 0);
}

#[test]
fn busy_metadata_rejects_bootstrap_without_publishing_an_identity() {
    let fixture = Fixture::new(8);
    let directory = fixture.root().join(BRANCH_DIRECTORY);
    std::fs::create_dir(&directory).unwrap();
    let lease = CatalogMetadataLease::acquire(&directory).unwrap();
    assert!(reserve_bootstrap_identity(&fixture.files, identity(151, 152)).is_err());
    assert!(!fixture.root().join(BOOTSTRAP_FILE).exists());
    assert!(!fixture.root().join(MANIFEST_FILE).exists());
    assert!(!catalog_path(fixture.root()).exists());
    drop(lease);
    assert_eq!(
        reserve_bootstrap_identity(&fixture.files, identity(161, 162)).unwrap(),
        identity(161, 162),
    );
    assert_eq!(fixture.files.metrics().open, 0);
}

#[test]
fn legacy_store_rejects_project_selector_before_wal_or_reclamation() {
    let fixture = Fixture::new(256);
    fixture.publish_metadata(identity(141, 142));
    let wal = fixture.root().join("wal-1.hawdb");
    let old_checkpoint = fixture.root().join("checkpoint-1.hawdb");
    std::fs::write(&wal, b"preserve WAL evidence").unwrap();
    std::fs::write(&old_checkpoint, b"preserve old generation").unwrap();
    let mut schema = hawdb_core::schema::Catalog::default();
    assert!(crate::store::GraphStore::open(fixture.root(), &mut schema).is_err());
    assert_eq!(std::fs::read(&wal).unwrap(), b"preserve WAL evidence");
    assert_eq!(
        std::fs::read(&old_checkpoint).unwrap(),
        b"preserve old generation",
    );
    assert_eq!(fixture.files.metrics().open, 0);
}

#[test]
fn metadata_capture_and_refresh_ignore_replacement_even_with_matching_selector() {
    let fixture = Fixture::new(4);
    let selector = identity(121, 122);
    fixture.publish_metadata(selector);
    let moved = fixture.root().with_extension("moved");
    let original = fixture.root().to_path_buf();
    let renamed = moved.clone();
    let mut replacement_catalog = branch_catalog::read_catalog(&catalog_path(&original)).unwrap();
    replacement_catalog.revision = 900;
    let replacement_bytes = replacement_catalog.encode().unwrap();
    AFTER_METADATA_CAPTURE.with(|hook| {
        *hook.borrow_mut() = Some(Box::new(move || {
            // No child handle is open while the empty-handle directory moves,
            // so this boundary is supported on native Windows too.
            std::fs::rename(&original, &renamed).unwrap();
            std::fs::create_dir_all(original.join(BRANCH_DIRECTORY)).unwrap();
            std::fs::write(original.join(MANIFEST_FILE), selector.encode()).unwrap();
            std::fs::write(catalog_path(&original), replacement_bytes).unwrap();
        }));
    });
    let metadata = ProjectMetadata::open(fixture.root(), 4).unwrap();
    assert_eq!(metadata.catalog().revision, 2);
    assert_eq!(fixture.files.metrics().open, 1);
    let replacement = std::fs::read(catalog_path(fixture.root())).unwrap();
    let mut updated = metadata.catalog().clone();
    updated.revision = 3;
    std::fs::write(catalog_path(&moved), updated.encode().unwrap()).unwrap();
    let refreshed = metadata.refresh().unwrap();
    assert_eq!(refreshed.catalog().revision, 3);
    // Refresh borrows the same counted root rather than opening another one.
    assert_eq!(fixture.files.metrics().open, 1);
    assert_eq!(
        std::fs::read(catalog_path(fixture.root())).unwrap(),
        replacement
    );
    std::fs::remove_file(fixture.root().join(MANIFEST_FILE)).unwrap();
    assert_eq!(metadata.refresh().unwrap().catalog().revision, 3);
    std::fs::write(fixture.root().join(MANIFEST_FILE), selector.encode()).unwrap();
    std::fs::write(moved.join(MANIFEST_FILE), identity(131, 132).encode()).unwrap();
    assert!(metadata.refresh().is_err());
    assert_eq!(fixture.files.metrics().open, 1);
    drop((metadata, refreshed));
    assert_eq!(fixture.files.metrics().open, 0);
    std::fs::remove_dir_all(moved).unwrap();
}

#[test]
fn catalog_lock_wait_shares_single_deadline_across_multiple_acquisitions() {
    use std::time::Duration;

    let fixture = Fixture::new(4);
    let branches = SourceDirectory::capture(fixture.root(), &fixture.files.io_context()).unwrap();
    let wait = Duration::from_millis(250);
    let task = hawdb_core::RuntimeTaskContext::default().with_admission_wait(wait);
    let started = std::time::Instant::now();
    let (first, second) = with_catalog_lock_wait(Some(&task), || {
        // First wait succeeds after consuming part of the shared deadline.
        let mut attempts = 0usize;
        let first = acquire_catalog_metadata_waiting_with(&branches, || {
            attempts += 1;
            if attempts == 1 {
                std::thread::sleep(Duration::from_millis(120));
                Err(io::Error::new(io::ErrorKind::WouldBlock, "held"))
            } else {
                Ok(())
            }
        });
        // A nested scope with a longer deadline cannot extend the outer one.
        let longer =
            hawdb_core::RuntimeTaskContext::default().with_admission_wait(Duration::from_secs(60));
        let second = with_catalog_lock_wait(Some(&longer), || {
            acquire_catalog_metadata_waiting_with::<()>(&branches, || {
                Err(io::Error::new(io::ErrorKind::WouldBlock, "held"))
            })
        });
        (first, second)
    });
    let elapsed = started.elapsed();
    assert!(first.is_ok(), "{first:?}");
    let Err(HawDBError::BranchBusy {
        resource,
        waited: Some(waited),
        ..
    }) = second
    else {
        panic!("expected BranchBusy after shared deadline: {second:?}");
    };
    assert_eq!(resource, "branch catalog metadata");
    assert!(elapsed >= wait, "elapsed {elapsed:?} < {wait:?}");
    assert!(
        elapsed < Duration::from_secs(2),
        "second acquisition extended deadline: elapsed={elapsed:?}, waited={waited:?}"
    );
}

#[test]
fn catalog_lock_wait_lazy_default_deadline_is_shared_by_nested_none_scopes() {
    use std::time::Duration;

    let fixture = Fixture::new(4);
    let branches = SourceDirectory::capture(fixture.root(), &fixture.files.io_context()).unwrap();
    let (first_deadline, second_deadline) = with_catalog_lock_wait(None, || {
        // Before contention, no deadline is recorded yet.
        CATALOG_LOCK_SCOPE
            .with(|cell| assert!(cell.borrow().as_ref().unwrap().deadline.get().is_none()));
        let mut attempts = 0usize;
        acquire_catalog_metadata_waiting_with(&branches, || {
            attempts += 1;
            if attempts == 1 {
                Err(io::Error::new(io::ErrorKind::WouldBlock, "held"))
            } else {
                Ok(())
            }
        })
        .unwrap();
        let d1 = CATALOG_LOCK_SCOPE
            .with(|cell| cell.borrow().as_ref().unwrap().deadline.get())
            .expect("first contention initializes default deadline");
        let d2 = with_catalog_lock_wait(None, || {
            CATALOG_LOCK_SCOPE
                .with(|cell| cell.borrow().as_ref().unwrap().deadline.get())
                .expect("nested None scope inherits outer deadline")
        });
        // Even a nested Some(task) with no explicit deadline keeps the same deadline.
        let d3 = with_catalog_lock_wait(Some(&hawdb_core::RuntimeTaskContext::default()), || {
            CATALOG_LOCK_SCOPE
                .with(|cell| cell.borrow().as_ref().unwrap().deadline.get())
                .expect("nested task without deadline inherits outer deadline")
        });
        assert_eq!(d1, d2);
        assert_eq!(d1, d3);
        (d1, d3)
    });
    assert!(first_deadline == second_deadline);
    assert!(
        first_deadline.saturating_duration_since(hawdb_core::time::Instant::now())
            <= CATALOG_METADATA_LOCK_WAIT + Duration::from_secs(1)
    );
}

#[test]
fn catalog_lock_wait_stops_immediately_on_cancelled_task() {
    use std::time::Duration;

    let fixture = Fixture::new(4);
    let branches = SourceDirectory::capture(fixture.root(), &fixture.files.io_context()).unwrap();
    let token = hawdb_core::RuntimeCancellationToken::new();
    token.cancel();
    let task = hawdb_core::RuntimeTaskContext::new(
        token,
        Some(std::time::Instant::now() + Duration::from_secs(600)),
    );
    let error = with_catalog_lock_wait(Some(&task), || {
        acquire_catalog_metadata_waiting_with::<()>(&branches, || {
            Err(io::Error::new(io::ErrorKind::WouldBlock, "held"))
        })
    })
    .unwrap_err();
    assert!(
        matches!(
            error,
            HawDBError::RuntimeTaskStopped(hawdb_core::RuntimeCancellationReason::Cancelled)
        ),
        "expected RuntimeTaskStopped(Cancelled), got {error:?}"
    );
}

#[test]
fn transferred_project_capture_rejects_same_uuid_replacement_without_recapture() {
    let fixture = Fixture::new(4);
    let selector = identity(151, 152);
    fixture.publish_metadata(selector);
    let metadata = ProjectMetadata::open(fixture.root(), 4).unwrap();
    let capture = metadata.into_capture();
    let shared = capture.clone();
    assert_eq!(fixture.files.metrics().open, 1);
    capture.require_original_namespace().unwrap();
    let moved = fixture.root().with_extension("transferred");
    std::fs::rename(fixture.root(), &moved).unwrap();
    std::fs::create_dir_all(fixture.root().join(BRANCH_DIRECTORY)).unwrap();
    std::fs::write(fixture.root().join(MANIFEST_FILE), selector.encode()).unwrap();
    let mut replacement = branch_catalog::read_catalog(&catalog_path(&moved)).unwrap();
    replacement.revision = 900;
    let replacement = replacement.encode().unwrap();
    std::fs::write(catalog_path(fixture.root()), &replacement).unwrap();
    assert!(matches!(
        capture.require_original_namespace(),
        Err(HawDBError::StorageIntegrity(message))
            if message == "captured project directory was replaced"
    ));
    // A child never authorizes retirement, even when the namespace is gone.
    assert_eq!(
        capture.retire_admitted_legacy_bootstrap_artifacts(selector.project_id()),
        None
    );
    let retirement = capture
        .retire_admitted_legacy_bootstrap_artifacts(selector.main_branch_id())
        .unwrap();
    assert_eq!(retirement.removed_files, 0);
    let failure = retirement.last_error.unwrap();
    assert_eq!(
        failure.code,
        HawDBError::StorageIntegrity(String::new()).code()
    );
    assert!(failure
        .message
        .contains("captured project directory was replaced"));
    assert_eq!(shared.metadata().unwrap().catalog().revision, 2);
    assert_eq!(shared.locked_catalog().unwrap().revision, 2);
    assert_eq!(fixture.files.metrics().open, 1);
    assert_eq!(
        std::fs::read(catalog_path(fixture.root())).unwrap(),
        replacement
    );
    std::fs::remove_dir_all(fixture.root()).unwrap();
    std::fs::rename(&moved, fixture.root()).unwrap();
    capture.require_original_namespace().unwrap();
    drop(capture);
    assert_eq!(fixture.files.metrics().open, 1);
    assert_eq!(shared.metadata().unwrap().catalog().revision, 2);
    drop(shared);
    assert_eq!(fixture.files.metrics().open, 0);
}

#[test]
fn captured_metadata_progress_preserves_original_at_strict_capacity() {
    let fixture = Fixture::new(4);
    let selector = identity(141, 142);
    fixture.publish_metadata(selector);
    let original = std::fs::read(catalog_path(fixture.root())).unwrap();
    let metadata = ProjectMetadata::open(fixture.root(), 4).unwrap();
    let blockers = (0..2)
        .map(|_| File::open(fixture.root().join(MANIFEST_FILE)).unwrap())
        .collect::<Vec<_>>();
    assert_eq!(metadata.refresh().unwrap().selector(), selector);
    assert!(fixture.files.metrics().high_water > 4);
    assert_eq!(fixture.files.metrics().budget_rejections, 0);
    assert_eq!(fixture.files.metrics().open, 3);
    assert_eq!(
        std::fs::read(catalog_path(fixture.root())).unwrap(),
        original
    );
    drop(blockers);
    assert_eq!(metadata.refresh().unwrap().selector(), selector);
    assert_eq!(fixture.files.metrics().open, 1);
    drop(metadata);
    assert_eq!(fixture.files.metrics().open, 0);
}

#[test]
fn bootstrap_initialized_missing_ledger_never_recreates_empty_evidence() {
    let fixture = Fixture::new(8);
    let selected = identity(151, 152);
    reserve_bootstrap_identity(&fixture.files, selected).unwrap();
    let intent = std::fs::read(fixture.root().join(BOOTSTRAP_FILE)).unwrap();
    let ledger = fixture.root().join(crate::consumer_allocation::LEDGER_FILE);
    std::fs::remove_file(&ledger).unwrap();
    assert!(reserve_bootstrap_identity(&fixture.files, identity(153, 154)).is_err());
    assert!(!ledger.exists());
    assert_eq!(
        std::fs::read(fixture.root().join(BOOTSTRAP_FILE)).unwrap(),
        intent
    );
    assert_eq!(fixture.files.metrics().open, 0);
}

#[test]
fn bootstrap_catalog_without_ledger_is_not_virgin_evidence() {
    let fixture = Fixture::new(8);
    let selected = identity(161, 162);
    initialize_catalog_file(
        &catalog_path(fixture.root()),
        selected.project_id,
        selected.main_branch_id,
    )
    .unwrap();
    let before = std::fs::read(catalog_path(fixture.root())).unwrap();
    assert!(reserve_bootstrap_identity(&fixture.files, selected).is_err());
    assert!(!fixture
        .root()
        .join(crate::consumer_allocation::LEDGER_FILE)
        .exists());
    assert!(!fixture.root().join(BOOTSTRAP_FILE).exists());
    assert_eq!(std::fs::read(catalog_path(fixture.root())).unwrap(), before);
}

#[test]
fn bootstrap_internal_progress_preserves_ledger_and_original_identity() {
    let root = std::env::temp_dir().join(format!(
        "hawdb-bootstrap-budget-{}",
        hawdb_core::generate_uuidv7().unwrap()
    ));
    let selected = identity(171, 172);
    let ledger = root.join(crate::consumer_allocation::LEDGER_FILE);
    let files = ProjectFileDescriptors::acquire_with_capacity_limit(&root, 4, true).unwrap();
    assert_eq!(
        reserve_bootstrap_identity(&files, selected).unwrap(),
        selected
    );
    assert_eq!(files.metrics().open, 0);
    assert!(files.metrics().high_water > files.metrics().limit);
    assert_eq!(files.metrics().budget_rejections, 0);
    let evidence = std::fs::read(&ledger).unwrap();
    assert_eq!(
        reserve_bootstrap_identity(&files, identity(173, 174)).unwrap(),
        selected
    );
    assert_eq!(std::fs::read(&ledger).unwrap(), evidence);
    assert_eq!(files.metrics().open, 0);
    assert!(!std::fs::read_dir(&root).unwrap().any(|entry| entry
        .unwrap()
        .file_name()
        .to_string_lossy()
        .starts_with("consumer-bootstrap-")));
    drop(files);
    std::fs::remove_dir_all(root).unwrap();
}
