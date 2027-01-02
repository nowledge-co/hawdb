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
use crate::checkpoint_closure::{build_sealed_root, CheckpointClosurePlan};
use crate::relational::{
    RelationalColumnSchema, RelationalInsertMode, RelationalRow, RelationalScalarType,
    RelationalTableSchema, RelationalTransaction, RelationalValue, RelationalWrite,
};
use crate::schema::Catalog;
use crate::store::{GraphMutation, MutationLimits};
use crate::value::Value;
use std::collections::{BTreeMap, BTreeSet};
use std::io::Write;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};

fn temp_dir(label: &str) -> PathBuf {
    static NEXT: AtomicU64 = AtomicU64::new(0);
    let sequence = NEXT.fetch_add(1, Ordering::Relaxed);
    let suffix = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("clock before epoch")
        .as_nanos();
    let path = std::env::temp_dir().join(format!(
        "hawdb-{label}-{}-{suffix}-{sequence}",
        std::process::id(),
    ));
    fs::create_dir_all(&path).expect("create test directory");
    path
}

#[test]
fn checkpoint_closure_budget_rejection_is_typed_and_retryable() {
    use crate::file_descriptors::ProjectFileDescriptors;
    use crate::file_io::OpenOptions;
    use hawdb_core::error::FileDescriptorError;

    let path = temp_dir("checkpoint-closure-budget");
    let mut catalog = Catalog::default();
    let store_config = WalReplayConfig {
        max_open_files: 32,
        strict_capacity_limit: true,
        ..Default::default()
    };
    let mut store = GraphStore::open_with_durability_and_replay_config(
        &path,
        &mut catalog,
        DurabilityPolicy::default(),
        store_config,
    )
    .unwrap();
    store
        .create_node(&mut catalog, "Seed", BTreeMap::new())
        .unwrap();
    store.checkpoint(&catalog).unwrap();
    let durable = store.durable.as_ref().unwrap();
    let manifest_path = path.join(MANIFEST_FILE);
    let manifest = DurableManifest::load(&manifest_path).unwrap();
    let original_manifest = std::fs::read(&manifest_path).unwrap();
    let expected = durable.checkpoint_closure_plan(manifest).unwrap();
    let domain = ProjectFileDescriptors::acquire_existing(&path, 32).unwrap();
    let mut options = OpenOptions::new();
    options.read(true);
    let mut held = Vec::new();
    while domain.metrics().open < 32 {
        held.push(domain.io_context().open(&options, &manifest_path).unwrap());
    }
    let before = domain.metrics();
    let rejection = durable.checkpoint_closure_plan(manifest).unwrap_err();
    assert!(
        matches!(
            &rejection,
            HawDBError::FileDescriptors(FileDescriptorError::BudgetExceeded {
                requested: 1,
                available: 0,
                limit: 32,
            })
        ),
        "{rejection:?}"
    );
    assert_eq!(domain.metrics().open, before.open);
    assert_eq!(domain.metrics().reserved, before.reserved);
    assert_eq!(
        domain.metrics().budget_rejections,
        before.budget_rejections + 1
    );
    assert_eq!(std::fs::read(&manifest_path).unwrap(), original_manifest);
    assert!(!store.storage_handle_poisoned());
    drop(held);
    let retried = durable.checkpoint_closure_plan(manifest).unwrap();
    let identities = |plan: &CheckpointClosurePlan| {
        plan.inputs()
            .iter()
            .map(|input| (input.path.clone(), input.reference))
            .collect::<Vec<_>>()
    };
    assert_eq!(identities(&retried), identities(&expected));
    drop(store);
    assert_eq!(domain.metrics().open, 0);
    drop(domain);
    fs::remove_dir_all(path).unwrap();
}

pub(in crate::store) struct BranchFixture {
    project: PathBuf,
    objects: PathBuf,
    catalog_path: PathBuf,
    pub(in crate::store) main: branch_catalog::BranchId,
}

impl BranchFixture {
    pub(in crate::store) fn new() -> Self {
        Self::new_with_index_mode(crate::config::RelationalIndexMode::Materialized)
    }

    fn new_with_index_mode(mode: crate::config::RelationalIndexMode) -> Self {
        let project = temp_dir("branch-runtime");
        let fixture = Self {
            objects: project.join("immutable"),
            catalog_path: project.join("branches").join("catalog.hawdb"),
            main: branch_id(1),
            project,
        };
        let source_directory = fixture.project.join("former-parent");
        let mut catalog = Catalog::default();
        let mut source = GraphStore::open_with_durability_and_replay_config(
            &source_directory,
            &mut catalog,
            DurabilityPolicy::default(),
            WalReplayConfig {
                relational_index_mode: if mode == crate::config::RelationalIndexMode::Authoritative
                {
                    crate::config::RelationalIndexMode::Shadow
                } else {
                    mode
                },
                ..Default::default()
            },
        )
        .unwrap();
        source
            .create_node(&mut catalog, "Seed", BTreeMap::new())
            .unwrap();
        source.checkpoint(&catalog).unwrap();
        source
            .create_node(&mut catalog, "Seed", BTreeMap::new())
            .unwrap();
        let head_path = fixture.head_path(fixture.main);
        fs::create_dir_all(head_path.parent().unwrap()).unwrap();
        let project_id = branch_id(90);
        let head = source
            .initialize_immutable_root_head(
                &fixture.objects,
                &head_path,
                *project_id.as_uuid().as_bytes(),
                *fixture.main.as_uuid().as_bytes(),
            )
            .unwrap();
        branch_catalog::initialize_catalog_file(&fixture.catalog_path, project_id, fixture.main)
            .unwrap();
        branch_catalog::bind_main_head_file(
            &fixture.catalog_path,
            project_id,
            fixture.main,
            *head.sealed_root.sha256.as_bytes(),
            head.logical_commit_epoch,
        )
        .unwrap();
        drop(source);
        fs::remove_dir_all(source_directory).unwrap();
        fixture
    }

    fn capture_project(&mut self, limit: usize) -> CapturedProject {
        let objects = self.project.join("branches/objects");
        std::fs::rename(&self.objects, &objects).unwrap();
        self.objects = objects;
        let files =
            crate::file_descriptors::ProjectFileDescriptors::acquire_existing(&self.project, limit)
                .unwrap();
        let selector =
            crate::branch_project::ProjectSelector::new(branch_id(90), self.main).unwrap();
        std::fs::write(self.project.join("manifest.hawdb"), selector.encode()).unwrap();
        crate::branch_project::ProjectMetadata::from_files(files)
            .unwrap()
            .into_capture()
    }

    fn head_path(&self, id: branch_catalog::BranchId) -> PathBuf {
        self.project
            .join("branches")
            .join(id.as_uuid().to_string())
            .join("branch.head")
    }

    pub(in crate::store) fn admit(
        &self,
        id: branch_catalog::BranchId,
        durability: DurabilityPolicy,
    ) -> AdmittedBranchStore {
        self.try_admit(id, durability, WalReplayConfig::default())
            .unwrap()
    }

    fn try_admit(
        &self,
        id: branch_catalog::BranchId,
        durability: DurabilityPolicy,
        replay_config: WalReplayConfig,
    ) -> std::result::Result<AdmittedBranchStore, BranchAdmissionError> {
        let catalog = branch_catalog::read_catalog(&self.catalog_path).unwrap();
        let record = catalog
            .branches
            .iter()
            .find(|branch| branch.id == id)
            .unwrap();
        GraphStore::admit_branch_from_head(BranchAdmissionRequest {
            catalog_path: &self.catalog_path,
            branch_id: id,
            expected_metadata_revision: record.metadata_revision,
            head_path: &self.head_path(id),
            immutable_store_root: &self.objects,
            durability,
            replay_config,
        })
    }

    fn try_seal(
        &self,
        id: branch_catalog::BranchId,
        epoch: u64,
        durability: DurabilityPolicy,
        replay_config: WalReplayConfig,
    ) -> std::result::Result<SealedBranchSource, BranchAdmissionError> {
        let catalog = branch_catalog::read_catalog(&self.catalog_path).unwrap();
        let record = catalog
            .branches
            .iter()
            .find(|record| record.id == id)
            .unwrap();
        GraphStore::seal_branch_from_head(
            BranchAdmissionRequest {
                catalog_path: &self.catalog_path,
                branch_id: id,
                expected_metadata_revision: record.metadata_revision,
                head_path: &self.head_path(id),
                immutable_store_root: &self.objects,
                durability,
                replay_config,
            },
            epoch,
        )
    }

    fn fork(&self, source: &AdmittedBranchStore, child: branch_catalog::BranchId, name: &str) {
        self.try_fork(source, child, name).unwrap();
    }

    fn try_fork(
        &self,
        source: &AdmittedBranchStore,
        child: branch_catalog::BranchId,
        name: &str,
    ) -> Result<branch_catalog::BranchCreateResult> {
        let head = source.head();
        let child_head = self.head_path(child);
        let child_wal = child_head.with_file_name(crate::artifact_files::wal_generation_file(
            head.active_wal.generation + 1,
        ));
        let parent =
            branch_catalog::BranchId::new(hawdb_core::Uuid::from_bytes(head.branch_id)).unwrap();
        source.store().create_isolated_branch_from_parent_head(
            &self.catalog_path,
            self.head_path(parent),
            &child_head,
            &child_wal,
            branch_catalog::CreateRequest {
                id: child,
                name: branch_catalog::BranchName::new(name).unwrap(),
                parent_id: parent,
                source_commit_epoch: source.store().commit_epoch(),
                base_root_digest: *head.sealed_root.sha256.as_bytes(),
                owner: None,
                request_key: format!("create-{name}"),
                request_fingerprint: *hawdb_integrity::sha256(name.as_bytes()).as_bytes(),
            },
        )
    }
}

impl Drop for BranchFixture {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.project);
    }
}

fn branch_id(value: u128) -> branch_catalog::BranchId {
    branch_catalog::BranchId::new(hawdb_core::Uuid::from_u128(value)).unwrap()
}

#[test]
fn captured_admission_locks_and_reads_original_uuid_before_refusing_replacement() {
    let mut fixture = BranchFixture::new();
    let project = fixture.capture_project(32);
    let catalog = branch_catalog::read_catalog(&fixture.catalog_path).unwrap();
    let revision = catalog
        .branches
        .iter()
        .find(|record| record.id == fixture.main)
        .unwrap()
        .metadata_revision;
    let directory = fixture
        .head_path(fixture.main)
        .parent()
        .unwrap()
        .to_path_buf();
    let moved = directory.with_extension("held");
    let original_head = std::fs::read(directory.join("branch.head")).unwrap();
    let original_catalog = std::fs::read(&fixture.catalog_path).unwrap();
    let source = directory.clone();
    let retained = moved.clone();
    AFTER_ADMISSION_BRANCH_CAPTURE.with(|hook| {
        *hook.borrow_mut() = Some(Box::new(move || {
            std::fs::rename(&source, &retained).unwrap();
            std::fs::create_dir(&source).unwrap();
            std::fs::write(
                source.join("branch.head"),
                b"replacement must not supply the head",
            )
            .unwrap();
        }));
    });
    let request = || CapturedBranchAdmissionRequest {
        project: &project,
        branch_id: fixture.main,
        expected_metadata_revision: revision,
        durability: DurabilityPolicy::default(),
        replay_config: WalReplayConfig {
            max_open_files: 32,
            strict_capacity_limit: true,
            ..Default::default()
        },
        read_only: false,
    };
    assert!(matches!(
        GraphStore::admit_captured_branch(request()),
        Err(BranchAdmissionError::IdentityMismatch(
            "captured branch directory was replaced"
        ))
    ));
    assert!(!directory
        .join(crate::ownership::DATABASE_DIRECTORY_LOCK_FILE)
        .exists());
    assert!(!directory.join("runtime").exists());
    assert!(!directory.join("data").exists());
    assert_eq!(
        std::fs::read(directory.join("branch.head")).unwrap(),
        b"replacement must not supply the head"
    );
    assert_eq!(
        std::fs::read(moved.join("branch.head")).unwrap(),
        original_head
    );
    assert_eq!(
        std::fs::read(&fixture.catalog_path).unwrap(),
        original_catalog
    );
    let metrics = project.file_descriptors().metrics();
    assert_eq!(
        (
            metrics.open,
            metrics.reserved,
            metrics.ownership_locks,
            metrics.admitted_runtimes
        ),
        (1, 0, 0, 0)
    );
    std::fs::remove_dir_all(&directory).unwrap();
    std::fs::rename(&moved, &directory).unwrap();
    let admitted = GraphStore::admit_captured_branch(request()).unwrap();
    assert_eq!(admitted.store().node_count_for_label(None), 2);
    drop(admitted);
}

#[test]
fn captured_active_wal_replay_refuses_replacement_without_reading_foreign_suffix() {
    let mut fixture = BranchFixture::new();
    let project = fixture.capture_project(32);
    let revision = project.metadata().unwrap().main().metadata_revision;
    let request = || CapturedBranchAdmissionRequest {
        project: &project,
        branch_id: fixture.main,
        expected_metadata_revision: revision,
        durability: DurabilityPolicy::default(),
        replay_config: WalReplayConfig {
            max_open_files: 32,
            strict_capacity_limit: true,
            ..Default::default()
        },
        read_only: false,
    };
    let (mut store, mut schema) = GraphStore::admit_captured_branch(request())
        .unwrap()
        .into_parts();
    store
        .create_node(&mut schema, "Seed", BTreeMap::new())
        .unwrap();
    drop(store);
    let head = branch_head::read_branch_head(&fixture.head_path(fixture.main)).unwrap();
    let directory = fixture
        .head_path(fixture.main)
        .parent()
        .unwrap()
        .to_path_buf();
    let wal = directory.join(crate::artifact_files::wal_generation_file(
        head.active_wal.generation,
    ));
    let moved = wal.with_extension("held");
    let original = std::fs::read(&wal).unwrap();
    let mut foreign = original[..crate::wal::frame::WAL_BINARY_FILE_HEADER_BYTES].to_vec();
    foreign.extend_from_slice(b"malformed foreign suffix");
    let replacement = foreign.clone();
    let from = wal.clone();
    let to = moved.clone();
    AFTER_ACTIVE_WAL_CAPTURE.with(|hook| {
        *hook.borrow_mut() = Some(Box::new(move || {
            std::fs::rename(&from, &to).unwrap();
            std::fs::write(&from, replacement).unwrap();
        }))
    });
    let head_before = std::fs::read(fixture.head_path(fixture.main)).unwrap();
    let catalog_before = std::fs::read(&fixture.catalog_path).unwrap();
    assert!(matches!(GraphStore::admit_captured_branch(request()),
        Err(BranchAdmissionError::Recovery(HawDBError::StorageIntegrity(message))) if message == "captured active WAL was replaced"));
    assert_eq!(std::fs::read(&moved).unwrap(), original);
    assert_eq!(std::fs::read(&wal).unwrap(), foreign);
    assert_eq!(
        std::fs::read(fixture.head_path(fixture.main)).unwrap(),
        head_before
    );
    assert_eq!(
        std::fs::read(&fixture.catalog_path).unwrap(),
        catalog_before
    );
    assert_eq!(project.file_descriptors().metrics().admitted_runtimes, 0);
    assert_eq!(project.file_descriptors().metrics().reserved, 0);
    std::fs::remove_file(&wal).unwrap();
    std::fs::rename(&moved, &wal).unwrap();
    let admitted = GraphStore::admit_captured_branch(request()).unwrap();
    assert_eq!(admitted.store().node_count_for_label(None), 3);
}

#[test]
fn captured_active_wal_writer_reuses_replayed_handle_across_sync_policies() {
    use std::io::{Seek, SeekFrom};
    for durability in [
        DurabilityPolicy::SyncOnEveryWrite,
        DurabilityPolicy::SyncOnCheckpoint,
    ] {
        let mut fixture = BranchFixture::new();
        let project = fixture.capture_project(32);
        let revision = project.metadata().unwrap().main().metadata_revision;
        let request = || CapturedBranchAdmissionRequest {
            project: &project,
            branch_id: fixture.main,
            expected_metadata_revision: revision,
            durability,
            replay_config: WalReplayConfig {
                max_open_files: 32,
                strict_capacity_limit: true,
                ..Default::default()
            },
            read_only: false,
        };
        let (mut store, mut schema) = GraphStore::admit_captured_branch(request())
            .unwrap()
            .into_parts();
        let durable = store.durable.as_ref().unwrap();
        assert!(durable.wal_append_owner.is_some());
        let wal = durable.wal_path.clone();
        let before = std::fs::read(&wal).unwrap();
        let mut handle = durable.wal_append_file.as_ref().unwrap().file();
        handle.seek(SeekFrom::Start(0)).unwrap();
        crate::store::set_wal_append_failpoint(crate::store::WalAppendFailure::PartialWrite);
        assert!(matches!(
            store.create_node(&mut schema, "Seed", BTreeMap::new()),
            Err(HawDBError::DiskCapacity(error))
                if error.kind == hawdb_core::error::DiskCapacityErrorKind::StorageFull
                && error.recovery == hawdb_core::error::DiskCapacityRecovery::RetryAfterSpaceAvailable
        ));
        store.ensure_usable().unwrap();
        assert_eq!(std::fs::read(&wal).unwrap(), before);
        let grouped = store.begin_wal_sync_group().unwrap();
        assert_eq!(grouped, durability == DurabilityPolicy::SyncOnEveryWrite);
        store
            .create_node(&mut schema, "Seed", BTreeMap::new())
            .unwrap();
        store
            .create_node(&mut schema, "Seed", BTreeMap::new())
            .unwrap();
        store.finish_wal_sync_group().unwrap();
        let mut source = store.checkpoint_source();
        let epoch = source
            .durable
            .as_mut()
            .unwrap()
            .synchronize_source_prefix()
            .unwrap();
        assert_eq!(epoch, store.commit_epoch());
        assert_eq!(store.durable.as_ref().unwrap().wal_append_open_count, 1);
        drop(source);
        drop(store);
        let reopened = GraphStore::admit_captured_branch(request()).unwrap();
        assert_eq!(reopened.store().node_count_for_label(None), 4);
    }
}

#[test]
fn captured_active_wal_writer_preserves_foreign_name_before_and_after_append_admission() {
    for (durability, grouped) in [
        (DurabilityPolicy::SyncOnEveryWrite, false),
        (DurabilityPolicy::SyncOnEveryWrite, true),
        (DurabilityPolicy::SyncOnCheckpoint, false),
    ] {
        for after_admission in [false, true] {
            let mut fixture = BranchFixture::new();
            let project = fixture.capture_project(32);
            let revision = project.metadata().unwrap().main().metadata_revision;
            let request = || CapturedBranchAdmissionRequest {
                project: &project,
                branch_id: fixture.main,
                expected_metadata_revision: revision,
                durability,
                replay_config: WalReplayConfig {
                    max_open_files: 32,
                    strict_capacity_limit: true,
                    ..Default::default()
                },
                read_only: false,
            };
            let (mut store, mut schema) = GraphStore::admit_captured_branch(request())
                .unwrap()
                .into_parts();
            if grouped {
                assert!(store.begin_wal_sync_group().unwrap());
            }
            let wal = store.durable.as_ref().unwrap().wal_path.clone();
            let saved = wal.with_extension("original");
            let before = std::fs::read(&wal).unwrap();
            let named = wal.clone();
            let original = saved.clone();
            let foreign = before.clone();
            let replace = move || {
                std::fs::rename(&named, original).unwrap();
                std::fs::write(named, foreign).unwrap();
            };
            if after_admission {
                super::super::durable::AFTER_CAPTURED_WAL_APPEND_OPEN
                    .with(|hook| *hook.borrow_mut() = Some(Box::new(replace)));
            } else {
                replace();
            }
            let result = store.create_node(&mut schema, "Seed", BTreeMap::new());
            assert!(
                matches!(result, Err(HawDBError::StorageIntegrity(message)) if message.contains("captured active WAL writer was replaced"))
            );
            assert!(store.ensure_usable().is_err());
            assert_eq!(std::fs::read(&wal).unwrap(), before);
            if after_admission {
                assert!(std::fs::metadata(&saved).unwrap().len() > before.len() as u64);
                let file = store
                    .durable
                    .as_ref()
                    .unwrap()
                    .wal_append_file
                    .as_ref()
                    .unwrap();
                assert!(file.file().matches_native_path(&saved).unwrap());
            } else {
                assert_eq!(std::fs::read(&saved).unwrap(), before);
            }
            drop(store);
            std::fs::remove_file(&wal).unwrap();
            std::fs::rename(saved, &wal).unwrap();
            let reopened = GraphStore::admit_captured_branch(request()).unwrap();
            // A complete write may recover despite its uncertain acknowledgment.
            assert_eq!(
                reopened.store().node_count_for_label(None),
                if after_admission { 3 } else { 2 }
            );
        }
    }
}

#[test]
fn captured_active_wal_writer_retains_original_file_after_uncertain_sync_failure() {
    let mut fixture = BranchFixture::new();
    let project = fixture.capture_project(32);
    let revision = project.metadata().unwrap().main().metadata_revision;
    let request = || CapturedBranchAdmissionRequest {
        project: &project,
        branch_id: fixture.main,
        expected_metadata_revision: revision,
        durability: DurabilityPolicy::default(),
        replay_config: WalReplayConfig {
            max_open_files: 32,
            strict_capacity_limit: true,
            ..Default::default()
        },
        read_only: false,
    };
    let (mut store, mut schema) = GraphStore::admit_captured_branch(request())
        .unwrap()
        .into_parts();
    let before = store.durable.as_ref().unwrap().wal_bytes;
    crate::store::set_wal_append_failpoint(crate::store::WalAppendFailure::Sync);
    assert!(matches!(
        store.create_node(&mut schema, "Seed", BTreeMap::new()),
        Err(HawDBError::StorageIntegrity(_))
    ));
    assert!(store.ensure_usable().is_err());
    let durable = store.durable.as_ref().unwrap();
    let file = durable
        .wal_append_file
        .as_ref()
        .expect("uncertain captured WAL must retain its original native file");
    assert!(file.file().matches_native_path(&durable.wal_path).unwrap());
    assert!(file.file().metadata().unwrap().len() > before);
    assert_eq!(durable.wal_bytes, before);
    drop(store);
    let reopened = GraphStore::admit_captured_branch(request()).unwrap();
    assert_eq!(reopened.store().node_count_for_label(None), 3);
}

#[test]
fn captured_active_wal_automatic_repair_retains_original_reader_and_complete_prefix() {
    let mut fixture = BranchFixture::new();
    let project = fixture.capture_project(32);
    let metadata = project.metadata().unwrap();
    let head = branch_head::read_branch_head(&fixture.head_path(fixture.main)).unwrap();
    let wal = fixture.head_path(fixture.main).parent().unwrap().join(
        crate::artifact_files::wal_generation_file(head.active_wal.generation),
    );
    let original = std::fs::read(&wal).unwrap();
    let mut torn = original.clone();
    torn.push(1);
    std::fs::write(&wal, torn).unwrap();
    let admitted = GraphStore::admit_captured_branch(CapturedBranchAdmissionRequest {
        project: &project,
        branch_id: fixture.main,
        expected_metadata_revision: metadata.main().metadata_revision,
        durability: DurabilityPolicy::default(),
        replay_config: WalReplayConfig {
            max_open_files: 32,
            strict_capacity_limit: true,
            recovery_mode: RecoveryMode::AutoRepairTornTail,
            ..Default::default()
        },
        read_only: false,
    })
    .unwrap();
    assert_eq!(admitted.store().node_count_for_label(None), 2);
    assert!(admitted.store().storage_recovery_report.torn_tail_repaired);
    assert_eq!(
        admitted
            .store()
            .storage_recovery_report
            .discarded_wal_tail_bytes,
        1
    );
    assert_eq!(std::fs::read(wal).unwrap(), original);
}

#[test]
fn captured_admission_keeps_metadata_exclusion_and_read_only_recovery() {
    let mut fixture = BranchFixture::new();
    let project = fixture.capture_project(32);
    let catalog = branch_catalog::read_catalog(&fixture.catalog_path).unwrap();
    let revision = catalog
        .branches
        .iter()
        .find(|record| record.id == fixture.main)
        .unwrap()
        .metadata_revision;
    let metadata_root = crate::file_io::SourceDirectory::capture(
        fixture.catalog_path.parent().unwrap(),
        &project.file_descriptors().io_context(),
    )
    .unwrap();
    let branches = metadata_root;
    let held = branch_catalog::CatalogMetadataLease::acquire_captured(&branches).unwrap();
    let request = || CapturedBranchAdmissionRequest {
        project: &project,
        branch_id: fixture.main,
        expected_metadata_revision: revision,
        durability: DurabilityPolicy::default(),
        replay_config: WalReplayConfig {
            max_open_files: 32,
            strict_capacity_limit: true,
            ..Default::default()
        },
        read_only: false,
    };
    let mut conflict = request();
    conflict.replay_config.max_open_files = 31;
    assert!(matches!(
        GraphStore::admit_captured_branch(conflict),
        Err(BranchAdmissionError::Recovery(HawDBError::FileDescriptors(
            hawdb_core::error::FileDescriptorError::ConfigurationConflict {
                configured: 32,
                requested: 31
            }
        )))
    ));
    assert!(matches!(
        GraphStore::admit_captured_branch(request()),
        Err(BranchAdmissionError::Busy("branch catalog metadata"))
    ));
    drop(held);
    drop(branches);
    for read_only in [false, true] {
        let mut request = request();
        request.read_only = read_only;
        request.replay_config.recovery_mode = RecoveryMode::Strict;
        let admitted = GraphStore::admit_captured_branch(request).unwrap();
        assert_eq!(admitted.store().node_count_for_label(None), 2);
        assert_eq!(
            admitted.head().branch_id,
            *fixture.main.as_uuid().as_bytes()
        );
        if read_only {
            let (mut store, schema) = admitted.into_parts();
            let selector = project.metadata().unwrap().selector();
            assert_read_only_maintenance(&mut store, &schema, selector, &fixture.project);
        }
    }
}

fn assert_read_only_maintenance(
    store: &mut GraphStore,
    schema: &Catalog,
    selector: crate::branch_project::ProjectSelector,
    path: &Path,
) {
    fn refused<T>(result: Result<T>, expected: &str) {
        let Err(HawDBError::ReadOnly { operation }) = result else {
            panic!("expected read-only refusal for {expected}");
        };
        assert_eq!(operation, expected);
    }
    refused(
        store.reclaim_branch_storage(Default::default()),
        "reclaim_branch_storage",
    );
    refused(
        store.reclaim_obsolete_generations(None),
        "reclaim_obsolete_generations",
    );
    refused(
        store.reserve_search_consumer_allocation("test", path),
        "reserve_search_consumer_allocation",
    );
    refused(
        store.prepare_search_consumer_reopen("test"),
        "prepare_search_consumer_reopen",
    );
    refused(
        store.prepare_search_consumer_cleanup("test", path),
        "prepare_search_consumer_cleanup",
    );
    refused(
        store.reserve_branch_project_identity(selector),
        "reserve_branch_project_identity",
    );
    refused(
        store.publish_branch_project_selector(selector),
        "publish_branch_project_selector",
    );
    refused(
        store.prepare_immutable_root_handoff(path),
        "prepare_immutable_root_handoff",
    );
    refused(
        store.initialize_immutable_root_head(path, path, [1; 16], [2; 16]),
        "initialize_immutable_root_head",
    );
    refused(
        store.replace_stable_id_mapping(Default::default()),
        "persist_stable_id_mapping",
    );
    refused(
        store.ensure_stable_id_mapping(&BTreeSet::new(), &BTreeSet::new()),
        "persist_stable_id_mapping",
    );
    refused(
        store.compact_relational_row_pages(schema, None, Default::default(), &Default::default()),
        "compact_relational_row_pages",
    );
    refused(
        store.compact_relational_overflow(schema, None, Default::default(), &Default::default()),
        "compact_relational_overflow",
    );
    refused(
        store.synchronize_source_prefix(),
        "synchronize_source_prefix",
    );
    store.ensure_usable().unwrap();
    store.ensure_writes_allowed().unwrap();
}

#[test]
fn captured_admission_revalidates_original_catalog_before_installing_runtime() {
    let mut fixture = BranchFixture::new();
    let project = fixture.capture_project(32);
    let mut changed = branch_catalog::read_catalog(&fixture.catalog_path).unwrap();
    let record = changed
        .branches
        .iter_mut()
        .find(|record| record.id == fixture.main)
        .unwrap();
    let revision = record.metadata_revision;
    record.metadata_revision += 1;
    changed.revision += 1;
    let head_path = fixture.head_path(fixture.main);
    let original_head = std::fs::read(&head_path).unwrap();
    let mut recovered = false;
    let result = GraphStore::admit_branch_from_project_with_revalidation(
        BranchAdmissionRequest {
            catalog_path: &fixture.catalog_path,
            branch_id: fixture.main,
            expected_metadata_revision: revision,
            head_path: &head_path,
            immutable_store_root: &fixture.objects,
            durability: DurabilityPolicy::default(),
            replay_config: WalReplayConfig {
                max_open_files: 32,
                strict_capacity_limit: true,
                ..Default::default()
            },
        },
        Some(&project),
        false,
        false,
        || {
            recovered = true;
            branch_catalog::write_catalog(&fixture.catalog_path, &changed).unwrap();
        },
        |runtime| {
            std::fs::remove_dir_all(runtime).unwrap();
        },
    );
    assert!(recovered);
    assert!(
        matches!(result, Err(BranchAdmissionError::StaleMetadataRevision { expected, actual }) if expected == revision && actual == revision + 1)
    );
    assert_eq!(std::fs::read(head_path).unwrap(), original_head);
    assert!(!fixture
        .project
        .join("branches")
        .join(fixture.main.as_uuid().to_string())
        .join("runtime")
        .exists());
    assert_eq!(project.file_descriptors().metrics().admitted_runtimes, 0);
}

#[test]
fn admission_rejects_a_catalog_publication_after_target_recovery() {
    let fixture = BranchFixture::new();
    let mut source = fixture.admit(fixture.main, DurabilityPolicy::default());
    let source_head = *source.head();
    let child = branch_id(2);
    fixture.fork(&source, child, "child");
    let catalog = branch_catalog::read_catalog(&fixture.catalog_path).unwrap();
    let revision = catalog
        .branches
        .iter()
        .find(|record| record.id == child)
        .unwrap()
        .metadata_revision;
    let head_path = fixture.head_path(child);
    let publish_path = fixture.catalog_path.clone();
    let target_directory = head_path.parent().unwrap().to_path_buf();
    let mut recovered = false;
    let result = GraphStore::admit_branch_from_head_with_revalidation(
        BranchAdmissionRequest {
            catalog_path: &fixture.catalog_path,
            branch_id: child,
            expected_metadata_revision: revision,
            head_path: &head_path,
            immutable_store_root: &fixture.objects,
            durability: DurabilityPolicy::default(),
            replay_config: WalReplayConfig::default(),
        },
        false,
        false,
        || {
            recovered = true;
            std::thread::spawn(move || {
                assert!(matches!(
                    DatabaseDirectoryLease::acquire(&target_directory),
                    Err(DatabaseDirectoryLeaseError::AlreadyOpen)
                ));
                let metadata =
                    branch_catalog::CatalogMetadataLease::acquire(publish_path.parent().unwrap())
                        .unwrap();
                drop(metadata);
                let mut catalog = branch_catalog::read_catalog(&publish_path).unwrap();
                catalog
                    .rename(
                        child,
                        revision,
                        branch_catalog::BranchName::new("renamed").unwrap(),
                    )
                    .unwrap();
                branch_catalog::write_catalog(&publish_path, &catalog).unwrap();
            })
            .join()
            .unwrap();
        },
        |runtime| fs::remove_dir_all(runtime).unwrap(),
    );
    assert!(
        recovered,
        "publication must occur after the target has recovered"
    );
    assert!(
        matches!(result, Err(BranchAdmissionError::StaleMetadataRevision { expected, actual }) if expected == revision && actual == revision + 1)
    );
    assert_eq!(*source.head(), source_head);
    let (store, schema) = source.store_and_catalog_mut();
    store
        .create_node(schema, "SourceAfterReject", BTreeMap::new())
        .unwrap();
    assert_eq!(store.node_count_for_label(None), 3);
    let retried = fixture.admit(child, DurabilityPolicy::default());
    assert_eq!(retried.store().node_count_for_label(None), 2);
}

#[test]
fn late_catalog_failure_keeps_uuid_owner_through_internal_cleanup_and_retries() {
    use crate::file_descriptors::ProjectFileDescriptors;
    use std::cell::{Cell, RefCell};
    let fixture = BranchFixture::new();
    let files =
        ProjectFileDescriptors::acquire_existing_with_capacity_limit(&fixture.project, 32, true)
            .unwrap();
    let config = WalReplayConfig {
        max_open_files: 32,
        strict_capacity_limit: true,
        ..Default::default()
    };
    let mut source = fixture
        .try_admit(fixture.main, DurabilityPolicy::default(), config)
        .unwrap();
    let source_head = *source.head();
    let child = branch_id(2);
    fixture.fork(&source, child, "late-fd-refusal");
    let catalog = branch_catalog::read_catalog(&fixture.catalog_path).unwrap();
    let revision = catalog
        .branches
        .iter()
        .find(|record| record.id == child)
        .unwrap()
        .metadata_revision;
    let head_path = fixture.head_path(child);
    let target = head_path.parent().unwrap();
    let catalog_before = std::fs::read(&fixture.catalog_path).unwrap();
    let head_before = std::fs::read(&head_path).unwrap();
    let blocked = RefCell::new(Vec::new());
    let recovered = Cell::new(false);
    let cleaned = Cell::new(false);
    let result = GraphStore::admit_branch_from_head_with_revalidation(
        BranchAdmissionRequest {
            catalog_path: &fixture.catalog_path,
            branch_id: child,
            expected_metadata_revision: revision,
            head_path: &head_path,
            immutable_store_root: &fixture.objects,
            durability: DurabilityPolicy::default(),
            replay_config: config,
        },
        false,
        false,
        || {
            recovered.set(true);
            let context = files.io_context();
            let mut options = crate::file_io::OpenOptions::new();
            options.read(true);
            for _ in files.metrics().open..32 {
                blocked
                    .borrow_mut()
                    .push(context.open(&options, &fixture.catalog_path).unwrap());
            }
            assert_eq!(files.metrics().open, 32);
            std::fs::write(&fixture.catalog_path, b"invalid catalog after recovery").unwrap();
        },
        |runtime| {
            blocked.borrow_mut().clear();
            std::fs::write(&fixture.catalog_path, &catalog_before).unwrap();
            assert!(matches!(
                DatabaseDirectoryLease::acquire(target),
                Err(DatabaseDirectoryLeaseError::AlreadyOpen)
            ));
            assert_eq!(
                std::fs::read(&fixture.catalog_path).unwrap(),
                catalog_before
            );
            assert_eq!(std::fs::read(&head_path).unwrap(), head_before);
            fs::remove_dir_all(runtime).unwrap();
            cleaned.set(true);
        },
    );
    assert!(recovered.get() && cleaned.get());
    assert!(matches!(result, Err(BranchAdmissionError::Catalog(_))));
    assert!(!target.join("runtime").exists());
    assert_eq!(files.metrics().reserved, 0);
    assert_eq!(*source.head(), source_head);
    let (store, schema) = source.store_and_catalog_mut();
    store
        .create_node(schema, "AfterRefusal", BTreeMap::new())
        .unwrap();
    assert_eq!(store.node_count_for_label(None), 3);
    let retried = fixture
        .try_admit(child, DurabilityPolicy::default(), config)
        .unwrap();
    assert_eq!(retried.store().node_count_for_label(None), 2);
    assert!(files.metrics().high_water > 32);
    drop((retried, source));
    let remaining = files.metrics();
    assert_eq!(remaining.ownership_locks, 0);
    assert_eq!(remaining.mutable_wals, 0);
    assert_eq!(remaining.transient_handles, 0);
    assert_eq!(remaining.open, remaining.cached_handles);
    crate::file_descriptors::DescriptorCache::evict_idle(
        files.immutable_handles.as_ref(),
        usize::MAX,
    );
    assert_eq!(files.metrics().open, 0);
    assert_eq!(files.metrics().reserved, 0);
}

#[test]
fn admission_keeps_the_child_snapshot_while_its_parent_advances() {
    for durability in [
        DurabilityPolicy::SyncOnEveryWrite,
        DurabilityPolicy::SyncOnCheckpoint,
    ] {
        let fixture = BranchFixture::new();
        let mut source = fixture.admit(fixture.main, durability);
        write_schema_and_graph(&mut source);
        let (store, schema) = source.store_and_catalog_mut();
        store.checkpoint(schema).unwrap();
        let expected_schema = source
            .store()
            .relational_state()
            .table_schema("messages")
            .unwrap()
            .clone();
        let expected_epoch = source.store().commit_epoch();
        source
            .store_mut()
            .seal_admitted_branch(expected_epoch)
            .unwrap();
        let source_head = *source.head();
        let child = branch_id(2);
        fixture.fork(&source, child, "child");
        let catalog = branch_catalog::read_catalog(&fixture.catalog_path).unwrap();
        let revision = catalog
            .branches
            .iter()
            .find(|record| record.id == child)
            .unwrap()
            .metadata_revision;
        let head_path = fixture.head_path(child);
        let child_head = fs::read(&head_path).unwrap();
        let mut advanced = false;
        let admitted = GraphStore::admit_branch_from_head_with_revalidation(
            BranchAdmissionRequest {
                catalog_path: &fixture.catalog_path,
                branch_id: child,
                expected_metadata_revision: revision,
                head_path: &head_path,
                immutable_store_root: &fixture.objects,
                durability,
                replay_config: WalReplayConfig::default(),
            },
            false,
            false,
            || {
                std::thread::scope(|scope| {
                    scope.spawn(|| {
                        write_row(&mut source, "source-only-during-admission");
                        let (store, schema) = source.store_and_catalog_mut();
                        store
                            .create_node(schema, "SourceAfterChildRecovery", BTreeMap::new())
                            .unwrap();
                        store.checkpoint(schema).unwrap();
                    });
                });
                advanced = true;
            },
            |runtime| fs::remove_dir_all(runtime).unwrap(),
        )
        .unwrap();
        assert!(advanced);
        assert_ne!(*source.head(), source_head);
        assert!(source.store().commit_epoch() > expected_epoch);
        assert_eq!(source.store().relational_state().row_count("messages"), 2);
        assert_eq!(source.store().node_count_for_label(None), 4);
        assert_eq!(admitted.store().commit_epoch(), expected_epoch);
        assert_eq!(
            admitted.store().relational_state().table_schema("messages"),
            Some(&expected_schema)
        );
        assert_eq!(admitted.store().relational_state().row_count("messages"), 1);
        assert_eq!(admitted.store().node_count_for_label(None), 3);
        assert_eq!(fs::read(&head_path).unwrap(), child_head);
        drop(admitted);
        drop(source);
        let child = fixture.admit(child, durability);
        let source = fixture.admit(fixture.main, durability);
        assert_eq!(child.store().commit_epoch(), expected_epoch);
        assert_eq!(
            child.store().relational_state().table_schema("messages"),
            Some(&expected_schema)
        );
        assert_eq!(child.store().relational_state().row_count("messages"), 1);
        assert_eq!(child.store().node_count_for_label(None), 3);
        assert_eq!(source.store().relational_state().row_count("messages"), 2);
        assert_eq!(source.store().node_count_for_label(None), 4);
    }
}

fn write_schema_and_graph(branch: &mut AdmittedBranchStore) {
    let table = RelationalTableSchema {
        materialized_view: None,
        name: "messages".into(),
        columns: vec![RelationalColumnSchema {
            name: "body".into(),
            scalar_type: RelationalScalarType::Text,
            nullable: false,
            default: None,
        }],
        primary_key: vec!["body".into()],
        unique_constraints: vec![],
        foreign_keys: vec![],
        indexes: vec![],
    };
    let (store, catalog) = branch.store_and_catalog_mut();
    store
        .commit_mutations_and_relational(
            catalog,
            vec![GraphMutation::CreateNode {
                label: "Marker".into(),
                properties: BTreeMap::new(),
            }],
            RelationalTransaction {
                writes: vec![
                    RelationalWrite::CreateTable(table),
                    RelationalWrite::Insert {
                        table: "messages".into(),
                        rows: vec![RelationalRow::new(vec![RelationalValue::Text(
                            "payload".repeat(1_024),
                        )])],
                        mode: RelationalInsertMode::Error,
                    },
                ],
            },
            MutationLimits::default(),
        )
        .unwrap();
}

#[path = "../tests/alias_mount_rename.rs"]
mod alias_mount_rename;
#[path = "../tests/branch_wal_reclamation.rs"]
mod branch_wal_reclamation;
#[path = "../tests/object_reclamation.rs"]
mod object_reclamation;
#[path = "../tests/unpublished_block_publication.rs"]
mod unpublished_block_publication;
#[path = "../tests/writes_fence_branch.rs"]
mod writes_fence_branch;

fn write_row(branch: &mut AdmittedBranchStore, body: &str) {
    let (store, catalog) = branch.store_and_catalog_mut();
    store
        .commit_relational_transaction(
            catalog,
            RelationalTransaction {
                writes: vec![RelationalWrite::Insert {
                    table: "messages".into(),
                    rows: vec![RelationalRow::new(vec![RelationalValue::Text(body.into())])],
                    mode: RelationalInsertMode::Error,
                }],
            },
        )
        .unwrap();
}

#[test]
fn closed_source_seal_reuses_checkpoint_without_materialization_and_pins_child_creation() {
    for durability in [
        DurabilityPolicy::SyncOnEveryWrite,
        DurabilityPolicy::SyncOnCheckpoint,
    ] {
        let fixture = BranchFixture::new();
        let mut main = fixture.admit(fixture.main, durability);
        write_schema_and_graph(&mut main);
        let (store, catalog) = main.store_and_catalog_mut();
        store.checkpoint(catalog).unwrap();
        let checkpoint_head = *main.head();
        write_row(&mut main, &"private-body".repeat(4096));
        let epoch = main.store().commit_epoch();
        drop(main);
        let directory = fixture
            .head_path(fixture.main)
            .parent()
            .unwrap()
            .to_path_buf();
        fs::remove_dir_all(directory.join("data")).unwrap();
        fs::remove_dir_all(directory.join("runtime")).unwrap();
        fs::write(directory.join("runtime"), b"must not materialize").unwrap();
        let candidate = directory.join(crate::artifact_files::wal_generation_file(
            checkpoint_head.active_wal.generation + 1,
        ));
        fs::write(&candidate, b"interrupted publication evidence").unwrap();
        let source = fixture
            .try_seal(fixture.main, epoch, durability, WalReplayConfig::default())
            .unwrap();
        assert_eq!(source.head().logical_commit_epoch, epoch);
        assert_eq!(
            source.head().active_wal.generation,
            checkpoint_head.active_wal.generation + 2
        );
        assert!(!directory.join("data").exists());
        assert_eq!(
            fs::read(directory.join("runtime")).unwrap(),
            b"must not materialize"
        );
        assert_eq!(
            fs::read(&candidate).unwrap(),
            b"interrupted publication evidence"
        );
        assert!(matches!(
            fixture.try_admit(fixture.main, durability, WalReplayConfig::default()),
            Err(BranchAdmissionError::Lease(
                DatabaseDirectoryLeaseError::AlreadyOpen
            ))
        ));
        let objects = ImmutableObjectStore::open(&fixture.objects).unwrap();
        let before =
            SealedRoot::decode(&objects.read(checkpoint_head.sealed_root).unwrap()).unwrap();
        let after = SealedRoot::decode(&objects.read(source.head().sealed_root).unwrap()).unwrap();
        assert_eq!(after.checkpoint_references, before.checkpoint_references);
        assert_eq!(after.checkpoint_bindings, before.checkpoint_bindings);
        assert_eq!(after.durable_manifest, before.durable_manifest);
        let child = branch_id(2);
        source
            .create_child(
                &fixture.head_path(child),
                &fixture.head_path(child).with_file_name(
                    crate::artifact_files::wal_generation_file(
                        source.head().active_wal.generation + 1,
                    ),
                ),
                branch_catalog::CreateRequest {
                    id: child,
                    name: branch_catalog::BranchName::new("cheap-child").unwrap(),
                    parent_id: fixture.main,
                    source_commit_epoch: epoch,
                    base_root_digest: *source.head().sealed_root.sha256.as_bytes(),
                    owner: None,
                    request_key: "cheap-child-request".into(),
                    request_fingerprint: [7; 32],
                },
            )
            .unwrap();
        drop(source);
        fs::remove_dir_all(&directory).unwrap();
        let child = fixture.admit(child, durability);
        assert_eq!(child.store().commit_epoch(), epoch);
        assert_eq!(child.store().relational_state().row_count("messages"), 2);
        assert_eq!(child.store().node_count_for_label(None), 3);
    }
}

#[test]
fn closed_source_seal_excludes_gc_before_publishing_its_wal_and_root() {
    for durability in [
        DurabilityPolicy::SyncOnEveryWrite,
        DurabilityPolicy::SyncOnCheckpoint,
    ] {
        let fixture = BranchFixture::new();
        let mut main = fixture.admit(fixture.main, durability);
        write_schema_and_graph(&mut main);
        let (store, catalog) = main.store_and_catalog_mut();
        store.checkpoint(catalog).unwrap();
        let old_head = *main.head();
        write_row(&mut main, "closed-source-wal");
        let epoch = main.store().commit_epoch();
        drop(main);
        let catalog = branch_catalog::read_catalog(&fixture.catalog_path).unwrap();
        let record = catalog
            .branches
            .iter()
            .find(|record| record.id == fixture.main)
            .unwrap();
        let mut checked = false;
        let source = GraphStore::seal_branch_from_head_with_revalidation(
            BranchAdmissionRequest {
                catalog_path: &fixture.catalog_path,
                branch_id: fixture.main,
                expected_metadata_revision: record.metadata_revision,
                head_path: &fixture.head_path(fixture.main),
                immutable_store_root: &fixture.objects,
                durability,
                replay_config: WalReplayConfig::default(),
            },
            epoch,
            || {
                // Pause the real seal before publishing immutable objects.
                // A GC on another thread must fail to enter mark/sweep.
                // No timeout or scheduling assumption establishes exclusion.
                let project = fixture.catalog_path.parent().unwrap().to_owned();
                let error = std::thread::spawn(move || {
                    branch_catalog::CatalogMetadataLease::acquire(&project)
                        .unwrap_err()
                        .kind()
                })
                .join()
                .unwrap();
                assert_eq!(error, std::io::ErrorKind::WouldBlock);
                assert_eq!(
                    branch_head::read_branch_head(&fixture.head_path(fixture.main)).unwrap(),
                    old_head
                );
                checked = true;
            },
        )
        .unwrap();
        assert!(checked);
        let head = *source.head();
        assert_ne!(head.sealed_root, old_head.sealed_root);
        let _metadata = branch_catalog::CatalogMetadataLease::acquire_blocking(
            fixture.catalog_path.parent().unwrap(),
        )
        .unwrap();
        let mut objects = ImmutableObjectStore::open(&fixture.objects).unwrap();
        let inventory = objects.inventory(100_000, 1024 * 1024 * 1024).unwrap();
        objects
            .reclaim_unreachable(
                &inventory.objects,
                &[old_head.sealed_root, head.sealed_root],
            )
            .unwrap();
        let root = SealedRoot::decode(&objects.read(head.sealed_root).unwrap()).unwrap();
        assert_eq!(root.commit_epoch, epoch);
        assert!(!root.sealed_wals.is_empty());
        for wal in &root.sealed_wals {
            objects.read(wal.object).unwrap();
        }
        drop(_metadata);
        drop(source);
        let reopened = fixture.admit(fixture.main, durability);
        assert_eq!(reopened.store().commit_epoch(), epoch);
        assert_eq!(reopened.store().relational_state().row_count("messages"), 2);
        assert_eq!(reopened.store().node_count_for_label(None), 3);
    }
}

#[test]
fn closed_source_seal_rejections_preserve_head_catalog_and_wal_evidence() {
    for durability in [
        DurabilityPolicy::SyncOnEveryWrite,
        DurabilityPolicy::SyncOnCheckpoint,
    ] {
        let fixture = BranchFixture::new();
        let mut main = fixture.admit(fixture.main, durability);
        write_schema_and_graph(&mut main);
        let epoch = main.store().commit_epoch();
        let head = *main.head();
        assert!(matches!(
            fixture.try_seal(fixture.main, epoch, durability, WalReplayConfig::default()),
            Err(BranchAdmissionError::Lease(
                DatabaseDirectoryLeaseError::AlreadyOpen
            ))
        ));
        drop(main);
        let head_path = fixture.head_path(fixture.main);
        let directory = head_path.parent().unwrap();
        let wal_path = directory.join(crate::artifact_files::wal_generation_file(
            head.active_wal.generation,
        ));
        let original_head = fs::read(&head_path).unwrap();
        let original_catalog = fs::read(&fixture.catalog_path).unwrap();
        let original_wal = fs::read(&wal_path).unwrap();
        assert!(matches!(
            fixture.try_seal(
                fixture.main,
                epoch - 1,
                durability,
                WalReplayConfig::default()
            ),
            Err(BranchAdmissionError::Recovery(HawDBError::Semantic(_)))
        ));
        assert!(fixture
            .try_seal(
                fixture.main,
                epoch,
                durability,
                WalReplayConfig {
                    max_entries: Some(0),
                    ..WalReplayConfig::default()
                }
            )
            .is_err());
        assert!(fixture
            .try_seal(
                fixture.main,
                epoch,
                durability,
                WalReplayConfig {
                    max_bytes: Some(1),
                    ..WalReplayConfig::default()
                }
            )
            .is_err());
        let objects = ImmutableObjectStore::open(&fixture.objects).unwrap();
        let root = SealedRoot::decode(&objects.read(head.sealed_root).unwrap()).unwrap();
        assert!(matches!(
            fixture.try_seal(
                fixture.main,
                epoch,
                durability,
                WalReplayConfig {
                    max_branch_sealed_wal_intervals: root.sealed_wals.len(),
                    ..WalReplayConfig::default()
                }
            ),
            Err(BranchAdmissionError::SealedWalLimit { .. })
        ));
        assert_eq!(fs::read(&wal_path).unwrap(), original_wal);
        let successor = directory.join(crate::artifact_files::wal_generation_file(
            head.active_wal.generation + 1,
        ));
        assert!(!successor.exists());
        let mut torn = original_wal;
        torn.push(0xff);
        fs::write(&wal_path, &torn).unwrap();
        assert!(matches!(
            fixture.try_seal(fixture.main, epoch, durability, WalReplayConfig::default()),
            Err(BranchAdmissionError::Recovery(_))
        ));
        assert_eq!(fs::read(&wal_path).unwrap(), torn);
        assert_eq!(fs::read(&head_path).unwrap(), original_head);
        assert_eq!(fs::read(&fixture.catalog_path).unwrap(), original_catalog);
        assert!(!successor.exists());
    }
}

#[test]
fn branch_checkpoint_preserves_schema_data_and_private_wal_after_reopen() {
    for durability in [
        DurabilityPolicy::SyncOnEveryWrite,
        DurabilityPolicy::SyncOnCheckpoint,
    ] {
        let fixture = BranchFixture::new();
        let main = fixture.admit(fixture.main, durability);
        fixture.fork(&main, branch_id(2), "child");
        fixture.fork(&main, branch_id(3), "sibling");
        let mut child = fixture.admit(branch_id(2), durability);
        let initial_head = *child.head();
        let initial_catalog = fs::read(&fixture.catalog_path).unwrap();
        write_schema_and_graph(&mut child);
        assert_eq!(
            *child.head(),
            initial_head,
            "ordinary commits append the private WAL"
        );
        drop(child);
        let mut child = fixture.admit(branch_id(2), durability);
        assert_eq!(child.store().node_count_for_label(None), 3);
        assert_eq!(child.store().relational_state().row_count("messages"), 1);
        let (store, catalog) = child.store_and_catalog_mut();
        store.checkpoint(catalog).unwrap();
        assert!(child.head().physical_generation > initial_head.physical_generation);
        assert_eq!(
            child.head().logical_commit_epoch,
            child.store().commit_epoch()
        );
        let branch_directory = fixture
            .head_path(branch_id(2))
            .parent()
            .unwrap()
            .to_path_buf();
        assert_eq!(
            child.store().durable.as_ref().unwrap().wal_path.parent(),
            Some(branch_directory.as_path())
        );
        assert_eq!(
            fs::read(&fixture.catalog_path).unwrap(),
            initial_catalog,
            "lineage stays immutable"
        );
        write_row(&mut child, "after-checkpoint");
        let expected_epoch = child.store().commit_epoch();
        drop(child);
        let child = fixture.admit(branch_id(2), durability);
        assert_eq!(child.store().commit_epoch(), expected_epoch);
        assert_eq!(child.store().relational_state().row_count("messages"), 2);
        assert_eq!(child.store().node_count_for_label(None), 3);
        assert!(main
            .store()
            .relational_state()
            .table_schema("messages")
            .is_none());
        let sibling = fixture.admit(branch_id(3), durability);
        assert_eq!(sibling.store().node_count_for_label(None), 2);
        assert!(sibling
            .store()
            .relational_state()
            .table_schema("messages")
            .is_none());
    }
}

/// Branch-root stores publish through their head's sealed root and keep
/// no local manifest; discarding the published generation is refused
/// there too (#2081).
#[test]
fn branch_root_discard_refuses_the_published_generation() {
    let fixture = BranchFixture::new();
    let mut main = fixture.admit(fixture.main, DurabilityPolicy::SyncOnEveryWrite);
    write_schema_and_graph(&mut main);
    {
        let (store, catalog) = main.store_and_catalog_mut();
        store.checkpoint(catalog).unwrap();
    }
    let durable = main.store().durable.as_ref().unwrap();
    assert!(!durable.root_path.join(MANIFEST_FILE).exists());
    let published = durable
        .branch_runtime
        .as_ref()
        .unwrap()
        .published_manifest()
        .unwrap();
    let generation = published.checkpoint_generation.unwrap();
    let checkpoint = durable
        .root_path
        .join(crate::artifact_files::checkpoint_generation_file(
            generation,
        ));
    assert!(checkpoint.exists());
    let error = durable
        .discard_prepared_checkpoint(generation, &durable.root_path.join("absent-staging"))
        .unwrap_err();
    assert!(
        matches!(error, HawDBError::StorageIntegrity(_)),
        "{error:?}"
    );
    assert!(checkpoint.exists());
    let nodes = main.store().node_count_for_label(None);
    drop(main);
    let main = fixture.admit(fixture.main, DurabilityPolicy::SyncOnEveryWrite);
    assert_eq!(main.store().node_count_for_label(None), nodes);
}

fn sealed_roots(fixture: &BranchFixture) -> std::collections::BTreeSet<String> {
    fs::read_dir(fixture.objects.join("objects/sealed-root"))
        .unwrap()
        .map(|entry| entry.unwrap().file_name().into_string().unwrap())
        .collect()
}

/// The single sealed root added since `before`, and its object closure.
fn new_root_closure(
    fixture: &BranchFixture,
    before: &std::collections::BTreeSet<String>,
) -> (String, Vec<ObjectReference>) {
    let after = sealed_roots(fixture);
    let added: Vec<_> = after.difference(before).cloned().collect();
    assert_eq!(added.len(), 1, "{added:?}");
    let objects = ImmutableObjectStore::open(&fixture.objects).unwrap();
    let bytes = fs::read(fixture.objects.join("objects/sealed-root").join(&added[0])).unwrap();
    let root = SealedRoot::decode(&bytes).unwrap();
    let mut closure = vec![root.durable_manifest];
    closure.extend(root.checkpoint_references.iter().copied());
    closure.extend(root.sealed_wals.iter().map(|wal| wal.object));
    for reference in &closure {
        objects.verify_stored(*reference).unwrap();
    }
    (added[0].clone(), closure)
}

fn prepare(branch: &AdmittedBranchStore) -> crate::store::CheckpointCandidate {
    branch
        .store()
        .checkpoint_source()
        .prepare_checkpoint_candidate(branch.catalog())
        .unwrap()
        .unwrap()
}

/// A discard's object pass (#2081) marks every registered in-progress
/// root: candidate B, prepared on another admitted branch, keeps its
/// whole closure while candidate A's discard sweeps, and B then
/// publishes and reopens normally.
#[test]
fn discard_sweep_keeps_another_branch_candidate_in_progress() {
    let fixture = BranchFixture::new();
    let mut main = fixture.admit(fixture.main, DurabilityPolicy::SyncOnEveryWrite);
    write_schema_and_graph(&mut main);
    {
        let (store, catalog) = main.store_and_catalog_mut();
        store.checkpoint(catalog).unwrap();
    }
    fixture.fork(&main, branch_id(2), "child");
    let mut child = fixture.admit(branch_id(2), DurabilityPolicy::SyncOnEveryWrite);
    write_row(&mut child, "child-before");
    let roots = sealed_roots(&fixture);
    let mut b = prepare(&child);
    let (b_root, b_closure) = new_root_closure(&fixture, &roots);
    write_row(&mut child, "child-during");
    write_row(&mut main, "main-discarded");
    let roots = sealed_roots(&fixture);
    let a = prepare(&main);
    let (a_root, _) = new_root_closure(&fixture, &roots);
    drop(a);
    let held = main.store().reclaim_discarded_checkpoint_objects();
    assert!(held.is_some(), "the pass ran under the metadata lock");
    let remaining = sealed_roots(&fixture);
    assert!(
        !remaining.contains(&a_root),
        "A's unpublished root was swept"
    );
    assert!(remaining.contains(&b_root));
    let objects = ImmutableObjectStore::open(&fixture.objects).unwrap();
    for reference in &b_closure {
        objects
            .verify_stored(*reference)
            .unwrap_or_else(|error| panic!("B lost {reference:?}: {error}"));
    }
    {
        let (store, catalog) = child.store_and_catalog_mut();
        b.catch_up(store).unwrap();
        b.finish_catch_up().unwrap();
        *catalog = store
            .publish_checkpoint_candidate(&mut b, None, &Default::default())
            .unwrap();
    }
    drop(b);
    let rows = child.store().relational_state().row_count("messages");
    drop(child);
    let child = fixture.admit(branch_id(2), DurabilityPolicy::SyncOnEveryWrite);
    assert_eq!(child.store().relational_state().row_count("messages"), rows);
    assert_eq!(rows, 3);
    assert_eq!(main.store().relational_state().row_count("messages"), 2);
}

/// An active branch owner without a root registry cannot describe its
/// in-progress roots, so a discard's pass defers entirely (retryable
/// debt) and sweeps only once that owner is gone.
#[test]
fn discard_sweep_defers_for_an_unregistered_active_owner() {
    let fixture = BranchFixture::new();
    let mut main = fixture.admit(fixture.main, DurabilityPolicy::SyncOnEveryWrite);
    write_schema_and_graph(&mut main);
    {
        let (store, catalog) = main.store_and_catalog_mut();
        store.checkpoint(catalog).unwrap();
    }
    fixture.fork(&main, branch_id(2), "child");
    // A lease on the child branch directory with no root registry.
    let unregistered =
        DatabaseDirectoryLease::acquire(fixture.head_path(branch_id(2)).parent().unwrap()).unwrap();
    write_row(&mut main, "main-discarded");
    let roots = sealed_roots(&fixture);
    let a = prepare(&main);
    let (a_root, _) = new_root_closure(&fixture, &roots);
    drop(a);
    assert!(main
        .store()
        .reclaim_discarded_checkpoint_objects()
        .is_none());
    assert!(sealed_roots(&fixture).contains(&a_root));
    let durable = main.store().durable.as_ref().unwrap();
    assert!(durable.generation_reclamation_debt().objects.retry_required);
    drop(unregistered);
    assert!(main
        .store()
        .reclaim_discarded_checkpoint_objects()
        .is_some());
    assert!(!sealed_roots(&fixture).contains(&a_root));
    assert!(
        !main
            .store()
            .durable
            .as_ref()
            .unwrap()
            .generation_reclamation_debt()
            .objects
            .retry_required
    );
}

fn write_checkpoint_candidate_schema(branch: &mut AdmittedBranchStore) {
    let table = RelationalTableSchema {
        materialized_view: None,
        name: "messages".into(),
        columns: ["id", "body"]
            .into_iter()
            .map(|name| RelationalColumnSchema {
                name: name.into(),
                scalar_type: RelationalScalarType::Text,
                nullable: false,
                default: None,
            })
            .collect(),
        primary_key: vec!["id".into()],
        unique_constraints: vec![],
        foreign_keys: vec![],
        indexes: vec![],
    };
    let (store, catalog) = branch.store_and_catalog_mut();
    store
        .commit_mutations_and_relational(
            catalog,
            vec![GraphMutation::CreateNode {
                label: "Marker".into(),
                properties: BTreeMap::new(),
            }],
            RelationalTransaction {
                writes: vec![
                    RelationalWrite::CreateTable(table),
                    RelationalWrite::Insert {
                        table: "messages".into(),
                        rows: vec![RelationalRow::new(vec![
                            RelationalValue::Text("base".into()),
                            RelationalValue::Text("payload".repeat(1024)),
                        ])],
                        mode: RelationalInsertMode::Error,
                    },
                ],
            },
            MutationLimits::default(),
        )
        .unwrap();
}

fn write_checkpoint_candidate_row(branch: &mut AdmittedBranchStore, id: &str, body: &str) {
    let (store, catalog) = branch.store_and_catalog_mut();
    let epoch = store.commit_epoch();
    store
        .commit_mutations_and_relational(
            catalog,
            vec![GraphMutation::CreateNode {
                label: "Marker".into(),
                properties: BTreeMap::from([("row_id".into(), Value::String(id.into()))]),
            }],
            RelationalTransaction {
                writes: vec![RelationalWrite::Insert {
                    table: "messages".into(),
                    rows: vec![RelationalRow::new(vec![
                        RelationalValue::Text(id.into()),
                        RelationalValue::Text(body.into()),
                    ])],
                    mode: RelationalInsertMode::Error,
                }],
            },
            MutationLimits::default(),
        )
        .unwrap();
    assert_eq!(store.commit_epoch(), epoch + 1);
}

fn checkpoint_candidate_row_markers(store: &GraphStore) -> BTreeSet<String> {
    store
        .node_records_owned()
        .map(|node| node.unwrap())
        .filter_map(|node| match node.properties.get("row_id") {
            Some(Value::String(id)) => Some(id.clone()),
            _ => None,
        })
        .collect()
}

#[test]
fn checkpoint_candidate_root_survives_foreign_reclamation_before_head_publication() {
    for durability in [
        DurabilityPolicy::SyncOnEveryWrite,
        DurabilityPolicy::SyncOnCheckpoint,
    ] {
        let fixture = BranchFixture::new();
        let mut source = fixture.admit(fixture.main, durability);
        write_schema_and_graph(&mut source);
        let (store, catalog) = source.store_and_catalog_mut();
        store.checkpoint(catalog).unwrap();
        let child = branch_id(2);
        fixture.fork(&source, child, "collector");
        let mut collector = fixture.admit(child, durability);

        write_row(&mut source, "checkpoint-candidate");
        let source_epoch = source.store().commit_epoch();
        let old_head = *source.head();
        let pinned_generations = crate::read_view::PhysicalGenerationPins::from_views([source
            .store()
            .published_read_view()]);
        let captured = source.store().checkpoint_source();
        let mut candidate = captured
            .prepare_checkpoint_candidate(source.catalog())
            .unwrap()
            .unwrap();
        drop(captured);
        let candidate_root = candidate.prepared_branch_root_for_test().unwrap();
        assert_ne!(candidate_root, old_head.sealed_root);
        assert_eq!(
            branch_head::read_branch_head(&fixture.head_path(fixture.main)).unwrap(),
            old_head
        );

        let report = collector
            .store_mut()
            .reclaim_branch_storage(Default::default())
            .unwrap();
        assert!(!report.deferred_for_active_leases);
        assert_eq!(
            branch_head::read_branch_head(&fixture.head_path(fixture.main)).unwrap(),
            old_head
        );
        let objects = ImmutableObjectStore::open(&fixture.objects).unwrap();
        let root = SealedRoot::decode(&objects.read(candidate_root).unwrap()).unwrap();
        objects.read(root.durable_manifest).unwrap();
        for reference in root.checkpoint_references {
            objects.read(reference).unwrap();
        }

        let (store, catalog) = source.store_and_catalog_mut();
        *catalog = store
            .publish_checkpoint_candidate(&mut candidate, Some(source_epoch), &pinned_generations)
            .unwrap();
        assert_eq!(source.head().sealed_root, candidate_root);
        drop(candidate);
        drop(collector);
        drop(source);
        let reopened = fixture.admit(fixture.main, durability);
        assert_eq!(reopened.store().relational_state().row_count("messages"), 2);
        assert_eq!(reopened.head().sealed_root, candidate_root);
    }
}

#[test]
fn checkpoint_candidate_branch_tail_survives_reopen_and_later_seal() {
    for durability in [
        DurabilityPolicy::SyncOnEveryWrite,
        DurabilityPolicy::SyncOnCheckpoint,
    ] {
        for relational_index_mode in [
            crate::config::RelationalIndexMode::Materialized,
            crate::config::RelationalIndexMode::Shadow,
            crate::config::RelationalIndexMode::DemandPaged,
            crate::config::RelationalIndexMode::Authoritative,
        ] {
            let fixture = BranchFixture::new_with_index_mode(relational_index_mode);
            let replay = WalReplayConfig {
                relational_index_mode,
                ..Default::default()
            };
            // Install canonical schema bindings before opening the mode
            // that explicitly rejects schema-changing transactions.
            let setup_replay = WalReplayConfig {
                relational_index_mode: if relational_index_mode
                    == crate::config::RelationalIndexMode::Authoritative
                {
                    crate::config::RelationalIndexMode::Shadow
                } else {
                    relational_index_mode
                },
                ..replay
            };
            let mut branch = fixture
                .try_admit(fixture.main, durability, setup_replay)
                .unwrap();
            write_checkpoint_candidate_schema(&mut branch);
            {
                let (store, catalog) = branch.store_and_catalog_mut();
                store.checkpoint(catalog).unwrap();
            }
            if relational_index_mode == crate::config::RelationalIndexMode::Authoritative {
                drop(branch);
                branch = fixture.try_admit(fixture.main, durability, replay).unwrap();
            }
            write_checkpoint_candidate_row(&mut branch, "before", "before-snapshot");
            let source_epoch = branch.store().commit_epoch();
            let original_head = *branch.head();
            let original_catalog = fs::read(&fixture.catalog_path).unwrap();
            let original_wal =
                fs::read(&branch.store().durable.as_ref().unwrap().wal_path).unwrap();
            let pinned_generation = branch.store().durable.as_ref().unwrap().checkpoint_epoch;
            let pinned_generations = crate::read_view::PhysicalGenerationPins::from_views([branch
                .store()
                .published_read_view()]);
            let orphan_generation = pinned_generation.max(branch.head().active_wal.generation) + 1;
            let orphan_path = fixture.head_path(fixture.main).parent().unwrap().join(
                crate::artifact_files::wal_generation_file(orphan_generation),
            );
            fs::write(&orphan_path, b"uncertain prior checkpoint publication").unwrap();
            let reader = branch.store().snapshot();
            let source = branch.store().checkpoint_source();
            let mut candidate = source
                .prepare_checkpoint_candidate(branch.catalog())
                .unwrap()
                .unwrap();
            drop(source);
            assert_eq!(*branch.head(), original_head);
            assert_eq!(
                fs::read(&branch.store().durable.as_ref().unwrap().wal_path).unwrap(),
                original_wal
            );
            for id in 0..3 {
                write_checkpoint_candidate_row(
                    &mut branch,
                    &format!("tail-{id}"),
                    &"payload".repeat(8192),
                );
                let captured = branch.store().checkpoint_source();
                candidate.catch_up(&captured).unwrap();
                assert_eq!(candidate.commit_epoch(), branch.store().commit_epoch());
            }
            // Allocation skipped the uncertain name; the candidate never
            // overwrote or removed it while no newer head was durable.
            assert_eq!(
                fs::read(&orphan_path).unwrap(),
                b"uncertain prior checkpoint publication"
            );
            let epoch = branch.store().commit_epoch();
            let expected_rows = branch
                .store()
                .relational_state()
                .rows("messages")
                .map(|(_, row)| row.clone())
                .collect::<Vec<_>>();
            let expected_markers = BTreeSet::from([
                "before".to_string(),
                "tail-0".to_string(),
                "tail-1".to_string(),
                "tail-2".to_string(),
            ]);
            assert_eq!(
                checkpoint_candidate_row_markers(branch.store()),
                expected_markers
            );
            {
                let (store, catalog) = branch.store_and_catalog_mut();
                *catalog = store
                    .publish_checkpoint_candidate(
                        &mut candidate,
                        Some(source_epoch),
                        &pinned_generations,
                    )
                    .unwrap();
            }
            assert_eq!(branch.store().commit_epoch(), epoch);
            assert_eq!(branch.store().relational_state().row_count("messages"), 5);
            assert_eq!(branch.store().node_count_for_label(None), 7);
            assert_eq!(
                checkpoint_candidate_row_markers(branch.store()),
                expected_markers
            );
            assert_eq!(
                branch
                    .store()
                    .relational_state()
                    .rows("messages")
                    .map(|(_, row)| row.clone())
                    .collect::<Vec<_>>(),
                expected_rows
            );
            assert_eq!(reader.relational_state().row_count("messages"), 2);
            assert_eq!(reader.node_count_for_label(None), 4);
            assert_eq!(
                checkpoint_candidate_row_markers(&reader),
                BTreeSet::from(["before".to_string()])
            );
            reader.ensure_usable().unwrap();
            assert_eq!(branch.head().logical_commit_epoch, source_epoch);
            assert!(branch.head().active_wal.generation > orphan_generation);
            // The durable head now selects a newer generation, which
            // resolves the earlier uncertainty: like a data-root generation
            // below the selected checkpoint, the unselected name is
            // reclaimed (#1727).
            assert!(!orphan_path.exists());
            assert!(branch.head().physical_generation > original_head.physical_generation);
            assert_eq!(fs::read(&fixture.catalog_path).unwrap(), original_catalog);
            let durable = branch.store().durable.as_ref().unwrap();
            assert_eq!(
                durable.wal_path.parent(),
                fixture.head_path(fixture.main).parent()
            );
            assert_eq!(
                branch.head().active_wal.byte_length,
                crate::wal::frame::WAL_BINARY_FILE_HEADER_BYTES as u64
            );
            assert!(durable.wal_bytes > branch.head().active_wal.byte_length);
            let closure = durable.branch_runtime.as_ref().unwrap().root.clone();
            assert!(closure.sealed_wals.is_empty());
            drop(candidate);
            drop(reader);
            drop(branch);
            let mut branch = fixture.try_admit(fixture.main, durability, replay).unwrap();
            assert_eq!(branch.store().commit_epoch(), epoch);
            assert_eq!(branch.store().relational_state().row_count("messages"), 5);
            assert_eq!(
                branch
                    .store()
                    .relational_state()
                    .rows("messages")
                    .map(|(_, row)| row.clone())
                    .collect::<Vec<_>>(),
                expected_rows
            );
            assert_eq!(branch.store().node_count_for_label(None), 7);
            assert_eq!(
                checkpoint_candidate_row_markers(branch.store()),
                expected_markers
            );
            write_checkpoint_candidate_row(&mut branch, "after", "after-candidate-reopen");
            let fork_epoch = branch.store().commit_epoch();
            branch.store_mut().seal_admitted_branch(fork_epoch).unwrap();
            let sealed = &branch
                .store()
                .durable
                .as_ref()
                .unwrap()
                .branch_runtime
                .as_ref()
                .unwrap()
                .root;
            assert_eq!(sealed.checkpoint_references, closure.checkpoint_references);
            assert_eq!(sealed.checkpoint_bindings, closure.checkpoint_bindings);
            assert_eq!(sealed.durable_manifest, closure.durable_manifest);
            fixture.fork(&branch, branch_id(2), "candidate-child");
            drop(branch);
            let child = fixture.admit(branch_id(2), durability);
            assert_eq!(child.store().commit_epoch(), fork_epoch);
            assert_eq!(child.store().relational_state().row_count("messages"), 6);
            assert_eq!(child.store().node_count_for_label(None), 8);
            let mut child_markers = expected_markers;
            child_markers.insert("after".into());
            assert_eq!(
                checkpoint_candidate_row_markers(child.store()),
                child_markers
            );
        }
    }
}

#[test]
fn seal_reuses_immutable_checkpoint_without_reading_mutable_materialization() {
    let fixture = BranchFixture::new();
    let mut branch = fixture.admit(fixture.main, DurabilityPolicy::default());
    write_schema_and_graph(&mut branch);
    let (store, catalog) = branch.store_and_catalog_mut();
    store.checkpoint(catalog).unwrap();
    let before = Arc::clone(
        &branch
            .store()
            .durable
            .as_ref()
            .unwrap()
            .branch_runtime
            .as_ref()
            .unwrap()
            .root,
    );
    write_row(&mut branch, "new-wal-suffix");
    let epoch = branch.store().commit_epoch();
    // Make mutable checkpoint paths unavailable without deleting files
    // retained by Windows readers. Sealing still has its live WAL and
    // manifest, and must use the published immutable dependency closure.
    let durable = branch.store_mut().durable.as_mut().unwrap();
    let data_path = std::mem::replace(
        &mut durable.root_path,
        fixture.project.join("unavailable-materialization"),
    );
    let sealed = branch.store_mut().seal_admitted_branch(epoch);
    branch.store_mut().durable.as_mut().unwrap().root_path = data_path;
    sealed.unwrap();
    let root = &branch
        .store()
        .durable
        .as_ref()
        .unwrap()
        .branch_runtime
        .as_ref()
        .unwrap()
        .root;
    assert_eq!(root.checkpoint_references, before.checkpoint_references);
    assert_eq!(root.checkpoint_bindings, before.checkpoint_bindings);
    assert_eq!(root.durable_manifest, before.durable_manifest);
    assert_eq!(root.sealed_wals.len(), 1);
    fixture.fork(&branch, branch_id(2), "child");

    // A changed checkpoint must publish a fresh closure, reset covered
    // intervals, and preserve the child's earlier immutable revision.
    write_row(&mut branch, "later-parent-only");
    let (store, catalog) = branch.store_and_catalog_mut();
    store.checkpoint(catalog).unwrap();
    let root = &branch
        .store()
        .durable
        .as_ref()
        .unwrap()
        .branch_runtime
        .as_ref()
        .unwrap()
        .root;
    assert_ne!(root.durable_manifest, before.durable_manifest);
    assert_ne!(root.checkpoint_references, before.checkpoint_references);
    assert!(root.sealed_wals.is_empty());
    drop(branch);
    fs::remove_dir_all(fixture.head_path(fixture.main).parent().unwrap()).unwrap();
    let child = fixture.admit(branch_id(2), DurabilityPolicy::default());
    assert_eq!(child.store().commit_epoch(), epoch);
    assert_eq!(child.store().node_count_for_label(None), 3);
    assert_eq!(child.store().relational_state().row_count("messages"), 2);
}

#[test]
fn branch_interval_admission_and_sealing_limits_require_checkpoint_compaction() {
    let fixture = BranchFixture::new();
    let mut branch = fixture.admit(fixture.main, DurabilityPolicy::default());
    write_schema_and_graph(&mut branch);
    let (store, catalog) = branch.store_and_catalog_mut();
    store.checkpoint(catalog).unwrap();
    drop(branch);
    let config = WalReplayConfig {
        max_branch_sealed_wal_intervals: 2,
        ..WalReplayConfig::default()
    };
    let mut branch = fixture
        .try_admit(fixture.main, DurabilityPolicy::default(), config)
        .unwrap();
    for body in ["sealed-one", "sealed-two"] {
        write_row(&mut branch, body);
        let epoch = branch.store().commit_epoch();
        branch.store_mut().seal_admitted_branch(epoch).unwrap();
    }
    write_row(&mut branch, "private-third");
    let epoch = branch.store().commit_epoch();
    let head_path = fixture.head_path(fixture.main);
    let before = fs::read(&head_path).unwrap();
    let candidates_before = fs::read_dir(head_path.parent().unwrap()).unwrap().count();
    let error = branch.store_mut().seal_admitted_branch(epoch).unwrap_err();
    assert!(
        error.to_string().contains("interval limit exceeded"),
        "{error}"
    );
    assert_eq!(fs::read(&head_path).unwrap(), before);
    assert_eq!(
        fs::read_dir(head_path.parent().unwrap()).unwrap().count(),
        candidates_before
    );
    assert!(!branch.store().storage_handle_poisoned());
    drop(branch);
    let runtime = head_path.parent().unwrap().join("runtime");
    let evidence = runtime.join("admission-evidence");
    fs::write(&evidence, b"must not materialize before admission limits").unwrap();
    assert!(matches!(
        fixture.try_admit(
            fixture.main,
            DurabilityPolicy::default(),
            WalReplayConfig {
                max_branch_sealed_wal_intervals: 1,
                ..config
            }
        ),
        Err(BranchAdmissionError::SealedWalLimit {
            intervals: 2,
            limit: 1
        })
    ));
    assert!(evidence.exists());
    assert_eq!(fs::read(&head_path).unwrap(), before);
    let mut branch = fixture
        .try_admit(fixture.main, DurabilityPolicy::default(), config)
        .unwrap();
    assert_eq!(branch.store().commit_epoch(), epoch);
    assert_eq!(branch.store().relational_state().row_count("messages"), 4);
    let (store, catalog) = branch.store_and_catalog_mut();
    store.checkpoint(catalog).unwrap();
    write_row(&mut branch, "after-compaction");
    let epoch = branch.store().commit_epoch();
    branch.store_mut().seal_admitted_branch(epoch).unwrap();
    drop(branch);
    let branch = fixture
        .try_admit(fixture.main, DurabilityPolicy::default(), config)
        .unwrap();
    assert_eq!(branch.store().commit_epoch(), epoch);
    assert_eq!(branch.store().relational_state().row_count("messages"), 5);
}

#[test]
fn failed_local_manifest_publication_poisons_branch_before_head_handoff() {
    let fixture = BranchFixture::new();
    let mut branch = fixture.admit(fixture.main, DurabilityPolicy::default());
    write_schema_and_graph(&mut branch);
    let epoch = branch.store().commit_epoch();
    let head = *branch.head();
    super::super::set_checkpoint_failpoint(Some(
        super::super::CheckpointPublishStage::ManifestPublished,
    ));
    let (store, catalog) = branch.store_and_catalog_mut();
    let result = store.checkpoint(catalog);
    super::super::set_checkpoint_failpoint(None);
    assert!(matches!(result, Err(HawDBError::StorageIntegrity(_))));
    assert!(branch.store().storage_handle_poisoned());
    assert_eq!(
        branch_head::read_branch_head(&fixture.head_path(fixture.main)).unwrap(),
        head
    );
    assert!(branch.store_mut().seal_admitted_branch(epoch).is_err());
    drop(branch);
    let branch = fixture.admit(fixture.main, DurabilityPolicy::default());
    assert_eq!(branch.store().commit_epoch(), epoch);
    assert_eq!(branch.store().node_count_for_label(None), 3);
    assert_eq!(branch.store().relational_state().row_count("messages"), 1);
}

#[test]
fn stale_catalog_after_checkpoint_installation_poisons_before_head_handoff() {
    let fixture = BranchFixture::new();
    let mut branch = fixture.admit(fixture.main, DurabilityPolicy::default());
    write_schema_and_graph(&mut branch);
    let epoch = branch.store().commit_epoch();
    let head = *branch.head();
    let mut catalog = branch_catalog::read_catalog(&fixture.catalog_path).unwrap();
    let record = catalog
        .branches
        .iter_mut()
        .find(|record| record.id == fixture.main)
        .unwrap();
    record.metadata_revision += 1;
    branch_catalog::write_catalog(&fixture.catalog_path, &catalog).unwrap();

    let (store, schema) = branch.store_and_catalog_mut();
    let error = store.checkpoint(schema).unwrap_err();
    assert!(matches!(error, HawDBError::Storage(_)), "{error}");
    assert!(store.storage_handle_poisoned());
    assert_ne!(
        store.durable.as_ref().unwrap().wal_generation,
        head.active_wal.generation
    );
    assert_eq!(
        branch_head::read_branch_head(&fixture.head_path(fixture.main)).unwrap(),
        head
    );
    assert!(store.seal_admitted_branch(epoch).is_err());
    drop(branch);
    let branch = fixture.admit(fixture.main, DurabilityPolicy::default());
    assert_eq!(branch.store().commit_epoch(), epoch);
    assert_eq!(branch.store().node_count_for_label(None), 3);
    assert_eq!(branch.store().relational_state().row_count("messages"), 1);
}

#[test]
fn modified_child_can_fork_grandchild_after_multiple_wal_seals() {
    let fixture = BranchFixture::new();
    let main = fixture.admit(fixture.main, DurabilityPolicy::default());
    fixture.fork(&main, branch_id(2), "child");
    let mut child = fixture.admit(branch_id(2), DurabilityPolicy::default());
    write_schema_and_graph(&mut child);
    let (store, catalog) = child.store_and_catalog_mut();
    store.checkpoint(catalog).unwrap();
    write_row(&mut child, "first-sealed-row");
    let epoch = child.store().commit_epoch();
    child.store_mut().seal_admitted_branch(epoch).unwrap();
    write_row(&mut child, "sealed-row");
    let epoch = child.store().commit_epoch();
    child.store_mut().seal_admitted_branch(epoch).unwrap();
    let head_bytes = fs::read(fixture.head_path(branch_id(2))).unwrap();
    assert!(child.store_mut().seal_admitted_branch(epoch - 1).is_err());
    assert_eq!(
        fs::read(fixture.head_path(branch_id(2))).unwrap(),
        head_bytes
    );
    let objects = ImmutableObjectStore::open(&fixture.objects).unwrap();
    let root = SealedRoot::decode(&objects.read(child.head().sealed_root).unwrap()).unwrap();
    assert_eq!(root.sealed_wals.len(), 2);
    fixture.fork(&child, branch_id(4), "grandchild");
    let grandchild = fixture.admit(branch_id(4), DurabilityPolicy::default());
    assert_eq!(grandchild.store().commit_epoch(), epoch);
    assert_eq!(grandchild.store().node_count_for_label(None), 3);
    assert_eq!(
        grandchild.store().relational_state().row_count("messages"),
        3
    );
    write_row(&mut child, "child-only");
    assert_eq!(
        grandchild.store().relational_state().row_count("messages"),
        3
    );
    drop(child);
    let child = fixture.admit(branch_id(2), DurabilityPolicy::default());
    assert_eq!(child.store().relational_state().row_count("messages"), 4);
    assert!(main
        .store()
        .relational_state()
        .table_schema("messages")
        .is_none());
}

#[test]
fn failed_branch_head_publication_recovers_the_acknowledged_transaction() {
    #[derive(Debug)]
    enum HeadPublication {
        Checkpoint,
        Seal,
    }

    for durability in [
        DurabilityPolicy::SyncOnEveryWrite,
        DurabilityPolicy::SyncOnCheckpoint,
    ] {
        for publication in [HeadPublication::Checkpoint, HeadPublication::Seal] {
            let fixture = BranchFixture::new();
            let mut branch = fixture.admit(fixture.main, durability);
            fixture.fork(&branch, branch_id(2), "child");
            fixture.fork(&branch, branch_id(3), "sibling");
            let other_histories = [branch_id(2), branch_id(3)].map(|id| {
                let head_path = fixture.head_path(id);
                let head = branch_head::read_branch_head(&head_path).unwrap();
                let wal_path = head_path.with_file_name(
                    crate::artifact_files::wal_generation_file(head.active_wal.generation),
                );
                let head_bytes = fs::read(&head_path).unwrap();
                let wal_bytes = fs::read(&wal_path).unwrap();
                (head_path, head_bytes, wal_path, wal_bytes)
            });
            let other_catalog = fs::read(&fixture.catalog_path).unwrap();
            let assert_other_histories = || {
                assert_eq!(fs::read(&fixture.catalog_path).unwrap(), other_catalog);
                for (head_path, head_bytes, wal_path, wal_bytes) in &other_histories {
                    assert_eq!(&fs::read(head_path).unwrap(), head_bytes);
                    assert_eq!(&fs::read(wal_path).unwrap(), wal_bytes);
                }
            };
            write_schema_and_graph(&mut branch);
            let expected_epoch = branch.store().commit_epoch();
            let head_path = fixture.head_path(fixture.main);
            let old_head = fs::read(&head_path).unwrap();
            {
                let _failure = crate::durability::fail_durable_replace_for_destination(
                    head_path.file_name().unwrap(),
                );
                let failed = match publication {
                    HeadPublication::Checkpoint => {
                        let (store, catalog) = branch.store_and_catalog_mut();
                        store.checkpoint(catalog).is_err()
                    }
                    HeadPublication::Seal => branch
                        .store_mut()
                        .seal_admitted_branch(expected_epoch)
                        .is_err(),
                };
                assert!(failed, "{publication:?} head publication must fail");
            }
            assert_eq!(fs::read(&head_path).unwrap(), old_head);
            assert_other_histories();
            assert!(
                branch
                    .store_mut()
                    .seal_admitted_branch(expected_epoch)
                    .is_err(),
                "uncertain handle fails closed"
            );
            let error = fixture
                .try_fork(&branch, branch_id(4), "poisoned-source")
                .unwrap_err();
            assert!(error.to_string().contains("poisoned"), "{error}");
            assert_other_histories();
            drop(branch);
            let mut branch = fixture.admit(fixture.main, durability);
            assert_eq!(branch.store().commit_epoch(), expected_epoch);
            assert_eq!(branch.store().node_count_for_label(None), 3);
            assert_eq!(branch.store().relational_state().row_count("messages"), 1);
            let (store, catalog) = branch.store_and_catalog_mut();
            store.checkpoint(catalog).unwrap();
            drop(branch);
            let branch = fixture.admit(fixture.main, durability);
            assert_eq!(branch.store().commit_epoch(), expected_epoch);
            assert_eq!(branch.store().relational_state().row_count("messages"), 1);
            assert_other_histories();
            for id in [branch_id(2), branch_id(3)] {
                let other = fixture.admit(id, durability);
                assert_eq!(other.store().node_count_for_label(None), 2);
                assert!(other
                    .store()
                    .relational_state()
                    .table_schema("messages")
                    .is_none());
            }
            assert_other_histories();
        }
    }
}

#[test]
fn branch_snapshot_and_transferred_store_retain_the_writer_lease() {
    let fixture = BranchFixture::new();
    let branch = fixture.admit(fixture.main, DurabilityPolicy::default());
    let (store, _catalog) = branch.into_parts();
    let snapshot = store.snapshot_for_read();
    drop(store);
    assert!(matches!(
        fixture.try_admit(
            fixture.main,
            DurabilityPolicy::default(),
            WalReplayConfig::default()
        ),
        Err(BranchAdmissionError::Lease(
            DatabaseDirectoryLeaseError::AlreadyOpen
        ))
    ));
    drop(snapshot);
    fixture.admit(fixture.main, DurabilityPolicy::default());
}

#[test]
fn branch_admission_requires_a_durable_data_directory_and_preserves_its_source() {
    let fixture = BranchFixture::new();
    let mut main = fixture.admit(fixture.main, DurabilityPolicy::default());
    fixture.fork(&main, branch_id(2), "child");
    let child_head = fixture.head_path(branch_id(2));
    let child_directory = child_head.parent().unwrap();
    let head_bytes = fs::read(&child_head).unwrap();
    let catalog_bytes = fs::read(&fixture.catalog_path).unwrap();
    {
        let _failure = crate::durability::fail_sync_directory_for(child_directory);
        let error = fixture
            .try_admit(
                branch_id(2),
                DurabilityPolicy::default(),
                WalReplayConfig::default(),
            )
            .unwrap_err();
        assert!(
            error
                .to_string()
                .contains("injected directory sync failure"),
            "{error}"
        );
    }
    assert_eq!(fs::read(&child_head).unwrap(), head_bytes);
    assert_eq!(fs::read(&fixture.catalog_path).unwrap(), catalog_bytes);
    assert!(!child_directory.join("runtime").exists());
    let (store, catalog) = main.store_and_catalog_mut();
    store
        .create_node(catalog, "SourceStillWritable", BTreeMap::new())
        .unwrap();
    assert_eq!(main.store().node_count_for_label(None), 3);
    let child = fixture.admit(branch_id(2), DurabilityPolicy::default());
    assert_eq!(child.store().node_count_for_label(None), 2);
}

#[test]
fn branch_replay_budget_covers_every_sealed_and_private_interval() {
    let fixture = BranchFixture::new();
    let mut branch = fixture.admit(fixture.main, DurabilityPolicy::default());
    write_schema_and_graph(&mut branch);
    let (store, catalog) = branch.store_and_catalog_mut();
    store.checkpoint(catalog).unwrap();
    for body in ["sealed-one", "sealed-two"] {
        write_row(&mut branch, body);
        let epoch = branch.store().commit_epoch();
        branch.store_mut().seal_admitted_branch(epoch).unwrap();
    }
    write_row(&mut branch, "private-three");
    let expected_epoch = branch.store().commit_epoch();
    let head_path = fixture.head_path(fixture.main);
    let old_head = fs::read(&head_path).unwrap();
    let wal_path = branch.store().durable.as_ref().unwrap().wal_path.clone();
    let old_wal = fs::read(&wal_path).unwrap();
    let evidence_path = head_path.parent().unwrap().join("data/recovery-evidence");
    fs::write(&evidence_path, b"persistent dependency").unwrap();
    drop(branch);
    let error = fixture
        .try_admit(
            fixture.main,
            DurabilityPolicy::default(),
            WalReplayConfig {
                max_entries: Some(2),
                ..WalReplayConfig::default()
            },
        )
        .unwrap_err();
    assert!(
        error.to_string().contains("entry limit exceeded"),
        "{error}"
    );
    assert_eq!(fs::read(&head_path).unwrap(), old_head);
    assert_eq!(fs::read(&wal_path).unwrap(), old_wal);
    assert_eq!(fs::read(&evidence_path).unwrap(), b"persistent dependency");
    assert!(!head_path.parent().unwrap().join("runtime").exists());
    let branch = fixture.admit(fixture.main, DurabilityPolicy::default());
    assert_eq!(branch.store().commit_epoch(), expected_epoch);
    assert_eq!(branch.store().relational_state().row_count("messages"), 4);
    assert_eq!(
        branch.store().storage_recovery_report.replayed_wal_entries,
        3
    );
}

#[test]
fn handoff_retains_only_completed_namespace_barriers_for_its_object_store() {
    for mode in ["reuse", "object-barrier", "retarget", "corrupt"] {
        let fixture = BranchFixture::new();
        let mut branch = fixture.admit(fixture.main, DurabilityPolicy::default());
        write_schema_and_graph(&mut branch);
        let expected_epoch = branch.store().commit_epoch();
        let expected_nodes = branch.store().node_count_for_label(None);
        let old_head = *branch.head();
        let head_path = fixture.head_path(fixture.main);
        let old_bytes = fs::read(&head_path).unwrap();
        let mut prepared = branch
            .store_mut()
            .prepare_immutable_root_handoff(&fixture.objects)
            .unwrap();
        if mode == "retarget" {
            prepared.immutable_store_root = fixture.project.join("retargeted-objects");
        }
        if mode == "corrupt" {
            let path = prepared
                .objects
                .object_path(prepared.root.object_reference().unwrap());
            let modified = std::fs::metadata(&path).unwrap().modified().unwrap();
            let mut bytes = std::fs::read(&path).unwrap();
            bytes[0] ^= 1;
            std::fs::write(&path, bytes).unwrap();
            std::fs::OpenOptions::new()
                .write(true)
                .open(&path)
                .unwrap()
                .set_times(std::fs::FileTimes::new().set_modified(modified))
                .unwrap();
        }
        let blocked = prepared
            .immutable_store_root
            .join(if mode == "object-barrier" {
                "objects/sealed-root"
            } else {
                "objects/.staging"
            });
        let failure = crate::durability::fail_sync_directory_for(&blocked);
        let result = branch.store_mut().complete_immutable_root_handoff(
            prepared,
            &head_path,
            old_head.project_id,
            old_head.branch_id,
            old_head.physical_generation,
        );
        drop(failure);
        if mode == "reuse" {
            result.unwrap();
            assert_ne!(fs::read(&head_path).unwrap(), old_bytes);
        } else {
            let error = result.unwrap_err();
            if mode != "corrupt" {
                assert!(error
                    .to_string()
                    .contains("injected directory sync failure"));
            }
            assert_eq!(fs::read(&head_path).unwrap(), old_bytes);
        }
        drop(branch);
        let recovered = fixture.admit(fixture.main, DurabilityPolicy::default());
        assert_eq!(recovered.store().commit_epoch(), expected_epoch, "{mode}");
        assert_eq!(
            recovered.store().node_count_for_label(None),
            expected_nodes,
            "{mode}"
        );
    }
}

#[test]
fn catalog_sweep_defers_for_publication_candidates_and_reader_leases() {
    let fixture = BranchFixture::new();
    let mut branch = fixture.admit(fixture.main, DurabilityPolicy::default());
    let old_head = *branch.head();
    let snapshot = branch.store().snapshot_for_read();
    write_schema_and_graph(&mut branch);
    let prepared = branch
        .store_mut()
        .prepare_immutable_root_handoff(&fixture.objects)
        .unwrap();
    let new_root = prepared.root.object_reference().unwrap();
    let mut objects = ImmutableObjectStore::open(&fixture.objects).unwrap();
    let orphan = ObjectReference::for_bytes(ObjectKind::CheckpointArtifact, 1, b"orphan");
    objects.publish(orphan, b"orphan").unwrap();
    let mut inventory = vec![
        old_head.sealed_root,
        new_root,
        orphan,
        prepared.root.durable_manifest,
    ];
    inventory.extend_from_slice(&prepared.root.checkpoint_references);
    inventory.extend(prepared.root.sealed_wals.iter().map(|wal| wal.object));
    let paths = vec![branch_catalog::BranchReclamationPath {
        id: fixture.main,
        directory: fixture
            .head_path(fixture.main)
            .parent()
            .unwrap()
            .to_path_buf(),
        head_path: fixture.head_path(fixture.main),
    }];
    let report = branch_catalog::reclaim_catalog_branches(
        &fixture.catalog_path,
        &mut objects,
        &inventory,
        &paths,
    )
    .unwrap();
    assert!(report.deferred_for_active_leases);
    assert_eq!(report.reclaimed_objects, 0);
    assert!(
        objects.read(new_root).is_ok(),
        "unpublished candidate stays protected"
    );
    branch
        .store_mut()
        .complete_immutable_root_handoff(
            prepared,
            fixture.head_path(fixture.main),
            old_head.project_id,
            old_head.branch_id,
            old_head.physical_generation,
        )
        .unwrap();
    drop(branch);
    let report = branch_catalog::reclaim_catalog_branches(
        &fixture.catalog_path,
        &mut objects,
        &inventory,
        &paths,
    )
    .unwrap();
    assert!(
        report.deferred_for_active_leases,
        "old snapshot keeps its lease"
    );
    assert!(objects.read(old_head.sealed_root).is_ok());
    drop(snapshot);
    let report = branch_catalog::reclaim_catalog_branches(
        &fixture.catalog_path,
        &mut objects,
        &inventory,
        &paths,
    )
    .unwrap();
    assert!(!report.deferred_for_active_leases);
    assert!(report.reclaimed_objects > 0);
    assert!(objects.read(new_root).is_ok());
    assert!(objects.read(orphan).is_err());
    let branch = fixture.admit(fixture.main, DurabilityPolicy::default());
    assert_eq!(branch.store().node_count_for_label(None), 3);
    assert_eq!(branch.store().relational_state().row_count("messages"), 1);
}

#[test]
fn sealed_root_retains_every_path_for_duplicate_content_artifacts() {
    let database = temp_dir("duplicate-content-bindings");
    let immutable = database.join("immutable");
    let checkpoint = database.join("checkpoint.hawdb");
    let first = database.join("generations/overflow-11.hawdb");
    let second = database.join("generations/overflow-12.hawdb");
    let shared = b"identical empty overflow generation";
    fs::create_dir_all(first.parent().expect("first parent")).expect("create artifacts");
    fs::write(&checkpoint, b"checkpoint").expect("write checkpoint");
    fs::write(&first, shared).expect("write first artifact");
    fs::write(&second, shared).expect("write second artifact");

    let mut plan =
        crate::checkpoint_closure::CheckpointClosurePlan::new(vec![CheckpointArtifactInput {
            path: checkpoint,
            reference: ObjectReference::for_bytes(ObjectKind::Checkpoint, 1, b"checkpoint"),
        }]);
    let shared_reference = ObjectReference::for_bytes(ObjectKind::CheckpointArtifact, 1, shared);
    plan.add_family_artifacts(
        crate::checkpoint_closure::CheckpointArtifactFamily::RelationalOverflow,
        vec![
            CheckpointArtifactInput {
                path: first.clone(),
                reference: shared_reference,
            },
            CheckpointArtifactInput {
                path: second.clone(),
                reference: shared_reference,
            },
        ],
    )
    .expect("bind overflow artifacts");
    for family in [
        crate::checkpoint_closure::CheckpointArtifactFamily::Canonical,
        crate::checkpoint_closure::CheckpointArtifactFamily::Adjacency,
        crate::checkpoint_closure::CheckpointArtifactFamily::PropertySpill,
        crate::checkpoint_closure::CheckpointArtifactFamily::PropertyProjection,
        crate::checkpoint_closure::CheckpointArtifactFamily::RelationalRow,
        crate::checkpoint_closure::CheckpointArtifactFamily::RelationalIndex,
        crate::checkpoint_closure::CheckpointArtifactFamily::Append,
    ] {
        plan.mark_family_empty(family).expect("complete family");
    }

    let bindings = checkpoint_artifact_bindings(&database, plan.inputs())
        .expect("derive every physical path binding");
    assert_eq!(bindings.len(), 3);
    assert_eq!(
        bindings
            .iter()
            .filter(|binding| binding.reference == shared_reference)
            .count(),
        2
    );
    let mut objects = ImmutableObjectStore::open(&immutable).expect("open immutable objects");
    let closure = plan
        .publish(&mut objects)
        .expect("publish deduplicated objects");
    assert_eq!(closure.references.len(), 2);
    let root = build_sealed_root(
        &closure,
        1,
        1,
        1,
        ObjectReference::for_bytes(ObjectKind::DurableManifest, 1, b"manifest"),
        bindings,
        Vec::new(),
    )
    .expect("build sealed root");
    root.validate().expect("validate sealed root");

    let destination = temp_dir("duplicate-content-bindings-recovery");
    materialize_checkpoint_bindings(&objects, &destination, &root.checkpoint_bindings)
        .expect("materialize every checkpoint binding");
    assert_eq!(
        fs::read(destination.join("generations/overflow-11.hawdb")).unwrap(),
        shared
    );
    assert_eq!(
        fs::read(destination.join("generations/overflow-12.hawdb")).unwrap(),
        shared
    );

    let _ = fs::remove_dir_all(database);
    let _ = fs::remove_dir_all(destination);
}

#[test]
fn graph_store_prepares_root_and_private_successor_wal() {
    let database = temp_dir("immutable-root");
    let objects = database.join("immutable");
    let mut catalog = Catalog::default();
    let mut store = GraphStore::open(&database, &mut catalog).expect("open database");
    store
        .create_node(
            &mut catalog,
            "Memory",
            BTreeMap::from([("value".into(), Value::Int(1))]),
        )
        .expect("create node");
    store.checkpoint(&catalog).expect("publish checkpoint");
    store
        .create_node(
            &mut catalog,
            "Memory",
            BTreeMap::from([("value".into(), Value::Int(2))]),
        )
        .expect("create post-checkpoint node");

    let prepared = store
        .prepare_immutable_root_handoff(&objects)
        .expect("prepare immutable root");
    #[cfg(unix)]
    {
        let immutable = ImmutableObjectStore::open(&objects).unwrap();
        for binding in &prepared.root.checkpoint_bindings {
            let source = database.join(&binding.relative_path);
            let object = immutable.object_path(binding.reference);
            assert_eq!(
                crate::native_file_identity::of_metadata(&std::fs::metadata(&source).unwrap()),
                crate::native_file_identity::of_metadata(&std::fs::metadata(&object).unwrap()),
                "initial handoff must share {}",
                source.display(),
            );
        }
    }
    prepared.root.validate().expect("valid root");
    assert!(!prepared.root.checkpoint_references.is_empty());
    assert!(prepared.root.checkpoint_bindings.len() >= prepared.root.checkpoint_references.len());
    let root_manifest = ImmutableObjectStore::open(&objects)
        .expect("open immutable objects")
        .read(prepared.root.durable_manifest)
        .expect("read root-bound manifest");
    assert_eq!(
        root_manifest,
        fs::read(database.join(MANIFEST_FILE)).unwrap()
    );
    assert!(prepared.rotation.next_generation > prepared.rotation.sealed.generation);
    assert!(prepared.rotation.next_wal_path.exists());
    assert!(objects.join("objects").exists());

    let replay_database = temp_dir("immutable-root-replay");
    let mut replay_catalog = Catalog::default();
    let replayed = GraphStore::open_from_immutable_root(
        &store,
        &prepared.root,
        &objects,
        &replay_database,
        &mut replay_catalog,
    )
    .expect("replay immutable root");
    assert_eq!(replayed.node_count_for_label(None), 2);
    drop(replayed);

    let head_path = database.join("branch.head");
    let seed_wal_path = database.join("seed-wal.99");
    let root_reference = prepared.root.object_reference().expect("root reference");
    crate::branch_head::create_child_branch_head(
        &head_path,
        crate::branch_head::ChildBranchHeadRequest {
            project_id: [1; 16],
            branch_id: [2; 16],
            sealed_root: root_reference,
            logical_commit_epoch: store.commit_epoch(),
            active_wal_generation: 99,
            replay_start_lsn: 1,
            head_path: head_path.clone(),
            wal_path: seed_wal_path,
        },
        u64::MAX,
    )
    .expect("seed branch selector");
    store
        .complete_immutable_root_handoff(prepared, &head_path, [1; 16], [2; 16], 1)
        .expect("complete immutable root handoff");

    store
        .create_node(
            &mut catalog,
            "Memory",
            BTreeMap::from([("value".into(), Value::Int(3))]),
        )
        .expect("write unrelated branch state");
    let active_wal_path = store.durable.as_ref().unwrap().wal_path.clone();
    let active_wal_bytes = fs::read(&active_wal_path).unwrap();
    let previous_checkpoint = store.durable.as_ref().unwrap().checkpoint_epoch;
    let checkpoint = store
        .prepare_checkpoint(&catalog)
        .expect("prepare source checkpoint after root sealing")
        .expect("persistent source has a checkpoint candidate");
    assert!(checkpoint.generation > previous_checkpoint + 1);
    assert_eq!(
        fs::read(&active_wal_path).unwrap(),
        active_wal_bytes,
        "checkpoint preparation must preserve the active successor WAL"
    );
    store
        .publish_prepared_checkpoint(checkpoint, None)
        .expect("advance source checkpoint after root sealing");
    assert!(
        database
            .join(format!("canonical.{previous_checkpoint}.hawdb"))
            .exists(),
        "retain the actual preceding checkpoint across a generation gap"
    );
    drop(store);
    assert_ne!(
        root_manifest,
        fs::read(database.join(MANIFEST_FILE)).unwrap()
    );
    let mut reopened_catalog = Catalog::default();
    let mut reopened_source =
        GraphStore::open(&database, &mut reopened_catalog).expect("reopen source database");
    assert_eq!(reopened_source.node_count_for_label(None), 3);
    let replay_after_write_database = temp_dir("immutable-root-replay-after-write");
    let mut replay_after_write_catalog = Catalog::default();
    let (replay_after_write, reopened_head) = GraphStore::open_from_branch_head(
        &reopened_source,
        &head_path,
        &objects,
        &replay_after_write_database,
        &mut replay_after_write_catalog,
    )
    .expect("replay immutable root after selector reopen");
    assert_eq!(reopened_head.sealed_root, root_reference);
    assert_eq!(replay_after_write.node_count_for_label(None), 2);

    // A failed selector publication must leave the previously published
    // root authoritative even though the successor WAL and root were
    // prepared durably.
    reopened_source
        .create_node(
            &mut reopened_catalog,
            "Memory",
            BTreeMap::from([("value".into(), Value::Int(4))]),
        )
        .expect("create post-reopen node");
    let next_prepared = reopened_source
        .prepare_immutable_root_handoff(&objects)
        .expect("prepare second immutable root");
    let previous_head_bytes = fs::read(&head_path).expect("read published head");
    let _failure = crate::durability::fail_durable_replace_for_destination(
        head_path.file_name().expect("head file name"),
    );
    let error = reopened_source
        .complete_immutable_root_handoff(
            next_prepared,
            &head_path,
            [1; 16],
            [2; 16],
            reopened_head.physical_generation,
        )
        .expect_err("injected selector publication failure");
    assert!(error.to_string().contains("uncertain"));
    assert!(reopened_source.storage_handle_poisoned());
    assert!(reopened_source
        .prepare_immutable_root_handoff(&objects)
        .is_err());
    assert_eq!(
        fs::read(&head_path).expect("read unchanged published head"),
        previous_head_bytes
    );

    let _ = fs::remove_dir_all(database);
    let _ = fs::remove_dir_all(replay_database);
    let _ = fs::remove_dir_all(replay_after_write_database);
}

#[test]
fn graph_store_creates_isolated_child_from_selected_parent_head() {
    let database = temp_dir("isolated-child");
    let catalog_path = database.join("catalog");
    let parent_head_path = database.join("parent.head");
    let child_directory = database.join("child");
    let child_head_path = child_directory.join("branch.head");
    let child_wal_path = child_directory.join("wal.8");
    fs::create_dir_all(&child_directory).expect("create child directory");

    let project_id =
        crate::branch_catalog::BranchId::new(hawdb_core::Uuid::from_u128(1)).expect("project id");
    let parent_id =
        crate::branch_catalog::BranchId::new(hawdb_core::Uuid::from_u128(2)).expect("parent id");
    let child_id =
        crate::branch_catalog::BranchId::new(hawdb_core::Uuid::from_u128(3)).expect("child id");
    let parent_root = crate::immutable_object::ObjectReference::for_bytes(
        crate::immutable_object::ObjectKind::SealedRoot,
        1,
        b"parent-root",
    );
    let parent_head = crate::branch_head::BranchHead {
        project_id: *project_id.as_uuid().as_bytes(),
        branch_id: *parent_id.as_uuid().as_bytes(),
        physical_generation: 4,
        sealed_root: parent_root,
        logical_commit_epoch: 7,
        active_wal: crate::branch_head::ActiveWalIdentity {
            generation: 7,
            replay_start_lsn: 20,
            byte_length: 1,
            sha256: hawdb_integrity::sha256(b"parent-wal"),
        },
    };
    fs::write(
        &parent_head_path,
        parent_head.encode().expect("encode parent head"),
    )
    .expect("write parent head");
    let catalog = crate::branch_catalog::Catalog {
        project_id,
        revision: 1,
        branches: vec![crate::branch_catalog::BranchRecord {
            id: parent_id,
            name: crate::branch_catalog::BranchName::new("parent").expect("parent name"),
            parent_id: None,
            source_commit_epoch: 7,
            base_root_digest: Some(*parent_root.sha256.as_bytes()),
            metadata_revision: 1,
            state: crate::branch_catalog::BranchState::Ready,
            owner: None,
            create_request_key: "parent-create".to_string(),
            request_fingerprint: [1; 32],
            create_outcome: crate::branch_catalog::CreateOutcome::Succeeded,
        }],
    };
    crate::branch_catalog::write_catalog(&catalog_path, &catalog).expect("write catalog");

    let request = crate::branch_catalog::CreateRequest {
        id: child_id,
        name: crate::branch_catalog::BranchName::new("child").expect("child name"),
        parent_id,
        source_commit_epoch: 7,
        base_root_digest: *parent_root.sha256.as_bytes(),
        owner: None,
        request_key: "child-create".to_string(),
        request_fingerprint: [2; 32],
    };
    let parent_bytes = fs::read(&parent_head_path).expect("read parent head");
    let result = GraphStore::default()
        .create_isolated_branch_from_parent_head(
            &catalog_path,
            &parent_head_path,
            &child_head_path,
            &child_wal_path,
            request,
        )
        .expect("create isolated child");

    assert_eq!(result.head.sealed_root, parent_root);
    assert_eq!(result.head.branch_id, *child_id.as_uuid().as_bytes());
    assert_ne!(
        result.head.active_wal.generation,
        parent_head.active_wal.generation
    );
    assert!(child_head_path.is_file());
    assert!(child_wal_path.is_file());
    assert_eq!(
        fs::read(&parent_head_path).expect("read parent head"),
        parent_bytes
    );
    let child_record = crate::branch_catalog::read_catalog(&catalog_path)
        .expect("read catalog")
        .branches
        .into_iter()
        .find(|branch| branch.id == child_id)
        .expect("child catalog record");
    assert_eq!(
        child_record.state,
        crate::branch_catalog::BranchState::Ready
    );
    assert_eq!(child_record.parent_id, Some(parent_id));

    let _ = fs::remove_dir_all(database);
}

#[test]
fn combines_sealed_and_private_wal_recovery_evidence() {
    let sealed = crate::projection::StorageRecoveryReport {
        wal_present: true,
        wal_generation: Some(7),
        wal_replay_start_lsn: Some(3),
        next_lsn_after_replay: Some(9),
        replayed_wal_entries: 4,
        replayed_wal_bytes: 80,
        torn_tail_ignored: true,
        discarded_wal_tail_bytes: 6,
        torn_tail_reason: Some("sealed tail".to_string()),
        recovered_commit_epoch: 8,
        ..Default::default()
    };
    let private = crate::projection::StorageRecoveryReport {
        wal_present: true,
        wal_generation: Some(8),
        wal_replay_start_lsn: Some(9),
        next_lsn_after_replay: Some(11),
        replayed_wal_entries: 2,
        replayed_wal_bytes: 40,
        torn_tail_repaired: true,
        discarded_wal_tail_bytes: 3,
        torn_tail_reason: Some("private tail".to_string()),
        recovered_commit_epoch: 10,
        ..Default::default()
    };

    let combined = combine_recovery_reports(sealed, private);

    assert_eq!(combined.wal_generation, Some(8));
    assert_eq!(combined.wal_replay_start_lsn, Some(9));
    assert_eq!(combined.next_lsn_after_replay, Some(11));
    assert_eq!(combined.replayed_wal_entries, 6);
    assert_eq!(combined.replayed_wal_bytes, 120);
    assert!(combined.torn_tail_ignored);
    assert!(combined.torn_tail_repaired);
    assert_eq!(combined.discarded_wal_tail_bytes, 9);
    assert_eq!(
        combined.torn_tail_reason.as_deref(),
        Some("sealed root WAL: sealed tail; private WAL: private tail")
    );
    assert_eq!(combined.recovered_commit_epoch, 10);
}

#[test]
fn admits_a_child_directly_from_its_head_after_parent_directory_removal() {
    let project = temp_dir("direct-branch-admission");
    let parent_directory = project.join("former-parent");
    let objects = project.join("objects");
    let catalog_path = project.join("catalog.hawdb");
    let child_directory = project.join("branches/child");
    let child_head_path = child_directory.join("branch.head");
    let sibling_directory = project.join("branches/sibling");
    let sibling_head_path = sibling_directory.join("branch.head");
    fs::create_dir_all(&child_directory).expect("create child directory");
    fs::create_dir_all(&sibling_directory).expect("create sibling directory");

    let project_id =
        crate::branch_catalog::BranchId::new(hawdb_core::Uuid::from_u128(91)).expect("project id");
    let child_id =
        crate::branch_catalog::BranchId::new(hawdb_core::Uuid::from_u128(92)).expect("child id");
    let sibling_id =
        crate::branch_catalog::BranchId::new(hawdb_core::Uuid::from_u128(93)).expect("sibling id");
    let mut source_catalog = Catalog::default();
    let mut source = GraphStore::open(&parent_directory, &mut source_catalog).expect("open parent");
    source
        .create_node(
            &mut source_catalog,
            "Memory",
            BTreeMap::from([("id".into(), Value::Int(1))]),
        )
        .expect("create checkpoint node");
    source
        .checkpoint(&source_catalog)
        .expect("publish checkpoint");
    source
        .create_node(
            &mut source_catalog,
            "Memory",
            BTreeMap::from([("id".into(), Value::Int(2))]),
        )
        .expect("create sealed-WAL node");
    let prepared = source
        .prepare_immutable_root_handoff(&objects)
        .expect("prepare immutable root");
    let root_reference = prepared.root.object_reference().expect("root reference");
    let active_generation = prepared.rotation.next_generation;
    let active_wal_path = child_directory.join(crate::artifact_files::wal_generation_file(
        active_generation,
    ));
    crate::branch_head::create_child_branch_head(
        &child_head_path,
        crate::branch_head::ChildBranchHeadRequest {
            project_id: *project_id.as_uuid().as_bytes(),
            branch_id: *child_id.as_uuid().as_bytes(),
            sealed_root: root_reference,
            logical_commit_epoch: prepared.root.commit_epoch,
            active_wal_generation: active_generation,
            replay_start_lsn: prepared.root.sealed_wals[0].end_lsn,
            head_path: child_head_path.clone(),
            wal_path: active_wal_path.clone(),
        },
        u64::MAX,
    )
    .expect("create child head");
    let sibling_active_wal_path = sibling_directory.join(
        crate::artifact_files::wal_generation_file(active_generation),
    );
    crate::branch_head::create_child_branch_head(
        &sibling_head_path,
        crate::branch_head::ChildBranchHeadRequest {
            project_id: *project_id.as_uuid().as_bytes(),
            branch_id: *sibling_id.as_uuid().as_bytes(),
            sealed_root: root_reference,
            logical_commit_epoch: prepared.root.commit_epoch,
            active_wal_generation: active_generation,
            replay_start_lsn: prepared.root.sealed_wals[0].end_lsn,
            head_path: sibling_head_path.clone(),
            wal_path: sibling_active_wal_path,
        },
        u64::MAX,
    )
    .expect("create sibling head");
    let catalog = crate::branch_catalog::Catalog {
        project_id,
        revision: 1,
        branches: vec![
            crate::branch_catalog::BranchRecord {
                id: child_id,
                name: crate::branch_catalog::BranchName::new("child").expect("child branch name"),
                parent_id: None,
                source_commit_epoch: prepared.root.commit_epoch,
                base_root_digest: Some(*root_reference.sha256.as_bytes()),
                metadata_revision: 1,
                state: crate::branch_catalog::BranchState::Ready,
                owner: None,
                create_request_key: "child-create".to_string(),
                request_fingerprint: [9; 32],
                create_outcome: crate::branch_catalog::CreateOutcome::Succeeded,
            },
            crate::branch_catalog::BranchRecord {
                id: sibling_id,
                name: crate::branch_catalog::BranchName::new("sibling")
                    .expect("sibling branch name"),
                parent_id: None,
                source_commit_epoch: prepared.root.commit_epoch,
                base_root_digest: Some(*root_reference.sha256.as_bytes()),
                metadata_revision: 1,
                state: crate::branch_catalog::BranchState::Ready,
                owner: None,
                create_request_key: "sibling-create".to_string(),
                request_fingerprint: [10; 32],
                create_outcome: crate::branch_catalog::CreateOutcome::Succeeded,
            },
        ],
    };
    crate::branch_catalog::write_catalog(&catalog_path, &catalog).expect("write catalog");
    drop(source);
    fs::remove_dir_all(&parent_directory).expect("remove parent directory");

    let request = BranchAdmissionRequest {
        catalog_path: &catalog_path,
        branch_id: child_id,
        expected_metadata_revision: 1,
        head_path: &child_head_path,
        immutable_store_root: &objects,
        durability: DurabilityPolicy::default(),
        replay_config: WalReplayConfig::default(),
    };
    let mut admitted = GraphStore::admit_branch_from_head(request).expect("admit child directly");
    assert_eq!(admitted.store().node_count_for_label(None), 2);
    assert_eq!(admitted.head().sealed_root, root_reference);
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        let object_store = ImmutableObjectStore::open(&objects).unwrap();
        let data = admitted.store().durable.as_ref().unwrap().root_path();
        for binding in &prepared.root.checkpoint_bindings {
            let alias = std::fs::metadata(data.join(&binding.relative_path)).unwrap();
            let object = std::fs::metadata(object_store.object_path(binding.reference)).unwrap();
            assert_eq!(
                (alias.dev(), alias.ino()),
                (object.dev(), object.ino()),
                "direct admission copied {} instead of mounting its immutable object",
                binding.relative_path,
            );
        }
    }
    let sibling = GraphStore::admit_branch_from_head(BranchAdmissionRequest {
        catalog_path: &catalog_path,
        branch_id: sibling_id,
        expected_metadata_revision: 1,
        head_path: &sibling_head_path,
        immutable_store_root: &objects,
        durability: DurabilityPolicy::default(),
        replay_config: WalReplayConfig::default(),
    })
    .expect("admit sibling while child has its own writer lease");
    assert_eq!(sibling.store().node_count_for_label(None), 2);
    assert!(matches!(
        GraphStore::admit_branch_from_head(BranchAdmissionRequest {
            catalog_path: &catalog_path,
            branch_id: child_id,
            expected_metadata_revision: 1,
            head_path: &child_head_path,
            immutable_store_root: &objects,
            durability: DurabilityPolicy::default(),
            replay_config: WalReplayConfig::default(),
        }),
        Err(BranchAdmissionError::Lease(
            DatabaseDirectoryLeaseError::AlreadyOpen
        ))
    ));
    drop(sibling);

    {
        let (store, catalog) = admitted.store_and_catalog_mut();
        store
            .create_node(
                catalog,
                "Memory",
                BTreeMap::from([("id".into(), Value::Int(3))]),
            )
            .expect("write child private WAL");
    }
    let child_head_before_reopen = *admitted.head();
    drop(admitted);

    let reopened = GraphStore::admit_branch_from_head(BranchAdmissionRequest {
        catalog_path: &catalog_path,
        branch_id: child_id,
        expected_metadata_revision: 1,
        head_path: &child_head_path,
        immutable_store_root: &objects,
        durability: DurabilityPolicy::default(),
        replay_config: WalReplayConfig::default(),
    })
    .expect("reopen child directly");
    assert_eq!(reopened.store().node_count_for_label(None), 3);
    assert_eq!(
        *reopened.head(),
        child_head_before_reopen,
        "ordinary child DML extends the private WAL without rewriting its head"
    );

    drop(reopened);

    let mut remapped = crate::branch_catalog::read_catalog(&catalog_path)
        .expect("read catalog before remapping child");
    remapped
        .branches
        .iter_mut()
        .find(|branch| branch.id == child_id)
        .expect("child catalog record before remapping")
        .metadata_revision = 2;
    remapped.revision = 2;
    crate::branch_catalog::write_catalog(&catalog_path, &remapped)
        .expect("publish remapped catalog revision");
    assert!(matches!(
        GraphStore::admit_branch_from_head(BranchAdmissionRequest {
            catalog_path: &catalog_path,
            branch_id: child_id,
            expected_metadata_revision: 1,
            head_path: &child_head_path,
            immutable_store_root: &objects,
            durability: DurabilityPolicy::default(),
            replay_config: WalReplayConfig::default(),
        }),
        Err(BranchAdmissionError::StaleMetadataRevision {
            expected: 1,
            actual: 2,
        })
    ));

    for (revision, state, outcome) in [
        (
            3,
            crate::branch_catalog::BranchState::Creating,
            crate::branch_catalog::CreateOutcome::Pending,
        ),
        (
            4,
            crate::branch_catalog::BranchState::Deleting,
            crate::branch_catalog::CreateOutcome::Succeeded,
        ),
    ] {
        let child = remapped
            .branches
            .iter_mut()
            .find(|branch| branch.id == child_id)
            .expect("child catalog record before lifecycle rejection");
        child.metadata_revision = revision;
        child.state = state;
        child.create_outcome = outcome;
        remapped.revision = revision;
        crate::branch_catalog::write_catalog(&catalog_path, &remapped)
            .expect("publish non-ready catalog revision");
        assert!(matches!(
            GraphStore::admit_branch_from_head(BranchAdmissionRequest {
                catalog_path: &catalog_path,
                branch_id: child_id,
                expected_metadata_revision: revision,
                head_path: &child_head_path,
                immutable_store_root: &objects,
                durability: DurabilityPolicy::default(),
                replay_config: WalReplayConfig::default(),
            }),
            Err(BranchAdmissionError::InvalidState(actual)) if actual == state
        ));
    }

    crate::branch_catalog::write_catalog(&catalog_path, &catalog)
        .expect("restore ready catalog before WAL corruption test");
    let original_private_wal = fs::read(&active_wal_path).expect("read child private WAL");
    let mut corrupted_private_wal = original_private_wal.clone();
    corrupted_private_wal[0] ^= 0x01;
    fs::write(&active_wal_path, corrupted_private_wal).expect("corrupt child private WAL");
    assert!(matches!(
        GraphStore::admit_branch_from_head(BranchAdmissionRequest {
            catalog_path: &catalog_path,
            branch_id: child_id,
            expected_metadata_revision: 1,
            head_path: &child_head_path,
            immutable_store_root: &objects,
            durability: DurabilityPolicy::default(),
            replay_config: WalReplayConfig::default(),
        }),
        Err(BranchAdmissionError::Recovery(_))
    ));

    fs::write(&active_wal_path, &original_private_wal)
        .expect("restore child private WAL before torn-tail test");
    let runtime_directory = child_directory.join("runtime");
    fs::remove_dir_all(&runtime_directory).expect("remove prior successful runtime");
    fs::OpenOptions::new()
        .append(true)
        .open(&active_wal_path)
        .expect("open child private WAL for torn suffix")
        .write_all(&[0x01])
        .expect("append torn private WAL suffix");
    let torn_request = || BranchAdmissionRequest {
        catalog_path: &catalog_path,
        branch_id: child_id,
        expected_metadata_revision: 1,
        head_path: &child_head_path,
        immutable_store_root: &objects,
        durability: DurabilityPolicy::default(),
        replay_config: WalReplayConfig::default(),
    };
    let mut cleaned = false;
    assert!(matches!(
        GraphStore::admit_branch_from_head_with_cleanup(torn_request(), false, |runtime| {
            assert!(runtime.exists(), "recovery materialized the failed runtime");
            // Pause at the cleanup boundary and run a contending opener on
            // another thread. It must fail before touching runtime files.
            std::thread::scope(|scope| {
                let retry = scope.spawn(|| GraphStore::admit_branch_from_head(torn_request()));
                assert!(matches!(
                    retry.join().expect("contending opener must not panic"),
                    Err(BranchAdmissionError::Lease(
                        DatabaseDirectoryLeaseError::AlreadyOpen
                    ))
                ));
            });
            fs::remove_dir_all(runtime).expect("cleanup failed branch runtime");
            cleaned = true;
        }),
        Err(BranchAdmissionError::Recovery(_))
    ));
    assert!(cleaned, "torn-tail failure must reach the cleanup boundary");
    assert!(
        !runtime_directory.exists(),
        "failed admission must remove its materialized runtime"
    );
    fs::write(&active_wal_path, original_private_wal).expect("restore valid private WAL");
    let retried = GraphStore::admit_branch_from_head(torn_request())
        .expect("retry admission after cleanup releases the target lease");
    assert_eq!(retried.store().node_count_for_label(None), 3);
    drop(retried);

    let _ = fs::remove_dir_all(project);
}
