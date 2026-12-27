// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

//! Typed branch metadata lifecycle for the embedded database facade.
//!
//! Durable head publication and branch opening remain storage-owned. This
//! module provides the stable identity/state surface without exposing catalog
//! paths or filesystem records to callers.

use super::Database;
use crate::error::HawDBError;
use hawdb_core::Uuid;
pub use hawdb_storage::branch_abandonment::{
    BranchAbandonmentAcknowledgement, BranchAbandonmentLimits, BranchAbandonmentPlan,
    BranchAbandonmentReport,
};
use hawdb_storage::branch_catalog as storage;
use hawdb_storage::branch_head;
pub use hawdb_storage::branch_reclamation::{BranchReclamationLimits, BranchReclamationReport};
use hawdb_storage::ownership::DatabaseDirectoryLease;
use std::fmt::{self, Display, Formatter};
use std::path::{Path, PathBuf};
use std::sync::Arc;

const BRANCH_DIRECTORY: &str = "branches";
const BRANCH_CATALOG_FILE: &str = "catalog.hawdb";

#[cfg(test)]
std::thread_local! {
    static INTERRUPT_MAIN_BOOTSTRAP_AFTER_HEAD: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
    static AFTER_BRANCH_SOURCE_SEAL: std::cell::RefCell<Option<Box<dyn FnOnce()>>> = const { std::cell::RefCell::new(None) };
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum BranchSelector {
    Id(Uuid),
    Name(String),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BranchCreateRequest {
    pub name: Option<String>,
    pub parent: BranchSelector,
    pub expected_source_commit_epoch: u64,
    pub owner: Option<String>,
    pub idempotency_key: String,
}

#[cfg(test)]
mod tests;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BranchLifecycleState {
    Creating,
    Ready,
    Deleting,
    Deleted,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BranchInfo {
    pub id: Uuid,
    pub name: String,
    pub parent_id: Option<Uuid>,
    pub source_commit_epoch: u64,
    pub metadata_revision: u64,
    pub state: BranchLifecycleState,
    pub owner: Option<String>,
}

#[derive(Debug)]
pub enum BranchLifecycleError {
    InMemoryDatabase,
    Storage(String),
    Runtime(HawDBError),
    CatalogIo(std::io::Error),
    Catalog(storage::CatalogError),
    Transition(storage::CatalogTransitionError),
    LeaseUnavailable(hawdb_storage::ownership::DatabaseDirectoryLeaseError),
    UnknownBranch,
    RootBranchImmutable,
    Admission(hawdb_storage::store::BranchAdmissionError),
    SourceBusy(&'static str),
}

impl Display for BranchLifecycleError {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> fmt::Result {
        match self {
            Self::InMemoryDatabase => {
                formatter.write_str("branch lifecycle requires a durable database")
            }
            Self::Storage(message) => {
                write!(formatter, "branch storage operation failed: {message}")
            }
            Self::Runtime(error) => Display::fmt(error, formatter),
            Self::CatalogIo(error) => write!(formatter, "branch catalog I/O failed: {error}"),
            Self::Catalog(error) => write!(formatter, "branch catalog is invalid: {error}"),
            Self::Transition(error) => {
                write!(formatter, "branch lifecycle transition failed: {error}")
            }
            Self::LeaseUnavailable(error) => {
                write!(
                    formatter,
                    "branch lifecycle branch lease is unavailable: {error}"
                )
            }
            Self::UnknownBranch => formatter.write_str("branch does not exist"),
            Self::RootBranchImmutable => formatter.write_str("the root branch cannot be deleted"),
            Self::Admission(error) => Display::fmt(error, formatter),
            Self::SourceBusy(resource) => write!(formatter, "source branch is busy: {resource}"),
        }
    }
}

impl std::error::Error for BranchLifecycleError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Runtime(error) => Some(error),
            Self::CatalogIo(error) => Some(error),
            Self::Catalog(error) => Some(error),
            Self::Transition(error) => Some(error),
            Self::LeaseUnavailable(error) => Some(error),
            Self::Admission(error) => Some(error),
            _ => None,
        }
    }
}

impl BranchLifecycleError {
    fn storage(error: impl std::error::Error + 'static) -> Self {
        Self::Runtime(HawDBError::from_storage_error(error))
    }
}

impl From<storage::CatalogFileTransitionError> for BranchLifecycleError {
    fn from(error: storage::CatalogFileTransitionError) -> Self {
        match error {
            storage::CatalogFileTransitionError::Io(error) => Self::CatalogIo(error),
            storage::CatalogFileTransitionError::Transition(error) => Self::Transition(error),
        }
    }
}

impl From<BranchLifecycleError> for HawDBError {
    fn from(error: BranchLifecycleError) -> Self {
        if let BranchLifecycleError::Runtime(error) = error {
            return error;
        }
        if let BranchLifecycleError::SourceBusy(resource) = error {
            return HawDBError::branch_busy(resource);
        }
        if matches!(
            error,
            BranchLifecycleError::Admission(hawdb_storage::store::BranchAdmissionError::Busy(_))
                | BranchLifecycleError::Admission(
                    hawdb_storage::store::BranchAdmissionError::Lease(
                        hawdb_storage::ownership::DatabaseDirectoryLeaseError::AlreadyOpen
                    )
                )
        ) {
            return HawDBError::branch_busy("target runtime or project metadata");
        }
        if let BranchLifecycleError::Admission(
            hawdb_storage::store::BranchAdmissionError::Recovery(error),
        ) = error
        {
            return error;
        }
        HawDBError::from_storage_error(error)
    }
}

fn state(state: storage::BranchState) -> BranchLifecycleState {
    match state {
        storage::BranchState::Creating => BranchLifecycleState::Creating,
        storage::BranchState::Ready => BranchLifecycleState::Ready,
        storage::BranchState::Deleting => BranchLifecycleState::Deleting,
        storage::BranchState::Deleted => BranchLifecycleState::Deleted,
    }
}

pub(super) fn branch_info(branch: &storage::BranchRecord) -> BranchInfo {
    BranchInfo {
        id: branch.id.as_uuid(),
        name: branch.name.as_str().to_string(),
        parent_id: branch.parent_id.map(storage::BranchId::as_uuid),
        source_commit_epoch: branch.source_commit_epoch,
        metadata_revision: branch.metadata_revision,
        state: state(branch.state),
        owner: branch.owner.clone(),
    }
}

#[derive(Debug, Clone)]
pub(super) struct BranchSelection {
    pub(super) record: storage::BranchRecord,
}

#[derive(Debug, Clone)]
pub(super) struct CurrentBranch {
    pub info: BranchInfo,
    pub commit_epoch: u64,
    pub durability: hawdb_storage::config::DurabilityPolicy,
}

fn create_result_info(branch: &storage::BranchRecord) -> Result<BranchInfo, BranchLifecycleError> {
    if matches!(
        branch.create_outcome,
        storage::CreateOutcome::Aborted | storage::CreateOutcome::Abandoned
    ) {
        return Err(BranchLifecycleError::Transition(
            storage::CatalogTransitionError::InvalidState("branch creation was aborted"),
        ));
    }
    let mut info = branch_info(branch);
    if branch.create_outcome == storage::CreateOutcome::Pending {
        info.state = BranchLifecycleState::Ready;
        info.metadata_revision =
            info.metadata_revision
                .checked_add(1)
                .ok_or(BranchLifecycleError::Transition(
                    storage::CatalogTransitionError::Overflow(
                        "create completion metadata revision",
                    ),
                ))?;
    }
    Ok(info)
}

fn selector_matches(branch: &storage::BranchRecord, selector: &BranchSelector) -> bool {
    match selector {
        BranchSelector::Id(id) => branch.id.as_uuid() == *id,
        BranchSelector::Name(name) => branch.name.as_str() == name,
    }
}

// Deleted receipts retain names but no longer reserve them. Preserve
// historical lookup only when no current incarnation owns the name.
pub(super) fn prefer_current_branch<T>(
    matching: impl Iterator<Item = T>,
    is_deleted: impl FnMut(&T) -> bool,
) -> Option<T> {
    matching.min_by_key(is_deleted)
}

fn resolve_branch_record<'a>(
    catalog: &'a storage::Catalog,
    selector: &BranchSelector,
) -> Option<&'a storage::BranchRecord> {
    let mut matching = catalog
        .branches
        .iter()
        .filter(|branch| selector_matches(branch, selector));
    match selector {
        BranchSelector::Id(_) => matching.next(),
        BranchSelector::Name(_) => prefer_current_branch(matching, |branch| {
            branch.state == storage::BranchState::Deleted
        }),
    }
}

fn request_fingerprint(request: &BranchCreateRequest) -> [u8; 32] {
    let parent = match &request.parent {
        BranchSelector::Id(id) => ("id", id.to_string()),
        BranchSelector::Name(name) => ("name", name.clone()),
    };
    // Preserve option tags and field boundaries in the durable request identity.
    let encoded = serde_json::to_vec(&(
        "hawdb-branch-create-v2",
        &request.name,
        parent,
        request.expected_source_commit_epoch,
        &request.owner,
        &request.idempotency_key,
    ))
    .expect("branch request contains only JSON-serializable scalar fields");
    *hawdb_integrity::sha256(&encoded).as_bytes()
}

pub(super) fn join_branch_catalog_path(root: &Path) -> Arc<Path> {
    let capacity = root
        .as_os_str()
        .len()
        .saturating_add(BRANCH_DIRECTORY.len())
        .saturating_add(BRANCH_CATALOG_FILE.len())
        .saturating_add(2);
    let mut path = PathBuf::with_capacity(capacity);
    path.push(root);
    path.push(BRANCH_DIRECTORY);
    path.push(BRANCH_CATALOG_FILE);
    Arc::from(path)
}

impl Database {
    fn project_metadata_for_mutation(
        &self,
    ) -> crate::error::Result<hawdb_storage::branch_project::ProjectMetadata> {
        if let Some(project) = self.runtime.captured_project() {
            project.require_original_namespace()?;
            return project.metadata();
        }
        let root = self.project_root_path.as_ref().ok_or_else(|| {
            HawDBError::Storage("branch metadata requires a persistent project".into())
        })?;
        hawdb_storage::branch_project::ProjectMetadata::open(root, self.config.max_open_files)
    }

    /// The last pending-create scan, including incomplete outcomes. Read-only
    /// and in-memory opens do not scan and return `None`. This admits no data.
    pub fn branch_create_recovery_report(&self) -> Option<&super::BranchCreateRecoveryReport> {
        self.branch_create_recovery.as_ref()
    }

    /// Outcome of this handle's successful writable main admission retirement of the legacy
    /// root-layout files adopted by `main`'s bootstrap (#2162, #2170).
    /// Retirement never fails the open; a report with pending files or a
    /// `last_error` means one copy of the adopted generation stays on disk
    /// (reclamation keeps `main`'s bootstrap root) until a later writable
    /// main admission removes them. Before successful main admission, and for
    /// read-only and in-memory opens, returns `None`.
    pub fn legacy_bootstrap_retirement_report(
        &self,
    ) -> Option<&super::LegacyBootstrapRetirementReport> {
        self.runtime.legacy_bootstrap_retirement.get()
    }

    /// Retry pending child receipts with explicit aggregate bounds, without
    /// requiring main or any healthy child runtime to close first.
    pub fn recover_pending_branch_creates(
        &mut self,
        limits: super::BranchCreateRecoveryLimits,
    ) -> crate::error::Result<super::BranchCreateRecoveryReport> {
        let _descriptor_operation = self.internal_descriptor_operation()?;
        self.ensure_branch_writable()?;
        let metadata = self.project_metadata_for_mutation()?;
        let report = metadata.recover_pending_creates(limits)?;
        self.branch_create_recovery = Some(report.clone());
        Ok(report)
    }

    /// Plan explicit abandonment of a pending create without admitting main.
    /// Close all data runtimes first. Evidence includes the complete immutable
    /// namespace and is retained indefinitely, including unrelated objects.
    pub fn inspect_pending_branch_abandonment(
        &self,
        branch_id: Uuid,
        limits: BranchAbandonmentLimits,
    ) -> crate::error::Result<BranchAbandonmentPlan> {
        self.ensure_branch_writable()?;
        self.ensure_branch_work_idle()?;
        let metadata = self.project_metadata_for_mutation()?;
        metadata.inspect_pending_branch_abandonment(branch_id, limits)
    }

    /// Abandon only the exact inspected pending create after explicit approval
    /// of possible data loss. Quarantine is durable before catalog publication.
    pub fn abandon_pending_branch(
        &mut self,
        acknowledgement: BranchAbandonmentAcknowledgement,
    ) -> crate::error::Result<BranchAbandonmentReport> {
        self.ensure_branch_writable()?;
        self.ensure_branch_work_idle()?;
        let metadata = self.project_metadata_for_mutation()?;
        metadata.abandon_pending_branch(acknowledgement)
    }

    /// Reclaims unreachable immutable objects and deleted branch directories.
    /// Keep calling after readers or other branch owners retire if the report
    /// indicates a conservative deferral, and while it reports
    /// `pending_objects` (the per-pass `limits` budget was reached or a
    /// removal failed). Checkpoints already run a bounded automatic pass
    /// (#1736). This never expires live branches.
    /// Registered readers, prepared publications and jobs retain their exact
    /// immutable roots. Unregistered internal jobs still fail closed.
    pub fn reclaim_branch_storage(
        &mut self,
        limits: BranchReclamationLimits,
    ) -> crate::error::Result<BranchReclamationReport> {
        let _descriptor_operation = self.internal_descriptor_operation()?;
        self.ensure_branch_writable()?;
        if self.derived_artifact_jobs.jobs().iter().any(|job| {
            job.status != hawdb_artifact::DerivedArtifactJobStatus::Succeeded
                && !self.derived_artifact_root_pins.contains_key(&job.id)
        }) {
            return Err(BranchLifecycleError::SourceBusy("unregistered background roots").into());
        }
        let _checkpoint_suspension = self
            .runtime
            .suspend_automatic_checkpoint()
            .map_err(BranchLifecycleError::Runtime)?;
        // A parked automatic source is an internal snapshot, not an external
        // reader that should indefinitely defer explicit branch reclamation.
        self.runtime.release_suspended_checkpoint_source()?;
        self.runtime.get_mut()?.store.reclaim_branch_storage(limits)
    }

    fn ensure_branch_work_idle(&self) -> Result<(), BranchLifecycleError> {
        if self.derived_artifact_jobs.jobs().iter().any(|job| {
            matches!(
                job.status,
                hawdb_artifact::DerivedArtifactJobStatus::Pending
                    | hawdb_artifact::DerivedArtifactJobStatus::Running
                    | hawdb_artifact::DerivedArtifactJobStatus::Failed
            )
        }) {
            return Err(BranchLifecycleError::SourceBusy(
                "unfinished background work",
            ));
        }
        Ok(())
    }

    fn ensure_branch_writable(&self) -> Result<(), BranchLifecycleError> {
        if self.config.read_only {
            return Err(BranchLifecycleError::Runtime(HawDBError::ReadOnly {
                operation: "change_branch_metadata",
            }));
        }
        Ok(())
    }

    pub(super) fn branch_catalog_path(&self) -> Result<PathBuf, BranchLifecycleError> {
        let root = self
            .project_root_path
            .clone()
            .or_else(|| {
                self.runtime.peek().and_then(|runtime| {
                    runtime
                        .store
                        .durable_root_path()
                        .map(|path| path.to_path_buf())
                })
            })
            .ok_or(BranchLifecycleError::InMemoryDatabase)?;
        Ok(root.join(BRANCH_DIRECTORY).join(BRANCH_CATALOG_FILE))
    }

    pub(super) fn current_branch(&self) -> crate::error::Result<Option<CurrentBranch>> {
        let runtime = self.runtime.get()?;
        Ok(self.current_branch_from_runtime(&runtime))
    }

    pub(super) fn current_branch_from_runtime(
        &self,
        runtime: &super::runtime_cell::AdmittedBranchRuntime,
    ) -> Option<CurrentBranch> {
        runtime
            .branch_selection
            .as_ref()
            .map(|selection| CurrentBranch {
                info: branch_info(&selection.record),
                commit_epoch: runtime.store.commit_epoch(),
                durability: self.durability,
            })
    }

    pub(super) fn branch_catalog_path_from_runtime(
        &self,
        runtime: &super::runtime_cell::AdmittedBranchRuntime,
    ) -> Result<Arc<Path>, BranchLifecycleError> {
        if let Some(path) = self.branch_catalog_path.as_ref() {
            return Ok(Arc::clone(path));
        }
        let root = self
            .project_root_path
            .as_deref()
            .or_else(|| runtime.store.durable_root_path())
            .ok_or(BranchLifecycleError::InMemoryDatabase)?;
        Ok(join_branch_catalog_path(root))
    }

    fn admit_branch_record(
        &self,
        record: &storage::BranchRecord,
    ) -> Result<hawdb_storage::store::AdmittedBranchStore, BranchLifecycleError> {
        if let Some(project) = self.runtime.captured_project() {
            return hawdb_storage::store::GraphStore::admit_captured_branch(
                hawdb_storage::store::CapturedBranchAdmissionRequest {
                    project,
                    branch_id: record.id,
                    expected_metadata_revision: record.metadata_revision,
                    durability: self.durability,
                    replay_config: self.branch_replay_config(),
                    read_only: self.config.read_only,
                },
            )
            .map_err(BranchLifecycleError::Admission);
        }
        let catalog_path = self.branch_catalog_path()?;
        let head_path = self.branch_head_path(record.id.as_uuid())?;
        let objects = catalog_path
            .parent()
            .expect("catalog parent")
            .join("objects");
        let admit = if self.config.read_only {
            hawdb_storage::store::GraphStore::admit_read_only_branch_from_head
        } else {
            hawdb_storage::store::GraphStore::admit_branch_from_head
        };
        admit(hawdb_storage::store::BranchAdmissionRequest {
            catalog_path: &catalog_path,
            branch_id: record.id,
            expected_metadata_revision: record.metadata_revision,
            head_path: &head_path,
            immutable_store_root: &objects,
            durability: self.durability,
            replay_config: self.branch_replay_config(),
        })
        .map_err(BranchLifecycleError::Admission)
    }
    fn branch_replay_config(&self) -> hawdb_storage::config::WalReplayConfig {
        self.config.wal_replay_config()
    }

    pub(super) fn use_branch(
        &mut self,
        selector: BranchSelector,
    ) -> Result<(), BranchLifecycleError> {
        let _descriptor_operation = self
            .internal_descriptor_operation()
            .map_err(BranchLifecycleError::Runtime)?;
        if let Some(runtime) = self.runtime.peek() {
            runtime
                .store
                .ensure_usable()
                .map_err(BranchLifecycleError::storage)?;
        }
        let catalog = self.read_branch_catalog()?;
        let record = resolve_branch_record(&catalog, &selector)
            .cloned()
            .ok_or(BranchLifecycleError::UnknownBranch)?;
        if record.state != storage::BranchState::Ready {
            return Err(BranchLifecycleError::Transition(
                storage::CatalogTransitionError::InvalidState("selection target is not ready"),
            ));
        }
        let current_selection = self
            .runtime
            .peek()
            .and_then(|runtime| runtime.branch_selection.clone());
        if let Some(selection) = current_selection
            && selection.record.id == record.id
        {
            let refresh = selection.record.metadata_revision != record.metadata_revision;
            let mut runtime = self
                .runtime
                .get_mut()
                .map_err(BranchLifecycleError::Runtime)?;
            if refresh {
                runtime
                    .store
                    .refresh_admitted_branch_metadata(record.metadata_revision)
                    .map_err(BranchLifecycleError::Admission)?;
            }
            runtime.branch_selection = Some(BranchSelection { record });
            return Ok(());
        }
        self.ensure_branch_work_idle()?;
        let _checkpoint_suspension = if self.runtime.peek().is_some() {
            self.runtime
                .suspend_automatic_checkpoint()
                .map_err(BranchLifecycleError::Runtime)?
        } else {
            None
        };
        let _resources = self
            .runtime
            .reserve_target_admission_resources()
            .map_err(BranchLifecycleError::Runtime)?;
        let branch_id = record.id;
        let admitted = self.admit_branch_record(&record)?;
        let (store, schema) = admitted.into_parts();
        let mut candidate = Self::new_with_config(self.config.clone());
        {
            let mut runtime = candidate
                .runtime
                .get_mut()
                .map_err(BranchLifecycleError::Runtime)?;
            runtime.catalog = schema;
            runtime.store = store;
            runtime.branch_selection = Some(BranchSelection { record });
            super::configure_search_projection_changefeed(&mut runtime.store, &self.config);
            super::configure_relational_fast_paths(&mut runtime.store, &self.config);
        }
        candidate.project_root_path = self.project_root_path.clone();
        candidate.branch_catalog_path = self.branch_catalog_path.clone();
        candidate.durability = self.durability;
        candidate.local_qos_scheduler = self.local_qos_scheduler.clone();
        if let Some(governor) = &self.runtime_governor {
            candidate.set_runtime_governor(governor.clone());
        }
        candidate.set_telemetry_sink(self.telemetry.clone());
        candidate.set_wal_sync_telemetry_enabled(self.wal_sync_telemetry_enabled);
        candidate
            .set_disk_capacity_observer(self.disk_capacity_observer.clone())
            .map_err(BranchLifecycleError::storage)?;
        if !candidate.config.read_only {
            candidate
                .complete_required_relational_row_checkpoint("branch selection")
                .map_err(BranchLifecycleError::storage)?;
        }
        if !candidate.config.relational_only_v9_recovery {
            candidate
                .apply_engine_system_schema()
                .map_err(BranchLifecycleError::storage)?;
        }
        {
            let mut runtime = candidate
                .runtime
                .get_mut()
                .map_err(BranchLifecycleError::Runtime)?;
            runtime.projection_consumers =
                super::search_projection_consumer::ConsumerRegistry::load(
                    runtime.store.search_projection_registry_root(),
                    runtime.store.search_projection_database_identity(),
                );
        }
        // Replace only after complete candidate validation. Old snapshots own
        // their schema/store/pins; completed jobs remain on the host handle.
        candidate
            .runtime
            .arm_automatic(
                &candidate.config,
                candidate.local_qos_scheduler.clone(),
                candidate.runtime_governor.clone(),
            )
            .map_err(BranchLifecycleError::Runtime)?;
        candidate
            .runtime
            .retain_project_capture(self.runtime.captured_project().cloned());
        let previous_retirement = self.runtime.legacy_bootstrap_retirement.get().cloned();
        self.runtime = candidate.runtime;
        drop(_resources);
        let retirement = if self.config.read_only {
            None
        } else {
            self.runtime
                .captured_project()
                .and_then(|project| project.retire_admitted_legacy_bootstrap_artifacts(branch_id))
        };
        if let Some(report) = retirement.or(previous_retirement) {
            let _ = self.runtime.legacy_bootstrap_retirement.set(report);
        }
        Ok(())
    }

    fn branch_directory(&self, id: Uuid) -> Result<PathBuf, BranchLifecycleError> {
        Ok(self
            .branch_catalog_path()?
            .parent()
            .expect("branch catalog has a parent")
            .join(id.to_string()))
    }

    pub(super) fn branch_head_path(&self, id: Uuid) -> Result<PathBuf, BranchLifecycleError> {
        Ok(self.branch_directory(id)?.join("branch.head"))
    }

    fn branch_wal_path(&self, id: Uuid, generation: u64) -> Result<PathBuf, BranchLifecycleError> {
        Ok(self
            .branch_directory(id)?
            .join(hawdb_storage::artifact_files::wal_generation_file(
                generation,
            )))
    }

    fn read_branch_catalog(&self) -> Result<storage::Catalog, BranchLifecycleError> {
        if let Some(project) = self.runtime.captured_project() {
            return project
                .metadata()
                .map(hawdb_storage::branch_project::ProjectMetadata::into_catalog)
                .map_err(BranchLifecycleError::Runtime);
        }
        storage::read_catalog(&self.branch_catalog_path()?).map_err(BranchLifecycleError::CatalogIo)
    }

    /// Bootstrap helper that reserves the durable catalog's immutable root.
    /// Ordinary writable project open coordinates this with a complete main
    /// closure and publishes the project selector only after validation.
    pub fn initialize_branch_catalog(
        &self,
        project_id: Uuid,
        main_branch_id: Uuid,
    ) -> Result<BranchInfo, BranchLifecycleError> {
        Ok(branch_info(&self.initialize_branch_catalog_record(
            project_id,
            main_branch_id,
        )?))
    }

    fn initialize_branch_catalog_record(
        &self,
        project_id: Uuid,
        main_branch_id: Uuid,
    ) -> Result<storage::BranchRecord, BranchLifecycleError> {
        self.ensure_branch_writable()?;
        let path = self.branch_catalog_path()?;
        let project = storage::BranchId::new(project_id).map_err(BranchLifecycleError::Catalog)?;
        let main = storage::BranchId::new(main_branch_id).map_err(BranchLifecycleError::Catalog)?;
        storage::initialize_catalog_file(&path, project, main).map_err(Into::into)
    }

    /// Bootstrap helper that publishes the checkpoint-covered legacy state as
    /// the initial main head and private WAL. Published projects only verify
    /// the requested identities here, without admitting a data runtime.
    /// Subsequent ordinary writes and checkpoints use the selected branch.
    pub fn initialize_main_branch(
        &mut self,
        project_id: Uuid,
        main_branch_id: Uuid,
    ) -> Result<BranchInfo, BranchLifecycleError> {
        self.ensure_branch_writable()?;
        if self.runtime.peek().is_none()
            || self
                .runtime
                .peek()
                .is_some_and(|runtime| runtime.store.admitted_branch_head().is_some())
        {
            let catalog = self.read_branch_catalog()?;
            let main = catalog
                .branches
                .iter()
                .find(|record| record.name.as_str() == "main" && record.parent_id.is_none())
                .ok_or(BranchLifecycleError::UnknownBranch)?;
            if catalog.project_id.as_uuid() != project_id
                || main.id.as_uuid() != main_branch_id
                || main.state != storage::BranchState::Ready
                || main.base_root_digest.is_none()
            {
                return Err(BranchLifecycleError::Storage(
                    "main initialization differs from the published project identity".into(),
                ));
            }
            return Ok(branch_info(main));
        }
        let proposed = hawdb_storage::branch_project::ProjectSelector::new(
            storage::BranchId::new(project_id).map_err(BranchLifecycleError::Catalog)?,
            storage::BranchId::new(main_branch_id).map_err(BranchLifecycleError::Catalog)?,
        )
        .map_err(BranchLifecycleError::Runtime)?;
        let reserved = self
            .runtime
            .get_mut()
            .map_err(BranchLifecycleError::Runtime)?
            .store
            .reserve_branch_project_identity(proposed)
            .map_err(BranchLifecycleError::Runtime)?;
        if reserved != proposed {
            return Err(BranchLifecycleError::Storage(
                "main initialization differs from the durable bootstrap identity".into(),
            ));
        }
        let main = self.initialize_branch_catalog_record(project_id, main_branch_id)?;
        let head_path = self.branch_head_path(main.id.as_uuid())?;
        let head = if hawdb_storage::file_io::try_exists(&head_path)
            .map_err(BranchLifecycleError::CatalogIo)?
        {
            let head =
                branch_head::read_branch_head(&head_path).map_err(BranchLifecycleError::storage)?;
            if head.project_id != *project_id.as_bytes()
                || head.branch_id != *main_branch_id.as_bytes()
            {
                return Err(BranchLifecycleError::Storage(
                    "existing main head identity does not match the catalog".to_string(),
                ));
            }
            head
        } else {
            if main.base_root_digest.is_some() {
                return Err(BranchLifecycleError::Storage(
                    "initialized main branch is missing its head".to_string(),
                ));
            }
            let branch_directory = head_path
                .parent()
                .expect("branch head has a parent directory");
            hawdb_storage::file_io::create_dir_all(branch_directory)
                .map_err(BranchLifecycleError::CatalogIo)?;
            let objects = self
                .branch_catalog_path()?
                .parent()
                .expect("branch catalog has a parent")
                .join("objects");
            self.runtime
                .get_mut()
                .map_err(BranchLifecycleError::Runtime)?
                .store
                .initialize_immutable_root_head(
                    &objects,
                    &head_path,
                    *project_id.as_bytes(),
                    *main_branch_id.as_bytes(),
                )
                .map_err(BranchLifecycleError::storage)?
        };
        let catalog_path = self.branch_catalog_path()?;
        let objects = hawdb_storage::immutable_object::ImmutableObjectStore::open(
            catalog_path
                .parent()
                .expect("branch catalog has a parent")
                .join("objects"),
        )
        .map_err(BranchLifecycleError::storage)?;
        let root_bytes = objects
            .read(head.sealed_root)
            .map_err(BranchLifecycleError::storage)?;
        let root = hawdb_storage::sealed_root::SealedRoot::decode(&root_bytes)
            .map_err(BranchLifecycleError::storage)?;
        let wal = branch_head::active_wal_identity_from_file(
            &self.branch_wal_path(main.id.as_uuid(), head.active_wal.generation)?,
            head.active_wal.generation,
            head.active_wal.replay_start_lsn,
            head.active_wal.byte_length,
        )
        .map_err(BranchLifecycleError::storage)?;
        if root.commit_epoch != head.logical_commit_epoch || wal != head.active_wal {
            return Err(BranchLifecycleError::Storage(
                "initial main root/WAL does not match its head".to_string(),
            ));
        }
        let project = storage::BranchId::new(project_id).map_err(BranchLifecycleError::Catalog)?;
        let main = storage::BranchId::new(main_branch_id).map_err(BranchLifecycleError::Catalog)?;
        #[cfg(test)]
        if INTERRUPT_MAIN_BOOTSTRAP_AFTER_HEAD.with(|interrupt| interrupt.replace(false)) {
            return Err(BranchLifecycleError::Storage(
                "injected main bootstrap interruption after head publication".into(),
            ));
        }
        let branch = storage::bind_main_head_file(
            &catalog_path,
            project,
            main,
            *head.sealed_root.sha256.as_bytes(),
            head.logical_commit_epoch,
        )?;
        Ok(branch_info(&branch))
    }

    pub fn list_branches(&self) -> Result<Vec<BranchInfo>, BranchLifecycleError> {
        let path = self.branch_catalog_path()?;
        if !hawdb_storage::file_io::try_exists(&path).map_err(BranchLifecycleError::CatalogIo)? {
            return Ok(Vec::new());
        }
        Ok(self
            .read_branch_catalog()?
            .branches
            .iter()
            .map(branch_info)
            .collect())
    }

    pub fn describe_branch(
        &self,
        selector: BranchSelector,
    ) -> Result<BranchInfo, BranchLifecycleError> {
        let catalog = self.read_branch_catalog()?;
        let branch = resolve_branch_record(&catalog, &selector)
            .ok_or(BranchLifecycleError::UnknownBranch)?;
        Ok(branch_info(branch))
    }

    /// Publishes a durable delete transition for one resolved branch identity.
    ///
    /// The branch lease is acquired before the metadata transition, and the
    /// storage kernel revalidates the observed revision while holding the
    /// metadata lease. After `Deleting` is durable the temporary lease is
    /// released before finalization. An admitted runtime retains this same
    /// target lease, and admission must reject the durable tombstone. A crash
    /// after `Deleting` is published can be resumed by retrying this operation;
    /// the branch UUID is never reused.
    ///
    /// Retrying an already-`Deleting` branch while its lease is held returns
    /// its current pending state. Only `Deleted` confirms finalization; after
    /// the lease is released a retry can finish that same deletion.
    pub fn delete_branch(
        &self,
        selector: BranchSelector,
    ) -> Result<BranchInfo, BranchLifecycleError> {
        self.delete_branch_with_revision(selector, None)
    }

    pub(super) fn delete_branch_at_revision(
        &self,
        id: Uuid,
        expected_metadata_revision: u64,
    ) -> Result<BranchInfo, BranchLifecycleError> {
        self.delete_branch_with_revision(BranchSelector::Id(id), Some(expected_metadata_revision))
    }

    fn delete_branch_with_revision(
        &self,
        selector: BranchSelector,
        expected_metadata_revision: Option<u64>,
    ) -> Result<BranchInfo, BranchLifecycleError> {
        let _descriptor_operation = self
            .internal_descriptor_operation()
            .map_err(BranchLifecycleError::Runtime)?;
        self.ensure_branch_writable()?;
        let path = self.branch_catalog_path()?;
        let catalog = self.read_branch_catalog()?;
        let branch = resolve_branch_record(&catalog, &selector)
            .cloned()
            .ok_or(BranchLifecycleError::UnknownBranch)?;
        if branch.name.as_str() == "main" {
            return Err(BranchLifecycleError::RootBranchImmutable);
        }
        if self.runtime.peek().is_some_and(|runtime| {
            runtime
                .branch_selection
                .as_ref()
                .is_some_and(|selection| selection.record.id == branch.id)
        }) {
            return Err(BranchLifecycleError::Transition(
                storage::CatalogTransitionError::InvalidState("selected branch cannot be deleted"),
            ));
        }
        if branch.state == storage::BranchState::Deleted {
            return Ok(branch_info(&branch));
        }
        if branch.state == storage::BranchState::Creating {
            return Err(BranchLifecycleError::Transition(
                storage::CatalogTransitionError::InvalidState("branch creation is not complete"),
            ));
        }

        let branch_lease =
            match DatabaseDirectoryLease::acquire(&self.branch_directory(branch.id.as_uuid())?) {
                Ok(lease) => lease,
                Err(hawdb_storage::ownership::DatabaseDirectoryLeaseError::AlreadyOpen)
                    if branch.state == storage::BranchState::Deleting =>
                {
                    // Deleting is already durable and cannot become Ready again.
                    // Report its current outcome without finalizing under an owner.
                    return self.describe_branch(BranchSelector::Id(branch.id.as_uuid()));
                }
                Err(error) => return Err(BranchLifecycleError::LeaseUnavailable(error)),
            };
        let request = storage::DeleteRequest {
            id: branch.id,
            expected_metadata_revision: expected_metadata_revision
                .unwrap_or(branch.metadata_revision),
        };
        let reservation = match storage::begin_delete_file(&path, request)? {
            storage::DeleteBeginOutcome::Deleting(reservation) => reservation,
            storage::DeleteBeginOutcome::Deleted(branch) => return Ok(branch_info(&branch)),
        };
        drop(branch_lease);
        let deleted = storage::finish_delete_file(&path, reservation)?;
        Ok(branch_info(&deleted))
    }

    /// Computes the prospective result before SQL payload admission.
    pub(super) fn preview_create_branch(
        &self,
        request: &BranchCreateRequest,
    ) -> Result<BranchInfo, BranchLifecycleError> {
        let catalog = self.read_branch_catalog()?;
        if let Some(existing) = catalog
            .branches
            .iter()
            .find(|branch| branch.create_request_key == request.idempotency_key)
        {
            if existing.request_fingerprint != request_fingerprint(request) {
                return Err(BranchLifecycleError::Transition(
                    storage::CatalogTransitionError::Conflict(
                        "create request key has a different fingerprint",
                    ),
                ));
            }
            return create_result_info(existing);
        }
        let id_bytes = *hawdb_integrity::sha256(request.idempotency_key.as_bytes()).as_bytes();
        let id = Uuid::from_bytes(id_bytes[..16].try_into().expect("UUID width"));
        let branch_id = storage::BranchId::new(id).map_err(BranchLifecycleError::Catalog)?;
        let name = match &request.name {
            Some(name) => {
                storage::BranchName::new(name.clone()).map_err(BranchLifecycleError::Catalog)?
            }
            None => storage::BranchName::generated_agent(branch_id),
        };
        let parent = resolve_branch_record(&catalog, &request.parent)
            .ok_or(BranchLifecycleError::UnknownBranch)?;
        let create = storage::CreateRequest {
            id: branch_id,
            name,
            parent_id: parent.id,
            source_commit_epoch: request.expected_source_commit_epoch,
            base_root_digest: parent
                .base_root_digest
                .ok_or(BranchLifecycleError::Transition(
                    storage::CatalogTransitionError::InvalidState(
                        "create parent has no sealed root",
                    ),
                ))?,
            owner: request.owner.clone(),
            request_key: request.idempotency_key.clone(),
            request_fingerprint: request_fingerprint(request),
        };
        let mut candidate = catalog;
        candidate
            .reserve_create(create)
            .map_err(BranchLifecycleError::Transition)?;
        let reserved = candidate
            .branches
            .iter()
            .find(|branch| branch.id == branch_id)
            .ok_or(BranchLifecycleError::UnknownBranch)?;
        create_result_info(reserved)
    }

    /// Creates an isolated child branch from an exact committed source. The
    /// idempotency key is retained by the catalog, so retrying the same
    /// request returns the existing record without creating another head.
    pub fn create_branch(
        &mut self,
        request: BranchCreateRequest,
    ) -> Result<BranchInfo, BranchLifecycleError> {
        let _descriptor_operation = self
            .internal_descriptor_operation()
            .map_err(BranchLifecycleError::Runtime)?;
        self.ensure_branch_writable()?;
        let catalog_path = self.branch_catalog_path()?;
        let catalog = self.read_branch_catalog()?;
        let fingerprint = request_fingerprint(&request);
        if let Some(existing) = catalog
            .branches
            .iter()
            .find(|branch| branch.create_request_key == request.idempotency_key)
        {
            if existing.request_fingerprint != fingerprint {
                return Err(BranchLifecycleError::Transition(
                    storage::CatalogTransitionError::Conflict(
                        "create request key has a different fingerprint",
                    ),
                ));
            }
            match existing.create_outcome {
                storage::CreateOutcome::Succeeded => return Ok(branch_info(existing)),
                storage::CreateOutcome::Aborted | storage::CreateOutcome::Abandoned => {
                    return Err(BranchLifecycleError::Transition(
                        storage::CatalogTransitionError::InvalidState(
                            "branch creation was aborted",
                        ),
                    ))
                }
                storage::CreateOutcome::Pending => {
                    let outcome =
                        hawdb_storage::branch_create_recovery::recover_create_from_head_file(
                            &catalog_path,
                            existing.id,
                            &self.branch_head_path(existing.id.as_uuid())?,
                            self.config.max_wal_replay_bytes.unwrap_or(u64::MAX),
                            self.config.branch_create_recovery_limits,
                        )
                        .map_err(|error| match error {
                            storage::BranchCreateError::Lease(
                                hawdb_storage::ownership::DatabaseDirectoryLeaseError::AlreadyOpen,
                            ) => BranchLifecycleError::SourceBusy("pending child creation"),
                            error => BranchLifecycleError::storage(error),
                        })?;
                    return match outcome {
                        storage::CreateRecoveryOutcome::Completed => {
                            // Another recovery may have completed and then
                            // deleted this receipt since the initial read.
                            self.describe_branch(BranchSelector::Id(existing.id.as_uuid()))
                        }
                        storage::CreateRecoveryOutcome::Aborted => {
                            Err(BranchLifecycleError::Transition(
                                storage::CatalogTransitionError::InvalidState(
                                    "branch creation was aborted",
                                ),
                            ))
                        }
                    };
                }
            }
        }
        let parent = resolve_branch_record(&catalog, &request.parent)
            .ok_or(BranchLifecycleError::UnknownBranch)?;
        if parent.state != storage::BranchState::Ready {
            return Err(BranchLifecycleError::Transition(
                storage::CatalogTransitionError::InvalidState("create parent is not ready"),
            ));
        }
        let parent_id = parent.id;
        let parent_head_path = self.branch_head_path(parent_id.as_uuid())?;
        let _checkpoint_suspension = if self.runtime.peek().is_some() {
            self.runtime
                .suspend_automatic_checkpoint()
                .map_err(BranchLifecycleError::Runtime)?
        } else {
            None
        };
        let sealed_source = if self.runtime.peek().is_some_and(|runtime| {
            runtime
                .store
                .admitted_branch_head()
                .is_some_and(|head| head.branch_id == *parent_id.as_uuid().as_bytes())
        }) {
            self.runtime
                .get_mut()
                .map_err(BranchLifecycleError::Runtime)?
                .store
                .seal_admitted_branch(request.expected_source_commit_epoch)
                .map_err(BranchLifecycleError::storage)?;
            None
        } else {
            let objects = catalog_path
                .parent()
                .expect("catalog parent")
                .join("objects");
            Some(
                hawdb_storage::store::GraphStore::seal_branch_from_head(
                    hawdb_storage::store::BranchAdmissionRequest {
                        catalog_path: &catalog_path,
                        branch_id: parent.id,
                        expected_metadata_revision: parent.metadata_revision,
                        head_path: &parent_head_path,
                        immutable_store_root: &objects,
                        durability: self.durability,
                        replay_config: self.branch_replay_config(),
                    },
                    request.expected_source_commit_epoch,
                )
                .map_err(BranchLifecycleError::Admission)?,
            )
        };
        #[cfg(test)]
        AFTER_BRANCH_SOURCE_SEAL.with(|hook| {
            if let Some(hook) = hook.borrow_mut().take() {
                hook();
            }
        });
        let parent_head = branch_head::read_branch_head(&parent_head_path)
            .map_err(|error| BranchLifecycleError::CatalogIo(std::io::Error::other(error)))?;
        if parent_head.logical_commit_epoch != request.expected_source_commit_epoch {
            return Err(BranchLifecycleError::Transition(
                storage::CatalogTransitionError::Conflict("create source revision is stale"),
            ));
        }
        let id_bytes = *hawdb_integrity::sha256(request.idempotency_key.as_bytes()).as_bytes();
        let id = Uuid::from_bytes(id_bytes[..16].try_into().expect("UUID width"));
        let child_id = storage::BranchId::new(id).map_err(BranchLifecycleError::Catalog)?;
        let name = match request.name {
            Some(name) => storage::BranchName::new(name).map_err(BranchLifecycleError::Catalog)?,
            None => storage::BranchName::generated_agent(child_id),
        };
        let child_head_path = self.branch_head_path(id)?;
        let generation = parent_head.active_wal.generation.checked_add(1).ok_or(
            BranchLifecycleError::Transition(storage::CatalogTransitionError::Overflow(
                "child WAL generation",
            )),
        )?;
        let child_wal_path = self.branch_wal_path(id, generation)?;
        let create_request = storage::CreateRequest {
            id: child_id,
            name,
            parent_id,
            source_commit_epoch: request.expected_source_commit_epoch,
            base_root_digest: *parent_head.sealed_root.sha256.as_bytes(),
            owner: request.owner,
            request_key: request.idempotency_key,
            request_fingerprint: fingerprint,
        };
        let mut candidate = catalog.clone();
        candidate
            .reserve_create(create_request.clone())
            .map_err(BranchLifecycleError::Transition)?;
        let reserved = candidate
            .branches
            .iter()
            .find(|branch| branch.id == child_id)
            .ok_or(BranchLifecycleError::UnknownBranch)?;
        let completed = create_result_info(reserved)?;
        // Keep the child's lease through return and report this operation's
        // completion snapshot. A later delete must not change the admitted
        // result shape or add fallible catalog IO after durable completion.
        let _publication = match &sealed_source {
            Some(source) => source.create_child(&child_head_path, &child_wal_path, create_request),
            None => self
                .runtime
                .get_mut()
                .map_err(BranchLifecycleError::Runtime)?
                .store
                .create_isolated_branch_from_parent_head(
                    &catalog_path,
                    &parent_head_path,
                    &child_head_path,
                    &child_wal_path,
                    create_request,
                ),
        }
        .map_err(|error| BranchLifecycleError::CatalogIo(std::io::Error::other(error)))?;
        Ok(completed)
    }
}
