// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

//! GraphStore integration for immutable-root publication and WAL handoff.

use super::{GraphStore, MANIFEST_FILE};
use crate::branch_project::CapturedProject;
use crate::branch_root_pins::{RootPin, RootRegistry};
use crate::checkpoint_closure::CheckpointArtifactInput;
use crate::config::{DurabilityPolicy, RecoveryMode, WalReplayConfig};
use crate::durable_manifest::DurableManifest;
use crate::error::{HawDBError, Result};
use crate::file_io as fs;
use crate::immutable_object::{ImmutableObjectStore, ObjectKind, ObjectReference};
use crate::ownership::{DatabaseDirectoryLease, DatabaseDirectoryLeaseError};
use crate::relational::RelationalRecoverySourceBuilder;
use crate::sealed_wal::{
    prepare_wal_rotation, seal_wal_file, PreparedWalRotation, SealedWalPublication,
};
use crate::{
    branch_catalog, branch_head,
    sealed_root::{CheckpointArtifactBinding, SealedRoot},
};
use std::collections::{btree_map::Entry, BTreeMap};
use std::io::{self, Read};
use std::path::{Path, PathBuf};
use std::sync::Arc;

// The three native owners (UUID, disposable runtime and root registry) each
// retain a directory/lock pair, plus one mutable WAL and four sequential
// catalog/publication temporaries. This is the admission floor, not an upper
// bound on retained recovery artifacts; every additional open still charges
// the same project cap and can refuse before candidate installation.
// Ordinary query read waves run after admission and obtain their own capacity.
// Reserving their maximum worker count here needlessly rejects a usable source
// and target under a small host cap, without funding any later query.
const MIN_BRANCH_ADMISSION_DESCRIPTORS: usize = 3 * 2 + 1 + 4;

/// A sealed source with ownership retained until child publication completes.
/// No graph/schema runtime or checkpoint data is materialized by this path.
#[derive(Debug)]
#[doc(hidden)]
pub struct SealedBranchSource {
    _root_pin: Arc<RootPin>,
    catalog_path: PathBuf,
    head_path: PathBuf,
    head: branch_head::BranchHead,
    max_wal_bytes: u64,
}

impl SealedBranchSource {
    pub fn head(&self) -> &branch_head::BranchHead {
        &self.head
    }

    pub fn create_child(
        &self,
        child_head_path: &Path,
        child_wal_path: &Path,
        request: branch_catalog::CreateRequest,
    ) -> Result<branch_catalog::BranchCreateResult> {
        create_child_from_sealed_head(
            &self.catalog_path,
            &self.head_path,
            child_head_path,
            child_wal_path,
            self.head,
            self.max_wal_bytes,
            request,
        )
    }
}

/// The selected mutable branch binding, separate from its immutable lineage.
#[derive(Debug, Clone)]
pub(super) struct BranchRuntimeBinding {
    pub(super) block_mark_progress:
        Arc<std::sync::Mutex<crate::immutable_object::BlockMarkProgress>>,
    catalog_path: PathBuf,
    immutable_store_root: PathBuf,
    head_path: PathBuf,
    metadata_revision: u64,
    pub(super) head: branch_head::BranchHead,
    root: Arc<SealedRoot>,
    checkpoint_generation: u64,
    max_sealed_wal_intervals: usize,
    repair_publication: Option<Arc<super::derived_repair::publication::DerivedRepairPublication>>,
}

impl BranchRuntimeBinding {
    pub(super) fn root(&self) -> &SealedRoot {
        &self.root
    }

    pub(super) fn immutable_store_root(&self) -> &Path {
        &self.immutable_store_root
    }

    pub(super) fn catalog_path(&self) -> &Path {
        &self.catalog_path
    }

    pub(super) fn head_path(&self) -> &Path {
        &self.head_path
    }

    pub(super) fn metadata_revision(&self) -> u64 {
        self.metadata_revision
    }

    /// The durable manifest the branch head on disk publishes: head, then
    /// its sealed root, then that root's manifest object. Branch-root stores
    /// have no local `manifest.hawdb`; this is their published state (#2081).
    pub(super) fn published_manifest(&self) -> Result<DurableManifest> {
        self.published_manifest_with_len()
            .map(|(manifest, _)| manifest)
    }

    /// Reads the branch head's sealed-root durable manifest together with its
    /// encoded byte length so read-only branch mounts without a disposable
    /// `runtime/manifest.hawdb` (#2029) can be scrubbed against authoritative
    /// branch state.
    pub(super) fn published_manifest_with_len(&self) -> Result<(DurableManifest, u64)> {
        let head = branch_head::read_branch_head(&self.head_path)
            .map_err(HawDBError::from_storage_error)?;
        let objects = ImmutableObjectStore::open(&self.immutable_store_root)
            .map_err(HawDBError::from_storage_error)?;
        let root = SealedRoot::decode(
            &objects
                .read(head.sealed_root)
                .map_err(HawDBError::from_storage_error)?,
        )
        .map_err(HawDBError::from_storage_error)?;
        let bytes = objects
            .read(root.durable_manifest)
            .map_err(HawDBError::from_storage_error)?;
        let len = bytes.len() as u64;
        let manifest = DurableManifest::decode(
            std::str::from_utf8(&bytes).map_err(HawDBError::from_storage_error)?,
        )?;
        Ok((manifest, len))
    }
}

/// A prepared immutable-root handoff. The successor WAL exists and is durable,
/// but the branch selector has not been switched yet.
#[derive(Debug)]
pub struct PreparedImmutableRootHandoff {
    pub root: SealedRoot,
    pub rotation: PreparedWalRotation,
    pub immutable_store_root: PathBuf,
    // Preserve completed namespace barriers through this single handoff.
    // Object validation and final publication barriers still run at completion.
    objects: ImmutableObjectStore,
    // A prepared candidate can outlive the exclusive borrow of its writer.
    // Keep maintenance from treating that writer as the only reachability pin.
    _source_lease: Option<Arc<DatabaseDirectoryLease>>,
    _root_pin: Option<Arc<RootPin>>,
}

/// Immutable checkpoint closure prepared while the authoritative writer keeps
/// appending to its old WAL. The new head anchors only the checkpoint epoch;
/// complete later commits live in the new private append-only WAL suffix.
#[derive(Debug)]
pub(super) struct PreparedCheckpointBranchRoot {
    root: Arc<SealedRoot>,
    pub(super) head: branch_head::BranchHead,
    root_pin: Arc<RootPin>,
}

/// Inputs to storage-owned branch admission or closed-source sealing.
///
/// The caller resolves a branch name before constructing this request, then
/// supplies the observed UUID and metadata revision.  The admission kernel
/// revalidates both around recovery or WAL validation, so name reuse
/// or a concurrent lifecycle transition cannot expose the wrong runtime.
#[doc(hidden)]
pub struct BranchAdmissionRequest<'a> {
    pub catalog_path: &'a Path,
    pub branch_id: branch_catalog::BranchId,
    pub expected_metadata_revision: u64,
    pub head_path: &'a Path,
    pub immutable_store_root: &'a Path,
    pub durability: DurabilityPolicy,
    pub replay_config: WalReplayConfig,
}

/// A project-captured metadata/UUID-ownership entry into branch recovery.
/// Remaining object/WAL/materialization paths are still fenced legacy paths.
#[doc(hidden)]
pub struct CapturedBranchAdmissionRequest<'a> {
    pub project: &'a CapturedProject,
    pub branch_id: branch_catalog::BranchId,
    pub expected_metadata_revision: u64,
    pub durability: DurabilityPolicy,
    pub replay_config: WalReplayConfig,
    pub read_only: bool,
}

/// A recovered branch runtime that retains the target branch writer lease.
///
/// Checkpoint aliases share immutable content below the target branch; writes
/// detach before modifying it. WAL recovery dependencies remain in its
/// persistent data directory. The runtime selector
/// is disposable, but the branch head, private WAL, immutable objects, and
/// mutable recovery dependencies survive closure of the handle.
#[derive(Debug)]
#[doc(hidden)]
pub struct AdmittedBranchStore {
    store: GraphStore,
    catalog: crate::schema::Catalog,
}

impl AdmittedBranchStore {
    pub fn store(&self) -> &GraphStore {
        &self.store
    }

    pub fn store_mut(&mut self) -> &mut GraphStore {
        &mut self.store
    }

    pub fn catalog(&self) -> &crate::schema::Catalog {
        &self.catalog
    }

    pub fn store_and_catalog_mut(&mut self) -> (&mut GraphStore, &mut crate::schema::Catalog) {
        (&mut self.store, &mut self.catalog)
    }

    pub fn head(&self) -> &branch_head::BranchHead {
        self.store
            .admitted_branch_head()
            .expect("admitted store retains its branch binding")
    }

    /// Transfers the recovered runtime and schema while preserving ownership.
    pub fn into_parts(self) -> (GraphStore, crate::schema::Catalog) {
        (self.store, self.catalog)
    }
}

/// Typed rejection classes for direct branch admission.
#[derive(Debug)]
#[doc(hidden)]
pub enum BranchAdmissionError {
    Busy(&'static str),
    Lease(DatabaseDirectoryLeaseError),
    Catalog(io::Error),
    UnknownBranch,
    InvalidState(branch_catalog::BranchState),
    StaleMetadataRevision { expected: u64, actual: u64 },
    IdentityMismatch(&'static str),
    SealedWalLimit { intervals: usize, limit: usize },
    Recovery(HawDBError),
}

impl std::fmt::Display for BranchAdmissionError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Busy(resource) => write!(formatter, "branch admission is busy: {resource}"),
            Self::Lease(error) => write!(formatter, "branch admission lease failed: {error}"),
            Self::Catalog(error) => write!(formatter, "branch admission catalog failed: {error}"),
            Self::UnknownBranch => formatter.write_str("branch admission target is unknown"),
            Self::InvalidState(state) => {
                write!(formatter, "branch admission target is not ready: {state:?}")
            }
            Self::StaleMetadataRevision { expected, actual } => write!(
                formatter,
                "branch admission metadata revision is stale: expected {expected}, found {actual}"
            ),
            Self::IdentityMismatch(reason) => {
                write!(formatter, "branch admission identity mismatch: {reason}")
            }
            Self::SealedWalLimit { intervals, limit } => write!(
                formatter,
                "branch admission sealed WAL interval limit exceeded: {intervals} > {limit}"
            ),
            Self::Recovery(error) => write!(formatter, "branch admission recovery failed: {error}"),
        }
    }
}

impl std::error::Error for BranchAdmissionError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Lease(error) => Some(error),
            Self::Catalog(error) => Some(error),
            Self::Recovery(error) => Some(error),
            _ => None,
        }
    }
}

impl GraphStore {
    pub(super) fn prepare_checkpoint_branch_root(
        &self,
        manifest: DurableManifest,
        verified_block: Option<&crate::checkpoint_block_publication::VerifiedGeneration>,
        task: &crate::background::CheckpointWorkContext,
    ) -> Result<Option<PreparedCheckpointBranchRoot>> {
        let work = crate::immutable_object::BlockWork(Some(task));
        let durable = self.durable.as_ref().ok_or_else(|| {
            HawDBError::StorageIntegrity("checkpoint root has no durable store".into())
        })?;
        let Some(branch) = &durable.branch_runtime else {
            return Ok(None);
        };
        let registry = Arc::clone(
            self.branch_root_pin
                .as_ref()
                .ok_or_else(|| {
                    HawDBError::StorageIntegrity(
                        "checkpoint branch has no root registration".into(),
                    )
                })?
                .registry(),
        );
        let publication = work.block(HawDBError::from_storage_error, || {
            registry.try_publication().map_err(|error| {
                if error.kind() == std::io::ErrorKind::WouldBlock {
                    HawDBError::from_storage_error(task.record_failure(
                        crate::background::CheckpointWorkError::Contended(
                            "candidate root publication",
                        ),
                    ))
                } else if let Some(resource) = hawdb_core::error::file_descriptor_error(&error) {
                    HawDBError::from_storage_error(task.record_failure(
                        crate::background::CheckpointWorkError::FileDescriptors(resource),
                    ))
                } else {
                    HawDBError::from_storage_error(error)
                }
            })
        })?;
        publication.check_capacity()?;
        let mut objects = ImmutableObjectStore::open(&branch.immutable_store_root)
            .map_err(HawDBError::from_storage_error)?;
        manifest.validate()?;
        let manifest_bytes = manifest.encode().into_bytes();
        let durable_manifest = ObjectReference::for_bytes(
            ObjectKind::DurableManifest,
            ObjectKind::DurableManifest.current_format_version(),
            &manifest_bytes,
        );
        objects
            .publish(durable_manifest, &manifest_bytes)
            .map_err(HawDBError::from_storage_error)?;
        let block_manifest = manifest.checkpoint_block_manifest_reference();
        let plan = durable.checkpoint_closure_plan_with_work(manifest, work)?;
        let checkpoint_bindings = checkpoint_artifact_bindings(&durable.root_path, plan.inputs())?;
        let closure = plan
            .publish_sealed_with_work(&mut objects, work)
            .map_err(HawDBError::from_storage_error)?;
        let checkpoint_references = closure.references;
        if let Some(block_manifest) = block_manifest {
            verified_block
                .ok_or_else(|| {
                    HawDBError::StorageIntegrity(
                        "candidate block generation has no complete verification receipt".into(),
                    )
                })?
                .require_target(&objects, block_manifest, task)
                .map_err(crate::checkpoint_block_publication::CheckpointBlockPublicationError::into_checkpoint_read_error)?;
            // The durable manifest is the block-generation root. Its dynamic
            // closure is expanded by reclamation and backup; flattening every
            // block/page into this legacy artifact list both violates its kind
            // contract and exhausts its 4096-reference limit on large stores.
        }
        let root = SealedRoot {
            checkpoint_epoch: manifest.checkpoint_commit_epoch,
            commit_epoch: manifest.checkpoint_commit_epoch,
            wal_replay_start_lsn: manifest.wal_replay_start_lsn,
            durable_manifest,
            checkpoint_references,
            checkpoint_bindings,
            sealed_wals: Vec::new(),
        };
        let reference = root
            .object_reference()
            .map_err(HawDBError::from_storage_error)?;
        let bytes = root.encode().map_err(HawDBError::from_storage_error)?;
        objects
            .publish(reference, &bytes)
            .map_err(HawDBError::from_storage_error)?;
        let root_pin = publication.pin(reference)?;
        let header = crate::wal::frame::encode_binary_wal_header(
            manifest.wal_generation,
            manifest.wal_replay_start_lsn,
        );
        let head =
            branch_head::BranchHead {
                project_id: branch.head.project_id,
                branch_id: branch.head.branch_id,
                physical_generation: branch.head.physical_generation.checked_add(1).ok_or_else(
                    || HawDBError::Storage("checkpoint head generation overflow".into()),
                )?,
                sealed_root: reference,
                logical_commit_epoch: manifest.checkpoint_commit_epoch,
                active_wal: branch_head::ActiveWalIdentity {
                    generation: manifest.wal_generation,
                    replay_start_lsn: manifest.wal_replay_start_lsn,
                    byte_length: header.len() as u64,
                    sha256: hawdb_integrity::integrity_digest(&header).sha256,
                },
            };
        Ok(Some(PreparedCheckpointBranchRoot {
            root: Arc::new(root),
            head,
            root_pin,
        }))
    }

    pub(super) fn publish_checkpoint_branch_root(
        &mut self,
        prepared: PreparedCheckpointBranchRoot,
    ) -> Result<()> {
        let registry = Arc::clone(
            self.branch_root_pin
                .as_ref()
                .ok_or_else(|| {
                    HawDBError::StorageIntegrity(
                        "checkpoint branch has no root registration".into(),
                    )
                })?
                .registry(),
        );
        let publication = registry.publication()?;
        if prepared.root_pin.root() != prepared.head.sealed_root
            || !Arc::ptr_eq(prepared.root_pin.registry(), &registry)
        {
            return Err(HawDBError::StorageIntegrity(
                "checkpoint root does not match its registered pin".into(),
            ));
        }
        let durable = self.durable.as_mut().ok_or_else(|| {
            HawDBError::StorageIntegrity("checkpoint publication has no durable store".into())
        })?;
        let branch = durable.branch_runtime.as_mut().ok_or_else(|| {
            HawDBError::StorageIntegrity("checkpoint publication has no branch identity".into())
        })?;
        ready_branch_record_with_metadata(
            &branch.catalog_path,
            branch_catalog::BranchId::new(hawdb_core::Uuid::from_bytes(branch.head.branch_id))
                .map_err(HawDBError::from_storage_error)?,
            branch.metadata_revision,
            publication.metadata(),
        )
        .map_err(|error| {
            HawDBError::or_stop(&error, || {
                HawDBError::Storage(format!("checkpoint branch validation: {error}"))
            })
        })?;
        branch_head::validate_active_wal_prefix_from_file(
            &durable.wal_path,
            prepared.head.active_wal,
            durable.max_wal_bytes.unwrap_or(u64::MAX),
        )
        .map_err(HawDBError::from_storage_error)?;
        branch_head::publish_branch_head(
            &branch.head_path,
            branch.head.physical_generation,
            prepared.head,
        )
        .map_err(|error| {
            HawDBError::StorageIntegrity(format!(
                "checkpoint branch head publication is uncertain; reopen the branch: {error}"
            ))
        })?;
        branch.head = prepared.head;
        branch.root = prepared.root;
        branch.checkpoint_generation = durable.checkpoint_epoch;
        self.branch_root_pin = Some(prepared.root_pin);
        Ok(())
    }

    /// Reclaims unreachable project objects while retaining this writable
    /// runtime. Registered snapshots and prepared handoffs contribute exact
    /// roots; an unregistered active owner still defers the sweep.
    #[doc(hidden)]
    pub fn reclaim_branch_storage(
        &mut self,
        limits: crate::branch_reclamation::BranchReclamationLimits,
    ) -> Result<crate::branch_reclamation::BranchReclamationReport> {
        let _descriptor_operation = self.internal_descriptor_operation()?;
        limits.validate()?;
        self.ensure_usable()?;
        let durable = self.durable.as_ref().ok_or_else(|| {
            HawDBError::Storage("branch reclamation requires persistent storage".into())
        })?;
        if durable.read_only {
            return Err(HawDBError::ReadOnly {
                operation: "reclaim_branch_storage",
            });
        }
        let branch = durable.branch_runtime.as_ref().ok_or_else(|| {
            HawDBError::Storage("branch reclamation requires an admitted project".into())
        })?;
        let lease = self.branch_lease.as_ref().ok_or_else(|| {
            HawDBError::StorageIntegrity("admitted branch has no ownership lease".into())
        })?;
        let report = crate::branch_reclamation::reclaim_owned_project(
            &branch.catalog_path,
            &branch.immutable_store_root,
            lease,
            &branch.head,
            limits,
            crate::branch_reclamation::ReclamationTrigger::Explicit,
            crate::branch_reclamation::BlockReclamationWork::new(&branch.block_mark_progress, None),
        )?;
        durable.record_object_reclamation(&report);
        Ok(report)
    }

    /// Retries the automatic immutable-object sweep when an earlier pass left
    /// debt, for a checkpoint request that had nothing new to publish (#1736).
    /// Like every automatic pass, a failure is recorded, never returned.
    #[doc(hidden)]
    pub fn retry_pending_object_reclamation(&self) {
        self.retry_pending_object_reclamation_with_work_context(
            &crate::background::CheckpointWorkContext::default(),
        );
    }

    /// Retry object debt with caller cancellation; GC is concurrency-controlled.
    #[doc(hidden)]
    pub fn retry_pending_object_reclamation_with_work_context(
        &self,
        work: &crate::background::CheckpointWorkContext,
    ) {
        if self.ensure_usable().is_err() {
            return;
        }
        if let (Some(durable), Some(owner)) = (self.durable.as_ref(), self.branch_lease.as_deref())
        {
            durable.retry_object_reclamation(owner, Some(work));
        }
    }

    /// Runs the automatic immutable-object pass (#1736/#1743) now, for an
    /// owner that just discarded an unpublished checkpoint candidate (#2081).
    /// The candidate's root registration must already be dropped. The pass
    /// marks every live root under the catalog metadata lock and removes only
    /// unmarked objects, so content another head, reader, candidate or handoff
    /// still references is kept; an active branch owner without a root
    /// registry defers the whole pass.
    ///
    /// It never waits for a lock: the catalog metadata lock and every branch
    /// directory lease are only try-acquired (the in-process lease registry
    /// is a short, I/O-free critical section). A busy lock defers the pass as
    /// retryable object debt, which a later discard, publication or
    /// checkpoint request retries. Failures are recorded, never returned.
    /// Returns how long the pass held the catalog metadata lock, if it ran.
    #[doc(hidden)]
    pub fn reclaim_discarded_checkpoint_objects(&self) -> Option<std::time::Duration> {
        self.reclaim_discarded_checkpoint_objects_with_work_context(
            &crate::background::CheckpointWorkContext::default(),
        )
    }

    /// Direct discard cleanup with caller cancellation. Automatic marking has
    /// no byte or memory ceiling; it shares the native project GC lease.
    #[doc(hidden)]
    pub fn reclaim_discarded_checkpoint_objects_with_work_context(
        &self,
        work: &crate::background::CheckpointWorkContext,
    ) -> Option<std::time::Duration> {
        if self.ensure_usable().is_err() {
            return None;
        }
        let (Some(durable), Some(owner)) = (self.durable.as_ref(), self.branch_lease.as_deref())
        else {
            return None;
        };
        durable
            .reclaim_unreachable_objects_now(owner, Some(work))
            .map(std::time::Duration::from_micros)
    }

    #[doc(hidden)]
    pub fn branch_reclamation_pin(&self) -> Option<Arc<RootPin>> {
        self.branch_root_pin.clone()
    }

    #[doc(hidden)]
    pub fn reserve_project_branch_admission_resources(
        files: &crate::file_descriptors::ProjectFileDescriptors,
    ) -> Result<crate::file_descriptors::DescriptorReservation> {
        files
            .reserve_admission(MIN_BRANCH_ADMISSION_DESCRIPTORS)
            .map_err(HawDBError::from_storage_error)
    }

    #[doc(hidden)]
    pub fn reserve_branch_project_identity(
        &self,
        proposed: crate::branch_project::ProjectSelector,
    ) -> Result<crate::branch_project::ProjectSelector> {
        self.ensure_usable()?;
        self.durable
            .as_ref()
            .ok_or_else(|| {
                HawDBError::Storage("project bootstrap requires durable storage".into())
            })?
            .reserve_project_bootstrap_identity(proposed)
    }

    /// Reserve persistent Consumer identities before native creation/callbacks.
    /// The receipt does not authorize birth, adoption or publication. Serialize
    /// reservation/retry per Consumer key and drop the old token before retrying;
    /// metadata-only lost replies reuse one operation, not independent grants.
    #[doc(hidden)]
    pub fn reserve_search_consumer_allocation(
        &self,
        consumer: &str,
        destination: &Path,
    ) -> Result<crate::consumer_allocation::ReservedConsumerAllocation> {
        if self
            .durable
            .as_ref()
            .is_some_and(|durable| durable.read_only)
        {
            return Err(HawDBError::ReadOnly {
                operation: "reserve_search_consumer_allocation",
            });
        }
        let database = self.search_projection_database_identity().ok_or_else(|| {
            HawDBError::StorageIntegrity("allocation requires source database identity".into())
        })?;
        self.consumer_allocation_source_inner()?
            .reserve(database, consumer, destination)
    }

    /// Same single-caller reservation/retry contract as
    /// `reserve_search_consumer_allocation`; supply a current lease policy.
    #[doc(hidden)]
    pub fn reserve_registered_search_consumer(
        &self,
        consumer: &str,
        destination: &Path,
        policy: crate::consumer_allocation::ConsumerLeasePolicy,
    ) -> Result<crate::consumer_allocation::ReservedConsumerAllocation> {
        if policy.max_idle_commits == 0 || policy.expires_at_commit_epoch <= self.commit_epoch() {
            return Err(HawDBError::Execution(
                "Consumer reservation requires a positive idle policy and a future expiry".into(),
            ));
        }
        let database = self.search_projection_database_identity().ok_or_else(|| {
            HawDBError::StorageIntegrity("Consumer database identity missing".into())
        })?;
        self.consumer_allocation_source_inner()?.reserve_registered(
            database,
            consumer,
            destination,
            policy,
        )
    }

    #[doc(hidden)]
    pub fn captured_search_consumer_registry_directory(
        &self,
    ) -> Result<crate::file_io::SourceDirectory> {
        self.consumer_allocation_source_inner()?;
        let owner = self.branch_lease.as_ref().ok_or_else(|| {
            HawDBError::StorageIntegrity(
                "Consumer registry requires original branch ownership".into(),
            )
        })?;
        let root = owner.captured_directory();
        Ok(root.open_directory(&root.operation_context(), "data")?)
    }

    #[doc(hidden)]
    pub fn search_consumer_registry_snapshot(
        &self,
    ) -> Result<crate::consumer_allocation::ConsumerRegistrySnapshot> {
        let Some(database) = self.search_projection_database_identity() else {
            return Ok(Default::default());
        };
        self.consumer_allocation_source_inner()?.registry(database)
    }

    #[doc(hidden)]
    pub fn renew_search_consumer_lease(
        &self,
        receipt: &crate::consumer_allocation::ConsumerSelectionReceipt,
    ) -> Result<()> {
        self.consumer_allocation_source_inner()?
            .renew(receipt, self.commit_epoch())
    }

    #[doc(hidden)]
    pub fn forget_search_consumer_selection(&self, consumer: &str) -> Result<()> {
        let database = self.search_projection_database_identity().ok_or_else(|| {
            HawDBError::StorageIntegrity("Consumer source identity is missing".into())
        })?;
        self.consumer_allocation_source_inner()?
            .forget(database, consumer)
    }

    #[doc(hidden)]
    pub fn reserve_search_consumer_update(
        &self,
        previous: &crate::consumer_allocation::ConsumerSelectionReceipt,
    ) -> Result<crate::consumer_allocation::ReservedConsumerAllocation> {
        self.consumer_allocation_source_inner()?
            .reserve_update(previous)
    }

    #[doc(hidden)]
    pub fn verify_search_consumer_allocation_evidence(&self) -> Result<()> {
        self.consumer_allocation_source_inner().map(|_| ())
    }

    /// Capture existing source custody without ledger reads or target opens.
    /// Execute the request outside SourceOwner using an explicitly held parent
    /// and the original project's fresh working/I/O/descriptor admission.
    #[doc(hidden)]
    pub fn prepare_search_consumer_reopen(
        &self,
        consumer: &str,
    ) -> Result<crate::consumer_allocation::ConsumerReopenRequest> {
        if self
            .durable
            .as_ref()
            .is_some_and(|durable| durable.read_only)
        {
            return Err(HawDBError::ReadOnly {
                operation: "prepare_search_consumer_reopen",
            });
        }
        let database = self.search_projection_database_identity().ok_or_else(|| {
            HawDBError::StorageIntegrity("Consumer reopen requires source database identity".into())
        })?;
        crate::consumer_allocation::prepare_reopen(
            self.consumer_allocation_source_custody()?,
            database,
            consumer,
            self.commit_epoch(),
        )
    }

    /// Prepare bounded generation maintenance without target I/O under SourceOwner.
    #[doc(hidden)]
    pub fn prepare_search_consumer_cleanup(
        &self,
        consumer: &str,
        locator: &Path,
    ) -> Result<crate::consumer_allocation::ConsumerCleanupRequest> {
        if self
            .durable
            .as_ref()
            .is_some_and(|durable| durable.read_only)
        {
            return Err(HawDBError::ReadOnly {
                operation: "prepare_search_consumer_cleanup",
            });
        }
        let database = self.search_projection_database_identity().ok_or_else(|| {
            HawDBError::StorageIntegrity("Consumer cleanup requires source identity".into())
        })?;
        Ok(crate::consumer_allocation::ConsumerCleanupRequest {
            source: self.consumer_allocation_source_custody()?,
            database,
            consumer: consumer.to_owned(),
            locator: locator.to_owned(),
        })
    }

    /// Verify that a recorded candidate still belongs to this admitted source.
    /// The candidate itself verifies its original marker and ledger row before
    /// supplying this binding; this check does not select or settle it.
    #[doc(hidden)]
    pub fn verify_search_consumer_candidate_source(
        &self,
        binding: crate::consumer_allocation::ConsumerReservationBinding<'_>,
        source_epoch: u64,
        metadata: crate::immutable_object::ObjectReference,
    ) -> Result<()> {
        let source = self.consumer_allocation_source_inner()?;
        if !source.matches_branch(binding.source_branch)
            || self.search_projection_database_identity() != Some(binding.database_uuid)
        {
            return Err(HawDBError::StorageIntegrity(
                "consumer candidate belongs to a different source".into(),
            ));
        }
        source.verify_candidate_seal(binding, source_epoch, metadata)
    }

    fn consumer_allocation_source_inner(
        &self,
    ) -> Result<crate::consumer_allocation::ConsumerAllocationSource> {
        let source = self.consumer_allocation_source_custody()?;
        source.verify()?;
        Ok(source)
    }

    fn consumer_allocation_source_custody(
        &self,
    ) -> Result<crate::consumer_allocation::ConsumerAllocationSource> {
        self.ensure_usable()?;
        let durable = self
            .durable
            .as_ref()
            .ok_or_else(|| HawDBError::Storage("allocation requires persistent storage".into()))?;
        let project = durable.allocation_project.as_ref().ok_or_else(|| {
            HawDBError::StorageIntegrity(
                "allocation requires original captured project custody".into(),
            )
        })?;
        let branch = durable.branch_runtime.as_ref().ok_or_else(|| {
            HawDBError::StorageIntegrity("allocation requires branch identity".into())
        })?;
        let owner = self.branch_lease.as_ref().ok_or_else(|| {
            HawDBError::StorageIntegrity("allocation requires original UUID owner".into())
        })?;
        Ok(crate::consumer_allocation::captured_source(
            project,
            Arc::clone(owner),
            branch_catalog::BranchId::new(hawdb_core::Uuid::from_bytes(branch.head.branch_id))
                .map_err(HawDBError::from_storage_error)?,
        ))
    }

    /// Publishes the project selector last, while the legacy directory lease
    /// still protects the authoritative source. A stale development main is
    /// rejected rather than replacing acknowledged legacy writes with it.
    #[doc(hidden)]
    pub fn publish_branch_project_selector(
        &self,
        selector: crate::branch_project::ProjectSelector,
    ) -> Result<()> {
        self.ensure_usable()?;
        let durable = self.durable.as_ref().ok_or_else(|| {
            HawDBError::Storage("project publication requires durable storage".into())
        })?;
        if durable.read_only {
            return Err(HawDBError::ReadOnly {
                operation: "publish_branch_project_selector",
            });
        }
        if durable.branch_runtime.is_some() {
            return Err(HawDBError::Storage(
                "project publication requires the writable legacy directory lease".into(),
            ));
        }
        durable.verify_consumer_allocation_domain(selector)?;
        let catalog_path = crate::branch_project::catalog_path(&durable.root_path);
        let branch_directory = durable
            .root_path
            .join("branches")
            .join(selector.main_branch_id().as_uuid().to_string());
        let _main_lease = DatabaseDirectoryLease::acquire(&branch_directory)
            .map_err(HawDBError::from_storage_error)?;
        let _metadata_lease =
            branch_catalog::CatalogMetadataLease::acquire(catalog_path.parent().ok_or_else(
                || HawDBError::StorageIntegrity("project catalog has no directory".into()),
            )?)?;
        let catalog = branch_catalog::read_catalog(&catalog_path)?;
        if catalog.project_id != selector.project_id() {
            return Err(HawDBError::StorageIntegrity(
                "bootstrap project UUID changed".into(),
            ));
        }
        let main = catalog
            .branches
            .iter()
            .find(|record| record.id == selector.main_branch_id())
            .ok_or_else(|| HawDBError::StorageIntegrity("bootstrap main is absent".into()))?;
        if main.name.as_str() != "main"
            || main.parent_id.is_some()
            || main.state != branch_catalog::BranchState::Ready
        {
            return Err(HawDBError::StorageIntegrity(
                "bootstrap main is incomplete".into(),
            ));
        }
        let head = branch_head::read_branch_head(&branch_directory.join("branch.head"))
            .map_err(HawDBError::from_storage_error)?;
        let objects = ImmutableObjectStore::open(durable.root_path.join("branches/objects"))
            .map_err(HawDBError::from_storage_error)?;
        let root = SealedRoot::decode(
            &objects
                .read(head.sealed_root)
                .map_err(HawDBError::from_storage_error)?,
        )
        .map_err(HawDBError::from_storage_error)?;
        validate_admission_binding(
            &ReadyBranchRecord {
                project_id: catalog.project_id,
                branch: main.clone(),
            },
            &head,
            &root,
            root.object_reference()
                .map_err(HawDBError::from_storage_error)?,
        )
        .map_err(HawDBError::from_storage_error)?;
        let manifest_bytes = fs::read(durable.manifest_path())?;
        if head.physical_generation != 1
            || root.commit_epoch != self.commit_epoch
            || root.checkpoint_epoch != self.commit_epoch
            || durable.checkpoint_commit_epoch != self.commit_epoch
            || root.durable_manifest
                != ObjectReference::for_bytes(
                    ObjectKind::DurableManifest,
                    ObjectKind::DurableManifest.current_format_version(),
                    &manifest_bytes,
                )
            || !root.sealed_wals.is_empty()
        {
            return Err(HawDBError::StorageIntegrity(
                "bootstrap main does not cover the current legacy checkpoint; retain both histories".into(),
            ));
        }
        // Verify all dependencies before publication. They are immutable and
        // pinned by the main UUID lease throughout this operation.
        for reference in &root.checkpoint_references {
            objects
                .verify_stored_trusting_publication(*reference)
                .map_err(HawDBError::from_storage_error)?;
        }
        objects
            .read(root.durable_manifest)
            .map_err(HawDBError::from_storage_error)?;
        let wal_path = branch_directory.join(crate::artifact_files::wal_generation_file(
            head.active_wal.generation,
        ));
        let empty_wal = crate::wal::frame::encode_binary_wal_header(
            head.active_wal.generation,
            head.active_wal.replay_start_lsn,
        );
        let mut wal_bytes = Vec::with_capacity(empty_wal.len());
        fs::File::open(&wal_path)?
            .take(empty_wal.len() as u64 + 1)
            .read_to_end(&mut wal_bytes)?;
        let mut wal_hasher = hawdb_integrity::IntegrityHasher::new();
        wal_hasher.update(&wal_bytes);
        if wal_bytes != empty_wal
            || head.active_wal.byte_length != empty_wal.len() as u64
            || head.active_wal.sha256 != wal_hasher.finish().sha256
        {
            return Err(HawDBError::StorageIntegrity(
                "bootstrap main has a separate private WAL history; retain both histories".into(),
            ));
        }
        // Once selector publication starts, this legacy writer must never
        // acknowledge another write, including after an uncertain rename/sync.
        self.integrity_poisoned
            .store(true, super::AtomicOrdering::Release);
        crate::branch_project::publish_validated_selector(
            durable.project_file_descriptors(),
            selector,
        )
    }

    #[doc(hidden)]
    pub fn reserve_branch_admission_resources(
        &self,
    ) -> Result<crate::file_descriptors::DescriptorReservation> {
        let durable = self.durable.as_ref().ok_or_else(|| {
            HawDBError::Storage("branch admission requires a durable project".into())
        })?;
        durable.reserve_branch_admission_resources(MIN_BRANCH_ADMISSION_DESCRIPTORS)
    }
    pub fn file_descriptor_metrics(
        &self,
    ) -> Option<crate::file_descriptors::FileDescriptorMetrics> {
        self.durable
            .as_ref()
            .map(|durable| durable.file_descriptor_metrics())
            .or_else(|| {
                self.branch_runtime_owner
                    .as_ref()
                    .map(|owner| owner.metrics())
            })
    }

    #[doc(hidden)]
    pub fn file_descriptor_context(&self) -> Option<crate::file_descriptors::FileOpenContext> {
        self.durable
            .as_ref()
            .map(|durable| durable.file_descriptor_context())
            .or_else(|| {
                self.branch_runtime_owner
                    .as_ref()
                    .map(|owner| owner.io_context())
            })
            .or_else(|| self.snapshot_file_context.clone())
    }

    #[doc(hidden)]
    pub fn spill_io_context(&self) -> Option<crate::file_descriptors::SpillIoContext> {
        self.durable
            .as_ref()
            .map(|durable| durable.spill_io_context())
            .or_else(|| {
                self.branch_runtime_owner
                    .as_ref()
                    .map(|owner| owner.spill_io_context())
            })
            .or_else(|| {
                self.snapshot_file_context
                    .as_ref()
                    .map(crate::file_descriptors::FileOpenContext::spill_io_context)
            })
    }

    pub(super) fn internal_descriptor_operation(
        &self,
    ) -> Result<Option<crate::file_descriptors::DescriptorReservation>> {
        self.file_descriptor_context()
            .map(|context| context.internal_operation())
            .transpose()
            .map(Option::flatten)
            .map_err(Into::into)
    }
    /// Seals a closed source from its selector and complete private WAL only.
    /// Existing immutable checkpoint references are reused without recovery.
    /// The lease also pins immutable candidates against catalog-backed GC.
    #[doc(hidden)]
    pub fn seal_branch_from_head(
        request: BranchAdmissionRequest<'_>,
        expected_commit_epoch: u64,
    ) -> std::result::Result<SealedBranchSource, BranchAdmissionError> {
        Self::seal_branch_from_head_with_revalidation(request, expected_commit_epoch, || {})
    }

    fn seal_branch_from_head_with_revalidation(
        request: BranchAdmissionRequest<'_>,
        expected_commit_epoch: u64,
        before_publication: impl FnOnce(),
    ) -> std::result::Result<SealedBranchSource, BranchAdmissionError> {
        let project_path =
            request
                .catalog_path
                .parent()
                .ok_or(BranchAdmissionError::IdentityMismatch(
                    "catalog has no project directory",
                ))?;
        let project_files = crate::file_descriptors::ProjectFileDescriptors::acquire_containing(
            project_path,
            request.replay_config.max_open_files,
        )
        .map_err(BranchAdmissionError::Recovery)?;
        let _admission_resources = project_files
            .reserve_admission(MIN_BRANCH_ADMISSION_DESCRIPTORS)
            .map_err(|error| {
                BranchAdmissionError::Recovery(HawDBError::from_storage_error(error))
            })?;
        if request.replay_config.recovery_mode == RecoveryMode::DoctorRepairTornTail {
            return Err(BranchAdmissionError::Recovery(HawDBError::Storage(
                "automatic repair of a branch private WAL requires branch-aware repair publication"
                    .into(),
            )));
        }
        let before = ready_branch_record(
            request.catalog_path,
            request.branch_id,
            request.expected_metadata_revision,
        )?;
        let directory =
            request
                .head_path
                .parent()
                .ok_or(BranchAdmissionError::IdentityMismatch(
                    "branch head has no branch directory",
                ))?;
        let lease =
            DatabaseDirectoryLease::acquire(directory).map_err(BranchAdmissionError::Lease)?;
        // GC drops its per-branch lease probes before inventory and sweep.
        // Keep the shared metadata barrier from before reading the selector
        // through publication and registration of its replacement root.
        let metadata = branch_catalog::CatalogMetadataLease::acquire_blocking(project_path)
            .map_err(|error| BranchAdmissionError::Recovery(error.into()))?;
        let (head, mut root, mut objects) = (|| -> Result<_> {
            let head = branch_head::read_branch_head(request.head_path)
                .map_err(HawDBError::from_storage_error)?;
            let objects = ImmutableObjectStore::open(request.immutable_store_root)
                .map_err(HawDBError::from_storage_error)?;
            let bytes = objects
                .read(head.sealed_root)
                .map_err(HawDBError::from_storage_error)?;
            let root = SealedRoot::decode(&bytes).map_err(HawDBError::from_storage_error)?;
            Ok((head, root, objects))
        })()
        .map_err(BranchAdmissionError::Recovery)?;
        let reference = root.object_reference().map_err(|error| {
            BranchAdmissionError::Recovery(HawDBError::from_storage_error(error))
        })?;
        validate_admission_binding(&before, &head, &root, reference)?;
        if root.sealed_wals.len() > request.replay_config.max_branch_sealed_wal_intervals {
            return Err(BranchAdmissionError::SealedWalLimit {
                intervals: root.sealed_wals.len(),
                limit: request.replay_config.max_branch_sealed_wal_intervals,
            });
        }
        let path = directory.join(crate::artifact_files::wal_generation_file(
            head.active_wal.generation,
        ));
        let max_wal_bytes = request.replay_config.max_bytes.unwrap_or(u64::MAX);
        let (commit_epoch, end_lsn) =
            validate_source_wal(&objects, &root, &head, &path, request.replay_config)
                .map_err(BranchAdmissionError::Recovery)?;
        if commit_epoch != expected_commit_epoch {
            return Err(BranchAdmissionError::Recovery(HawDBError::Semantic(format!(
                "branch source revision is stale: expected {expected_commit_epoch}, found {commit_epoch}"
            ))));
        }
        ready_branch_record_with_metadata(
            request.catalog_path,
            request.branch_id,
            request.expected_metadata_revision,
            &metadata,
        )?;
        before_publication();
        let head = if end_lsn == head.active_wal.replay_start_lsn {
            head
        } else {
            let intervals = root.sealed_wals.len().checked_add(1).ok_or_else(|| {
                BranchAdmissionError::Recovery(HawDBError::Storage(
                    "sealed WAL count overflow".into(),
                ))
            })?;
            if intervals > request.replay_config.max_branch_sealed_wal_intervals {
                return Err(BranchAdmissionError::SealedWalLimit {
                    intervals,
                    limit: request.replay_config.max_branch_sealed_wal_intervals,
                });
            }
            (|| -> Result<_> {
                let prepared = prepare_fresh_branch_wal_rotation(
                    &path,
                    directory,
                    head.active_wal.generation,
                    head.active_wal.replay_start_lsn,
                    max_wal_bytes,
                    &mut objects,
                )?;
                if prepared.sealed.end_lsn != end_lsn {
                    return Err(HawDBError::StorageIntegrity(
                        "source WAL changed while leased".into(),
                    ));
                }
                root.commit_epoch = commit_epoch;
                root.sealed_wals
                    .push(crate::sealed_root::SealedWalReference {
                        start_lsn: prepared.sealed.start_lsn,
                        end_lsn,
                        object: prepared.sealed.object,
                    });
                branch_head::publish_prepared_wal_rotation_with_root(
                    request.head_path,
                    branch_head::PreparedWalRootPublicationRequest {
                        expected_current_generation: head.physical_generation,
                        project_id: head.project_id,
                        branch_id: head.branch_id,
                        logical_commit_epoch: commit_epoch,
                        prepared: &prepared,
                        max_active_wal_bytes: max_wal_bytes,
                    },
                    &root,
                    &mut objects,
                )
                .map_err(wal_rotation_publication_error)
            })()
            .map_err(BranchAdmissionError::Recovery)?
        };
        let root_pin = RootRegistry::open_with_metadata(
            request
                .catalog_path
                .parent()
                .ok_or(BranchAdmissionError::IdentityMismatch(
                    "catalog has no directory",
                ))?,
            directory,
            head.project_id,
            head.branch_id,
            Arc::new(lease),
            head.sealed_root,
            &metadata,
        )
        .map_err(|error| BranchAdmissionError::Recovery(error.into()))?;
        Ok(SealedBranchSource {
            _root_pin: root_pin,
            catalog_path: request.catalog_path.to_path_buf(),
            head_path: request.head_path.to_path_buf(),
            head,
            max_wal_bytes,
        })
    }

    /// Creates an isolated child branch from the selected sealed parent head.
    /// The catalog/head primitives own the durable state machine; this method
    /// only derives the child request from the live parent selector and keeps
    /// the parent data files untouched.
    #[doc(hidden)]
    pub fn create_isolated_branch_from_parent_head(
        &self,
        catalog_path: impl AsRef<Path>,
        parent_head_path: impl AsRef<Path>,
        child_head_path: impl AsRef<Path>,
        child_wal_path: impl AsRef<Path>,
        request: branch_catalog::CreateRequest,
    ) -> Result<branch_catalog::BranchCreateResult> {
        self.ensure_usable()?;
        let parent = branch_head::read_branch_head(parent_head_path.as_ref())
            .map_err(HawDBError::from_storage_error)?;
        if let Some(selected) = self.admitted_branch_head()
            && (selected != &parent || self.commit_epoch != request.source_commit_epoch)
        {
            return Err(HawDBError::Semantic(
                "child source must be the selected branch sealed at its current revision"
                    .to_string(),
            ));
        }
        create_child_from_sealed_head(
            catalog_path.as_ref(),
            parent_head_path.as_ref(),
            child_head_path.as_ref(),
            child_wal_path.as_ref(),
            parent,
            self.durable
                .as_ref()
                .and_then(|durable| durable.max_wal_bytes)
                .unwrap_or(u64::MAX),
            request,
        )
    }

    /// Admits a ready branch directly from its own selector, immutable root,
    /// and private active WAL.
    ///
    /// This is deliberately separate from [`Self::open_from_branch_head`]. The
    /// latter remains a recovery-qualification helper because it copies a
    /// source directory; this admission path never reads that directory. The
    /// target branch directory is leased before recovery and the catalog is
    /// checked again after recovery, so a busy or remapped target cannot
    /// replace an already-active caller context.
    #[doc(hidden)]
    pub fn admit_branch_from_head(
        request: BranchAdmissionRequest<'_>,
    ) -> std::result::Result<AdmittedBranchStore, BranchAdmissionError> {
        Self::admit_branch_from_head_with_cleanup(request, false, |runtime_directory| {
            let _ = fs::remove_dir_all(runtime_directory);
        })
    }

    /// Uses read-only storage capabilities throughout recovery. Disposable
    /// runtime materialization is allowed; WAL repair, checkpoint cleanup, and
    /// creation of a writable projection catalog are not.
    #[doc(hidden)]
    pub fn admit_read_only_branch_from_head(
        request: BranchAdmissionRequest<'_>,
    ) -> std::result::Result<AdmittedBranchStore, BranchAdmissionError> {
        Self::admit_branch_from_head_with_cleanup(request, true, |runtime_directory| {
            let _ = fs::remove_dir_all(runtime_directory);
        })
    }

    /// Recover with catalog reads, UUID ownership and head reads rooted in the
    /// caller's retained project. This is not authority for a Consumer ledger:
    /// immutable objects, WAL and runtime materialization still use paths.
    #[doc(hidden)]
    pub fn admit_captured_branch(
        captured: CapturedBranchAdmissionRequest<'_>,
    ) -> std::result::Result<AdmittedBranchStore, BranchAdmissionError> {
        captured
            .project
            .require_original_namespace()
            .map_err(BranchAdmissionError::Recovery)?;
        let root = captured.project.file_descriptors().root();
        let branches = root.join("branches");
        let catalog_path = branches.join("catalog.hawdb");
        let head_path = branches
            .join(captured.branch_id.as_uuid().to_string())
            .join("branch.head");
        let objects = branches.join("objects");
        Self::admit_branch_from_project_with_revalidation(
            BranchAdmissionRequest {
                catalog_path: &catalog_path,
                branch_id: captured.branch_id,
                expected_metadata_revision: captured.expected_metadata_revision,
                head_path: &head_path,
                immutable_store_root: &objects,
                durability: captured.durability,
                replay_config: captured.replay_config,
            },
            Some(captured.project),
            captured.read_only,
            false,
            || {},
            |runtime_directory| {
                let _ = fs::remove_dir_all(runtime_directory);
            },
        )
    }

    fn admit_branch_from_head_with_cleanup(
        request: BranchAdmissionRequest<'_>,
        read_only: bool,
        cleanup: impl FnOnce(&Path),
    ) -> std::result::Result<AdmittedBranchStore, BranchAdmissionError> {
        Self::admit_branch_with_purpose(request, read_only, false, cleanup)
    }

    /// Canonical repair sources retain the same UUID lease, closure/WAL
    /// checks, and resource domain as ordinary admission. Only the two
    /// explicitly rebuildable graph-artifact families may be unavailable.
    pub(super) fn admit_branch_for_derived_repair(
        request: BranchAdmissionRequest<'_>,
    ) -> std::result::Result<AdmittedBranchStore, BranchAdmissionError> {
        Self::admit_branch_with_purpose(request, true, true, |runtime_directory| {
            let _ = fs::remove_dir_all(runtime_directory);
        })
    }

    fn admit_branch_with_purpose(
        request: BranchAdmissionRequest<'_>,
        read_only: bool,
        derived_repair: bool,
        cleanup: impl FnOnce(&Path),
    ) -> std::result::Result<AdmittedBranchStore, BranchAdmissionError> {
        Self::admit_branch_from_head_with_revalidation(
            request,
            read_only,
            derived_repair,
            || {},
            cleanup,
        )
    }

    fn admit_branch_from_head_with_revalidation(
        request: BranchAdmissionRequest<'_>,
        read_only: bool,
        derived_repair: bool,
        before_revalidation: impl FnOnce(),
        cleanup: impl FnOnce(&Path),
    ) -> std::result::Result<AdmittedBranchStore, BranchAdmissionError> {
        Self::admit_branch_from_project_with_revalidation(
            request,
            None,
            read_only,
            derived_repair,
            before_revalidation,
            cleanup,
        )
    }

    fn admit_branch_from_project_with_revalidation(
        request: BranchAdmissionRequest<'_>,
        project: Option<&CapturedProject>,
        read_only: bool,
        derived_repair: bool,
        before_revalidation: impl FnOnce(),
        cleanup: impl FnOnce(&Path),
    ) -> std::result::Result<AdmittedBranchStore, BranchAdmissionError> {
        let project_path =
            request
                .catalog_path
                .parent()
                .ok_or(BranchAdmissionError::IdentityMismatch(
                    "catalog has no project directory",
                ))?;
        let project_files = match project {
            Some(project) => project
                .file_descriptors()
                .with_configured_limit(request.replay_config.max_open_files)
                .map_err(BranchAdmissionError::Recovery)?,
            None => crate::file_descriptors::ProjectFileDescriptors::acquire_containing(
                project_path,
                request.replay_config.max_open_files,
            )
            .map_err(BranchAdmissionError::Recovery)?,
        };
        let _admission_resources = project_files
            .reserve_admission(MIN_BRANCH_ADMISSION_DESCRIPTORS)
            .map_err(|error| {
                BranchAdmissionError::Recovery(HawDBError::from_storage_error(error))
            })?;
        let total_open_started = std::time::Instant::now();
        if request.replay_config.recovery_mode == RecoveryMode::DoctorRepairTornTail {
            return Err(BranchAdmissionError::Recovery(HawDBError::Storage(
                "WAL repair is not available through database open; use DatabaseDoctor to plan and explicitly apply repair before opening in strict mode".into(),
            )));
        }
        let relational_only_v9_recovery = request.replay_config.relational_only_v9_recovery;
        if relational_only_v9_recovery {
            if !read_only || derived_repair {
                return Err(BranchAdmissionError::Recovery(HawDBError::Semantic(
                    "relational-only v9 recovery requires a read-only store".into(),
                )));
            }
            if request.replay_config.recovery_mode != RecoveryMode::Strict {
                return Err(BranchAdmissionError::Recovery(HawDBError::Semantic(
                    "relational-only v9 recovery requires RecoveryMode::Strict".into(),
                )));
            }
        }
        if read_only && request.replay_config.recovery_mode == RecoveryMode::AutoRepairTornTail {
            return Err(BranchAdmissionError::Recovery(HawDBError::ReadOnly {
                operation: "automatic WAL tail repair (open read-only with RecoveryMode::Strict)",
            }));
        }
        let before = ready_branch_record_from_project(
            project,
            request.catalog_path,
            request.branch_id,
            request.expected_metadata_revision,
            relational_only_v9_recovery,
        )?;
        let branch_directory =
            request
                .head_path
                .parent()
                .ok_or(BranchAdmissionError::IdentityMismatch(
                    "branch head has no branch directory",
                ))?;
        let branch_lease = Arc::new(
            match project {
                Some(project) => {
                    let directory = project
                        .capture_branch_directory(request.branch_id)
                        .map_err(|error| BranchAdmissionError::Recovery(error.into()))?;
                    #[cfg(test)]
                    if let Some(hook) =
                        AFTER_ADMISSION_BRANCH_CAPTURE.with(|hook| hook.borrow_mut().take())
                    {
                        hook();
                    }
                    if relational_only_v9_recovery {
                        DatabaseDirectoryLease::from_captured_read_only(directory)
                    } else if read_only && !derived_repair {
                        DatabaseDirectoryLease::from_captured_read_only_requiring_lock(directory)
                    } else {
                        DatabaseDirectoryLease::from_captured(directory)
                    }
                }
                None => {
                    if relational_only_v9_recovery {
                        DatabaseDirectoryLease::acquire_read_only(branch_directory)
                    } else if read_only && !derived_repair {
                        DatabaseDirectoryLease::acquire_read_only_requiring_lock(branch_directory)
                    } else {
                        DatabaseDirectoryLease::acquire(branch_directory)
                    }
                }
            }
            .map_err(BranchAdmissionError::Lease)?,
        );
        let head = match project {
            Some(_) => {
                let directory = branch_lease.captured_directory();
                let file = directory
                    .open_child(&directory.operation_context(), "branch.head")
                    .map_err(|error| BranchAdmissionError::Recovery(error.into()))?;
                branch_head::read_branch_head_file(file)
            }
            None => branch_head::read_branch_head(request.head_path),
        }
        .map_err(|error| BranchAdmissionError::Recovery(HawDBError::from_storage_error(error)))?;
        if let Some(project) = project {
            validate_captured_admission_namespace(project, &branch_lease, branch_directory)?;
        }
        if !derived_repair {
            super::derived_repair::reject_pending_derived_artifact_repair(branch_directory)
                .map_err(BranchAdmissionError::Recovery)?;
        }
        // A read-only admission only reads published objects; it never
        // creates the object or staging directories (#2029).
        let objects = if read_only && !derived_repair {
            ImmutableObjectStore::open_existing(
                request.immutable_store_root.to_path_buf(),
                crate::immutable_object::DEFAULT_MAX_OBJECT_BYTES,
            )
        } else {
            ImmutableObjectStore::open(request.immutable_store_root).map_err(|error| {
                BranchAdmissionError::Recovery(HawDBError::from_storage_error(error))
            })?
        };
        let root_bytes = objects.read(head.sealed_root).map_err(|error| {
            BranchAdmissionError::Recovery(HawDBError::from_storage_error(error))
        })?;
        let root = SealedRoot::decode(&root_bytes).map_err(|error| {
            BranchAdmissionError::Recovery(HawDBError::from_storage_error(error))
        })?;
        let root_reference = root.object_reference().map_err(|error| {
            BranchAdmissionError::Recovery(HawDBError::from_storage_error(error))
        })?;
        validate_admission_binding(&before, &head, &root, root_reference)?;
        if root.sealed_wals.len() > request.replay_config.max_branch_sealed_wal_intervals {
            return Err(BranchAdmissionError::SealedWalLimit {
                intervals: root.sealed_wals.len(),
                limit: request.replay_config.max_branch_sealed_wal_intervals,
            });
        }

        let active_wal_path = branch_directory.join(crate::artifact_files::wal_generation_file(
            head.active_wal.generation,
        ));
        let max_wal_bytes = request.replay_config.max_bytes.unwrap_or(u64::MAX);
        let mut captured_active_wal = if project.is_some() {
            let directory = branch_lease.captured_directory();
            let name = crate::artifact_files::wal_generation_file(head.active_wal.generation);
            let context = directory.operation_context();
            let file = if read_only {
                directory.open_child(&context, &name)
            } else {
                directory.open_wal_append_child(&context, &name)
            }
            .map_err(|error| BranchAdmissionError::Recovery(error.into()))?;
            Some(
                branch_head::validate_active_wal_prefix_from_open_file(
                    file,
                    head.active_wal,
                    max_wal_bytes,
                )
                .map_err(|error| {
                    BranchAdmissionError::Recovery(HawDBError::from_storage_error(error))
                })?,
            )
        } else {
            branch_head::validate_active_wal_prefix_from_file(
                &active_wal_path,
                head.active_wal,
                max_wal_bytes,
            )
            .map_err(|error| {
                BranchAdmissionError::Recovery(HawDBError::from_storage_error(error))
            })?;
            None
        };

        // Check reader capabilities before replacing disposable runtime files.
        // Keep the captured WAL handle so namespace replacement cannot redirect admission.
        let mut format_limits = request.replay_config;
        let mut check_formats = || -> Result<()> {
            let bytes = objects
                .read(root.durable_manifest)
                .map_err(HawDBError::from_storage_error)?;
            let text = std::str::from_utf8(&bytes).map_err(|_| {
                HawDBError::StorageIntegrity("sealed durable manifest is not UTF-8".into())
            })?;
            let manifest = super::DurableManifest::decode(text)?;
            manifest.validate()?;
            super::format_admission::validate_sealed_formats(
                &objects,
                &root,
                manifest,
                &mut format_limits,
            )?;
            let captured = captured_active_wal.is_some();
            let file = match captured_active_wal.take() {
                Some(file) => file,
                None => crate::file_io::File::open(&active_wal_path)?,
            };
            let (_, file) = super::format_admission::validate_wal_formats_from_file(
                file,
                root.commit_epoch,
                &mut format_limits,
                true,
            )?;
            if captured {
                captured_active_wal = Some(file);
            }
            Ok(())
        };
        let format_result = check_formats();

        let runtime_directory = branch_directory.join("runtime");
        // Mutable WAL dependencies survive disposable-runtime cleanup. They
        // belong to this UUID, never to its parent or to the materialization.
        let artifact_directory = branch_directory.join("data");
        if let Some(project) = project {
            validate_captured_admission_namespace(project, &branch_lease, branch_directory)?;
        }
        let result = (|| {
            format_result.map_err(BranchAdmissionError::Recovery)?;
            let mut catalog = crate::schema::Catalog::default();
            let manifest_open_started = std::time::Instant::now();
            // A read-only admission never touches the disposable runtime
            // directory: it reads the sealed manifest in memory and treats the
            // empty WAL anchor as virtual (#2029).
            let lazy_out_of_core_mount = request.replay_config.residency_mode
                == crate::config::StorageResidencyMode::OutOfCore
                && !derived_repair;
            let durable = if read_only && !derived_repair {
                let manifest = read_only_branch_runtime_manifest(
                    &objects,
                    &root,
                    &artifact_directory,
                    lazy_out_of_core_mount,
                )
                .map_err(BranchAdmissionError::Recovery)?;
                super::durable::DurableStore::open_branch_runtime_read_only(
                    &runtime_directory,
                    &artifact_directory,
                    request.immutable_store_root,
                    request.durability,
                    request.replay_config,
                    true,
                    super::durable::ReadOnlyBranchMount {
                        manifest,
                        branch_lease: Arc::clone(&branch_lease),
                    },
                )
            } else {
                mount_branch_runtime(
                    &objects,
                    &root,
                    &runtime_directory,
                    &artifact_directory,
                    derived_repair,
                    lazy_out_of_core_mount,
                )
                .map_err(BranchAdmissionError::Recovery)?;
                super::durable::DurableStore::open_branch_runtime(
                    &runtime_directory,
                    &artifact_directory,
                    request.immutable_store_root,
                    request.durability,
                    request.replay_config,
                    read_only,
                    !derived_repair,
                )
            }
            .map_err(BranchAdmissionError::Recovery)?;
            let unindexed = durable.relational_index_generation_artifacts.is_none();
            let recovery_replay_config = if request
                .replay_config
                .relational_index_mode
                .requires_authoritative_indexes()
                && unindexed
            {
                crate::config::WalReplayConfig {
                    relational_index_mode: crate::config::RelationalIndexMode::Materialized,
                    ..request.replay_config
                }
            } else {
                request.replay_config
            };
            let (mut store, _) = GraphStore::finish_open_with_replay(
                durable,
                &mut catalog,
                recovery_replay_config,
                super::elapsed_micros(manifest_open_started),
                |store, catalog, replay_config| {
                    let durable = store.durable.as_ref().expect("opened durable store");
                    // Anchor the recovery identity at the manifest generation
                    // and hash every validated record in contiguous LSN order,
                    // across sealed generations and the private suffix.
                    let mut source = RelationalRecoverySourceBuilder::new(
                        durable.wal_generation,
                        durable.wal_replay_start_lsn,
                    );
                    store.storage_recovery_report = if read_only && !derived_repair {
                        store.replay_virtual_empty_wal_anchor(replay_config)?
                    } else {
                        store.replay_wal_interval(catalog, replay_config, &mut source)?
                    };
                    store.replay_sealed_wals(
                        catalog,
                        &root,
                        &objects,
                        &runtime_directory,
                        replay_config,
                        &mut source,
                    )?;
                    #[cfg(test)]
                    if project.is_some()
                        && let Some(hook) =
                            AFTER_ACTIVE_WAL_CAPTURE.with(|hook| hook.borrow_mut().take())
                    {
                        hook();
                    }
                    store.replay_branch_active_wal(
                        catalog,
                        &head,
                        &active_wal_path,
                        replay_config,
                        &mut source,
                        &mut captured_active_wal,
                    )?;
                    store.finish_wal_recovery(
                        source,
                        store.storage_recovery_report.replayed_wal_entries,
                    )?;
                    Ok(std::mem::take(&mut store.storage_recovery_report))
                },
            )
            .map_err(BranchAdmissionError::Recovery)?;
            let activation_started = std::time::Instant::now();
            store
                .activate_out_of_core_relational_rows()
                .map_err(BranchAdmissionError::Recovery)?;
            store
                .storage_recovery_report
                .open_timings
                .post_replay_open_micros = store
                .storage_recovery_report
                .open_timings
                .post_replay_open_micros
                .saturating_add(super::elapsed_micros(activation_started));

            before_revalidation();
            let after = ready_branch_record_from_project(
                project,
                request.catalog_path,
                request.branch_id,
                request.expected_metadata_revision,
                relational_only_v9_recovery,
            )?;
            validate_admission_binding(&after, &head, &root, root_reference)?;
            require_captured_wal_name(&captured_active_wal, &active_wal_path)
                .map_err(BranchAdmissionError::Recovery)?;
            if let Some(project) = project {
                validate_captured_admission_namespace(project, &branch_lease, branch_directory)?;
            }
            // A read-only handle holds the branch lease for its lifetime, so
            // its head and sealed root cannot move or be reclaimed; it
            // publishes no root pin and never checkpoints (#2029).
            store.branch_root_pin = if read_only && !derived_repair {
                None
            } else {
                Some(
                    RootRegistry::open(
                        request.catalog_path.parent().ok_or(
                            BranchAdmissionError::IdentityMismatch("catalog has no directory"),
                        )?,
                        branch_directory,
                        head.project_id,
                        head.branch_id,
                        Arc::clone(&branch_lease),
                        head.sealed_root,
                    )
                    .map_err(|error| BranchAdmissionError::Recovery(error.into()))?,
                )
            };
            store.storage_recovery_report.open_timings.total_open_micros =
                super::elapsed_micros(total_open_started);
            Ok((store, catalog))
        })();
        // Keep the target lease outside recovery: a failure must finish runtime
        // cleanup before another opener can acquire ownership of this UUID.
        match result {
            Ok((mut store, catalog)) => {
                store.branch_lease = Some(Arc::clone(&branch_lease));
                let durable = store
                    .durable
                    .as_mut()
                    .expect("admission opened a durable store");
                if !read_only && let Some(file) = captured_active_wal.take() {
                    durable.wal_append_file =
                        Some(Arc::new(super::durable::WalAppendFile::new(file)));
                    durable.wal_append_owner = Some(branch_lease);
                    #[cfg(test)]
                    {
                        durable.wal_append_open_count = 1;
                    }
                }
                durable.allocation_project = project.cloned();
                let runtime_owner = durable.retain_admitted_runtime();
                durable.branch_runtime = Some(BranchRuntimeBinding {
                    block_mark_progress: Arc::default(),
                    catalog_path: request.catalog_path.to_path_buf(),
                    immutable_store_root: request.immutable_store_root.to_path_buf(),
                    head_path: request.head_path.to_path_buf(),
                    metadata_revision: request.expected_metadata_revision,
                    head,
                    root: Arc::new(root),
                    checkpoint_generation: durable.checkpoint_epoch,
                    max_sealed_wal_intervals: request.replay_config.max_branch_sealed_wal_intervals,
                    repair_publication: None,
                });
                store.branch_runtime_owner = Some(runtime_owner);
                let finalize_started = std::time::Instant::now();
                store
                    .finalize_open_with_authoritative_policy(
                        &catalog,
                        request.replay_config,
                        read_only && !derived_repair,
                        !read_only,
                    )
                    .map_err(BranchAdmissionError::Recovery)?;
                store
                    .storage_recovery_report
                    .open_timings
                    .post_replay_open_micros = store
                    .storage_recovery_report
                    .open_timings
                    .post_replay_open_micros
                    .saturating_add(super::elapsed_micros(finalize_started));
                Ok(AdmittedBranchStore { store, catalog })
            }
            Err(error) => {
                // A known replaced/uncertain locator cannot authorize unlink.
                // Relative cleanup and the remaining runtime paths are still
                // pending; retain this evidence when the legacy fence refuses.
                if !matches!(
                    error,
                    BranchAdmissionError::Recovery(HawDBError::UnsupportedStorageFormat(_))
                ) && !(read_only && !derived_repair)
                    && project.is_none_or(|project| {
                        validate_captured_admission_namespace(
                            project,
                            &branch_lease,
                            branch_directory,
                        )
                        .is_ok()
                    })
                {
                    cleanup(&runtime_directory);
                }
                Err(error)
            }
        }
    }

    /// Reconstructs a read/write GraphStore from immutable root objects for
    /// recovery qualification. The source directory is copied only as a
    /// container for non-checkpoint metadata; the root's manifest,
    /// checkpoint artifacts, and sealed WAL are all read from immutable
    /// objects. The current source manifest is never consulted.
    #[doc(hidden)]
    pub fn open_from_immutable_root(
        source: &GraphStore,
        root: &SealedRoot,
        immutable_store_root: impl AsRef<Path>,
        destination: impl AsRef<Path>,
        catalog: &mut crate::schema::Catalog,
    ) -> Result<GraphStore> {
        root.validate().map_err(HawDBError::from_storage_error)?;
        let source_durable = source.durable.as_ref().ok_or_else(|| {
            HawDBError::Storage("immutable root replay requires durable storage".to_string())
        })?;
        let destination = destination.as_ref();
        let _project_files =
            match crate::file_descriptors::ProjectFileDescriptors::containing(destination)? {
                Some(project) => project,
                None => crate::file_descriptors::ProjectFileDescriptors::acquire(
                    destination,
                    crate::file_descriptors::DEFAULT_MAX_OPEN_FILES,
                )?,
            };
        copy_recovery_container(&source_durable.root_path, destination)?;
        let objects = ImmutableObjectStore::open(immutable_store_root.as_ref())
            .map_err(HawDBError::from_storage_error)?;
        let manifest_bytes = objects
            .read(root.durable_manifest)
            .map_err(HawDBError::from_storage_error)?;
        fs::write(destination.join(MANIFEST_FILE), manifest_bytes)?;
        let manifest = DurableManifest::load(&destination.join(MANIFEST_FILE))?;
        materialize_checkpoint_bindings(&objects, destination, &root.checkpoint_bindings)?;
        if root.sealed_wals.len() != 1 {
            return Err(HawDBError::Storage(
                "immutable root replay currently requires one sealed WAL interval".to_string(),
            ));
        }
        let wal = objects
            .read(root.sealed_wals[0].object)
            .map_err(HawDBError::from_storage_error)?;
        let wal_path = manifest.wal_path(destination);
        if let Some(parent) = wal_path.parent() {
            fs::create_dir_all(parent)?;
        }
        fs::write(wal_path, wal)?;
        GraphStore::open(destination, catalog)
    }

    /// Opens an immutable root selected by a durable branch-head selector.
    /// This is the recovery-facing bridge used while the public branch facade
    /// remains in its separate lifecycle issue.
    #[doc(hidden)]
    pub fn open_from_branch_head(
        source: &GraphStore,
        head_path: impl AsRef<Path>,
        immutable_store_root: impl AsRef<Path>,
        destination: impl AsRef<Path>,
        catalog: &mut crate::schema::Catalog,
    ) -> Result<(GraphStore, branch_head::BranchHead)> {
        let head = branch_head::read_branch_head(head_path.as_ref())
            .map_err(HawDBError::from_storage_error)?;
        let objects = ImmutableObjectStore::open(immutable_store_root.as_ref())
            .map_err(HawDBError::from_storage_error)?;
        let root_bytes = objects
            .read(head.sealed_root)
            .map_err(HawDBError::from_storage_error)?;
        let root = SealedRoot::decode(&root_bytes).map_err(HawDBError::from_storage_error)?;
        let store = Self::open_from_immutable_root(
            source,
            &root,
            immutable_store_root,
            destination,
            catalog,
        )?;
        Ok((store, head))
    }

    /// Seals the current active WAL, publishes the validated manifest-bound
    /// checkpoint closure and root, and creates the next private WAL. The
    /// caller must keep the branch publication barrier until
    /// [`GraphStore::complete_immutable_root_handoff`] succeeds.
    ///
    /// This method intentionally publishes only artifacts enumerated by the
    /// validated durable manifest. Physical descendants still require their
    /// family readers to contribute closure inputs before #779 is complete.
    pub fn prepare_immutable_root_handoff(
        &mut self,
        immutable_store_root: impl AsRef<Path>,
    ) -> Result<PreparedImmutableRootHandoff> {
        self.ensure_usable()?;
        let registry = self
            .branch_root_pin
            .as_ref()
            .map(|pin| Arc::clone(pin.registry()));
        let publication = registry
            .as_ref()
            .map(|registry| registry.publication())
            .transpose()?;
        let durable = self.durable.as_ref().ok_or_else(|| {
            HawDBError::Storage("immutable root handoff requires durable storage".to_string())
        })?;
        if durable.read_only {
            return Err(HawDBError::ReadOnly {
                operation: "prepare_immutable_root_handoff",
            });
        }
        if let Some(branch) = &durable.branch_runtime
            && branch.checkpoint_generation == durable.checkpoint_epoch
            && branch.root.sealed_wals.len() >= branch.max_sealed_wal_intervals
            && durable.next_lsn > durable.wal_replay_start_lsn
        {
            return Err(HawDBError::Storage(format!(
                "branch sealed WAL interval limit exceeded: {}; checkpoint before sealing again",
                branch.max_sealed_wal_intervals
            )));
        }
        let max_active_wal_bytes = durable.max_wal_bytes.unwrap_or(u64::MAX);
        let immutable_store_root = immutable_store_root.as_ref().to_path_buf();
        if let Some(branch) = &durable.branch_runtime
            && fs::canonicalize(&immutable_store_root)?
                != fs::canonicalize(&branch.immutable_store_root)?
        {
            return Err(HawDBError::StorageIntegrity(
                "admitted publication must use its project object store".into(),
            ));
        }
        if let Some(publication) = &publication {
            publication.check_capacity()?;
        }
        let mut objects = ImmutableObjectStore::open(&immutable_store_root)
            .map_err(HawDBError::from_storage_error)?;
        let rotation = match &durable.branch_runtime {
            Some(branch) => {
                let directory = branch.head_path.parent().ok_or_else(|| {
                    HawDBError::Storage("admitted head has no branch directory".into())
                })?;
                prepare_fresh_branch_wal_rotation(
                    &durable.wal_path,
                    directory,
                    durable.wal_generation,
                    durable.wal_replay_start_lsn,
                    max_active_wal_bytes,
                    &mut objects,
                )?
            }
            None => {
                let generation = durable
                    .wal_generation
                    .checked_add(1)
                    .ok_or_else(|| HawDBError::Storage("WAL generation overflow".into()))?;
                let path = durable
                    .root_path
                    .join(crate::artifact_files::wal_generation_file(generation));
                prepare_wal_rotation(
                    &durable.wal_path,
                    &path,
                    durable.wal_generation,
                    generation,
                    durable.wal_replay_start_lsn,
                    max_active_wal_bytes,
                    &mut objects,
                )
                .map_err(HawDBError::from_storage_error)?
            }
        };

        let root = publish_sealed_root(durable, self.commit_epoch, rotation.sealed, &mut objects)?;
        let root_pin = publication
            .as_ref()
            .map(|publication| {
                publication
                    .pin(
                        root.object_reference()
                            .map_err(HawDBError::from_storage_error)?,
                    )
                    .map_err(HawDBError::from)
            })
            .transpose()?;
        Ok(PreparedImmutableRootHandoff {
            root,
            rotation,
            immutable_store_root,
            objects,
            _source_lease: self.branch_lease.clone(),
            _root_pin: root_pin,
        })
    }

    /// Switches the branch head to a previously prepared immutable root and
    /// successor WAL, then updates this GraphStore's durable WAL identity.
    pub fn complete_immutable_root_handoff(
        &mut self,
        prepared: PreparedImmutableRootHandoff,
        head_path: impl AsRef<Path>,
        project_id: [u8; 16],
        branch_id: [u8; 16],
        expected_head_generation: u64,
    ) -> Result<branch_head::BranchHead> {
        let result = self.complete_immutable_root_handoff_inner(
            prepared,
            head_path.as_ref(),
            project_id,
            branch_id,
            expected_head_generation,
        );
        self.poison_on_storage_error(&result);
        result
    }

    fn complete_immutable_root_handoff_inner(
        &mut self,
        prepared: PreparedImmutableRootHandoff,
        head_path: &Path,
        project_id: [u8; 16],
        branch_id: [u8; 16],
        expected_head_generation: u64,
    ) -> Result<branch_head::BranchHead> {
        self.ensure_usable()?;
        let registry = self
            .branch_root_pin
            .as_ref()
            .map(|pin| Arc::clone(pin.registry()));
        let _publication = registry
            .as_ref()
            .map(|registry| registry.publication())
            .transpose()?;
        let durable = self.durable.as_mut().ok_or_else(|| {
            HawDBError::Storage("immutable root handoff requires durable storage".to_string())
        })?;
        let max_active_wal_bytes = durable.max_wal_bytes.unwrap_or(u64::MAX);
        let root_reference = prepared
            .root
            .object_reference()
            .map_err(HawDBError::from_storage_error)?;
        if let Some(current_pin) = &self.branch_root_pin
            && !prepared._root_pin.as_ref().is_some_and(|pin| {
                pin.root() == root_reference && Arc::ptr_eq(pin.registry(), current_pin.registry())
            })
        {
            return Err(HawDBError::StorageIntegrity(
                "prepared root does not match its registered pin".into(),
            ));
        }
        if let Some(publication) = durable
            .branch_runtime
            .as_ref()
            .and_then(|branch| branch.repair_publication.as_ref())
        {
            let header = crate::wal::frame::encode_binary_wal_header(
                prepared.rotation.next_generation,
                prepared.rotation.next_start_lsn,
            );
            let target = branch_head::BranchHead {
                project_id,
                branch_id,
                physical_generation: expected_head_generation
                    .checked_add(1)
                    .ok_or_else(|| HawDBError::Storage("repair head generation overflow".into()))?,
                sealed_root: root_reference,
                logical_commit_epoch: self.commit_epoch,
                active_wal: branch_head::ActiveWalIdentity {
                    generation: prepared.rotation.next_generation,
                    replay_start_lsn: prepared.rotation.next_start_lsn,
                    byte_length: header.len() as u64,
                    sha256: hawdb_integrity::integrity_digest(&header).sha256,
                },
            };
            publication.record_target_head(&target)?;
        }
        let mut objects = if prepared.objects.root_path() == prepared.immutable_store_root.as_path()
        {
            prepared.objects
        } else {
            // The public path can be retargeted by a low-level caller. Never
            // transfer completed namespace barriers to a different store.
            ImmutableObjectStore::open(&prepared.immutable_store_root)
                .map_err(HawDBError::from_storage_error)?
        };
        let head = branch_head::publish_prepared_wal_rotation_with_root(
            head_path,
            branch_head::PreparedWalRootPublicationRequest {
                expected_current_generation: expected_head_generation,
                project_id,
                branch_id,
                logical_commit_epoch: self.commit_epoch,
                prepared: &prepared.rotation,
                max_active_wal_bytes,
            },
            &prepared.root,
            &mut objects,
        )
        .map_err(wal_rotation_publication_error)?;
        if head.sealed_root != root_reference {
            return Err(HawDBError::StorageIntegrity(
                "published branch head selected an unexpected immutable root".to_string(),
            ));
        }
        durable.wal_append_file = None;
        durable.wal_append_owner = None;
        durable.wal_path = prepared.rotation.next_wal_path;
        durable.wal_generation = prepared.rotation.next_generation;
        durable.wal_replay_start_lsn = prepared.rotation.next_start_lsn;
        // The publication primitive already validated this exact successor.
        // No fallible IO may separate a durable selector switch from adopting
        // its complete in-memory WAL/head identity.
        durable.set_synced_wal_bytes(head.active_wal.byte_length);
        durable.wal_commit_epoch = self.commit_epoch;
        durable.wal_tail_repair = None;
        self.branch_root_pin = prepared._root_pin;
        if let Some(branch) = &mut durable.branch_runtime {
            branch.head = head;
            branch.root = Arc::new(prepared.root);
            branch.checkpoint_generation = durable.checkpoint_epoch;
        }
        Ok(head)
    }

    /// The current seal/rotation selector of an admitted branch.
    #[doc(hidden)]
    pub fn admitted_branch_head(&self) -> Option<&branch_head::BranchHead> {
        self.durable
            .as_ref()
            .and_then(|durable| durable.branch_runtime.as_ref())
            .map(|branch| &branch.head)
    }

    /// Recovery may reconstruct derived runtime files, but a read-only
    /// execution context cannot append WAL, checkpoint, or publish a head.
    #[doc(hidden)]
    pub fn make_admitted_branch_read_only(&mut self) -> Result<()> {
        let durable = self.durable.as_mut().ok_or_else(|| {
            HawDBError::Storage("read-only branch requires an admitted store".into())
        })?;
        if durable.branch_runtime.is_none() {
            return Err(HawDBError::Storage("store has no admitted branch".into()));
        }
        let projection_generation_root = durable.root_path.join("projection-generations");
        let projection_generations = if fs::try_exists(&projection_generation_root)? {
            Some(
                crate::projection_generation::ProjectionGenerationStore::open_existing(
                    &projection_generation_root,
                )
                .map_err(HawDBError::from_storage_error)?,
            )
        } else {
            None
        };
        self.projection_generations = projection_generations;
        durable.read_only = true;
        Ok(())
    }

    /// Seals the exact committed revision while exclusive runtime access
    /// prevents concurrent writes. Ordinary commits continue to append WAL.
    #[doc(hidden)]
    pub fn seal_admitted_branch(
        &mut self,
        expected_commit_epoch: u64,
    ) -> Result<branch_head::BranchHead> {
        self.ensure_usable()?;
        if self.commit_epoch != expected_commit_epoch {
            return Err(HawDBError::Semantic(format!(
                "branch source revision is stale: expected {expected_commit_epoch}, found {}",
                self.commit_epoch
            )));
        }
        if let Some(head) = self.admitted_branch_head()
            && head.logical_commit_epoch == self.commit_epoch
        {
            return Ok(*head);
        }
        let result = self.publish_admitted_branch_root();
        self.poison_on_storage_error(&result);
        result
    }

    /// Refresh administrative metadata without replacing a live branch runtime.
    /// Its admitted head/root identity remains authoritative for the data plane.
    #[doc(hidden)]
    pub fn refresh_admitted_branch_metadata(
        &mut self,
        expected_metadata_revision: u64,
    ) -> std::result::Result<(), BranchAdmissionError> {
        self.ensure_usable()
            .map_err(BranchAdmissionError::Recovery)?;
        let branch = self
            .durable
            .as_mut()
            .and_then(|durable| durable.branch_runtime.as_mut())
            .ok_or(BranchAdmissionError::IdentityMismatch(
                "store has no admitted branch",
            ))?;
        let id = branch_catalog::BranchId::new(hawdb_core::Uuid::from_bytes(branch.head.branch_id))
            .map_err(|_| BranchAdmissionError::IdentityMismatch("invalid admitted branch UUID"))?;
        let record = ready_branch_record(&branch.catalog_path, id, expected_metadata_revision)?;
        validate_admission_binding(&record, &branch.head, &branch.root, branch.head.sealed_root)?;
        branch.metadata_revision = expected_metadata_revision;
        Ok(())
    }

    pub(super) fn publish_admitted_branch_root(&mut self) -> Result<branch_head::BranchHead> {
        let branch = self
            .durable
            .as_ref()
            .and_then(|durable| durable.branch_runtime.clone())
            .ok_or_else(|| HawDBError::Storage("store has no admitted branch".to_string()))?;
        // The writer already owns its branch; this is a revalidation before a
        // publication that waits for the metadata lock anyway. Wait here too,
        // so another owner's publication or object sweep (#1736) cannot fail
        // this branch's checkpoint as "busy".
        ready_branch_record_waiting(
            &branch.catalog_path,
            branch_catalog::BranchId::new(hawdb_core::Uuid::from_bytes(branch.head.branch_id))
                .map_err(HawDBError::from_storage_error)?,
            branch.metadata_revision,
        )
        .map_err(HawDBError::from_storage_error)?;
        let prepared = self.prepare_immutable_root_handoff(&branch.immutable_store_root)?;
        self.complete_immutable_root_handoff(
            prepared,
            &branch.head_path,
            branch.head.project_id,
            branch.head.branch_id,
            branch.head.physical_generation,
        )
    }

    pub(super) fn authorize_derived_repair_publication(
        &mut self,
        publication: Arc<super::derived_repair::publication::DerivedRepairPublication>,
    ) -> Result<()> {
        let branch = self
            .durable
            .as_mut()
            .and_then(|durable| durable.branch_runtime.as_mut())
            .ok_or_else(|| {
                HawDBError::Storage("repair publication requires an admitted branch".into())
            })?;
        branch.repair_publication = Some(publication);
        Ok(())
    }

    /// Replays the target branch's active WAL after opening the sealed root
    /// materialization. The root's sealed WAL has already been replayed by the
    /// ordinary durable opener; the private WAL must start at exactly that
    /// replay boundary and is then adopted as the mutable WAL for this runtime.
    fn replay_branch_active_wal(
        &mut self,
        catalog: &mut crate::schema::Catalog,
        head: &branch_head::BranchHead,
        active_wal_path: &Path,
        replay_config: WalReplayConfig,
        source: &mut RelationalRecoverySourceBuilder,
        captured_file: &mut Option<fs::File>,
    ) -> Result<()> {
        self.replay_branch_wal_interval(
            catalog,
            BranchWalReplayInput {
                path: active_wal_path,
                generation: head.active_wal.generation,
                start_lsn: head.active_wal.replay_start_lsn,
                captured_file: Some(captured_file),
            },
            replay_config,
            source,
        )?;
        require_captured_wal_name(captured_file, active_wal_path)?;
        if self.commit_epoch < head.logical_commit_epoch {
            return Err(HawDBError::Storage(format!(
                "branch head commit epoch {} exceeds recovered epoch {}",
                head.logical_commit_epoch, self.commit_epoch
            )));
        }
        Ok(())
    }

    fn replay_sealed_wals(
        &mut self,
        catalog: &mut crate::schema::Catalog,
        root: &SealedRoot,
        objects: &ImmutableObjectStore,
        runtime_directory: &Path,
        mut replay_config: WalReplayConfig,
        source: &mut RelationalRecoverySourceBuilder,
    ) -> Result<()> {
        // Immutable intervals are published commits, never repairable tails.
        replay_config.recovery_mode = RecoveryMode::Strict;
        for interval in &root.sealed_wals {
            let bytes = objects
                .read(interval.object)
                .map_err(HawDBError::from_storage_error)?;
            let (generation, start_lsn) = crate::wal::frame::decode_binary_wal_header(&bytes)?;
            if start_lsn != interval.start_lsn {
                return Err(HawDBError::Storage(
                    "sealed WAL header differs from its declared interval".to_string(),
                ));
            }
            if self
                .durable
                .as_ref()
                .is_some_and(|durable| durable.read_only)
            {
                // Replay the verified immutable object in place: a read-only
                // admission never stages a copy under the runtime (#2029).
                let path = objects.object_path(interval.object);
                let mut file = Some(fs::File::open(&path)?);
                self.replay_branch_wal_interval(
                    catalog,
                    BranchWalReplayInput {
                        path: &path,
                        generation,
                        start_lsn,
                        captured_file: Some(&mut file),
                    },
                    replay_config,
                    source,
                )?;
            } else {
                let path = runtime_directory.join("replay.hawdb");
                fs::write(&path, bytes)?;
                self.replay_branch_wal_interval(
                    catalog,
                    BranchWalReplayInput {
                        path: &path,
                        generation,
                        start_lsn,
                        captured_file: None,
                    },
                    replay_config,
                    source,
                )?;
            }
            if self.durable.as_ref().map(|durable| durable.next_lsn) != Some(interval.end_lsn) {
                return Err(HawDBError::Storage(
                    "sealed WAL replay does not reach the declared interval boundary".to_string(),
                ));
            }
        }
        if self.commit_epoch != root.commit_epoch {
            return Err(HawDBError::Storage(
                "sealed WAL replay does not recover the declared root epoch".to_string(),
            ));
        }
        Ok(())
    }

    fn replay_branch_wal_interval(
        &mut self,
        catalog: &mut crate::schema::Catalog,
        input: BranchWalReplayInput<'_>,
        mut replay_config: WalReplayConfig,
        source: &mut RelationalRecoverySourceBuilder,
    ) -> Result<()> {
        let BranchWalReplayInput {
            path,
            generation,
            start_lsn,
            captured_file,
        } = input;
        let mut absent = None;
        let captured_file = captured_file.unwrap_or(&mut absent);
        let before = self.storage_recovery_report.clone();
        replay_config.max_entries = replay_config
            .max_entries
            .map(|limit| {
                limit
                    .checked_sub(before.replayed_wal_entries)
                    .ok_or_else(|| {
                        HawDBError::Storage("branch WAL replay entry budget exceeded".to_string())
                    })
            })
            .transpose()?;
        replay_config.max_bytes = replay_config
            .max_bytes
            .map(|limit| {
                limit.checked_sub(before.replayed_wal_bytes).ok_or_else(|| {
                    HawDBError::Storage("branch WAL replay byte budget exceeded".to_string())
                })
            })
            .transpose()?;
        let durable = self.durable.as_mut().ok_or_else(|| {
            HawDBError::Storage("branch admission requires durable storage".to_string())
        })?;
        if durable.next_lsn != start_lsn {
            return Err(HawDBError::Storage(format!(
                "branch WAL starts at {start_lsn}, but preceding replay ended at {}",
                durable.next_lsn
            )));
        }
        durable.wal_path = path.to_path_buf();
        durable.wal_append_file = None;
        durable.wal_append_owner = None;
        durable.wal_generation = generation;
        durable.wal_replay_start_lsn = start_lsn;
        let repair_directory = path.parent().ok_or_else(|| {
            HawDBError::StorageIntegrity("branch WAL has no parent directory".into())
        })?;
        if !durable.read_only && replay_config.recovery_mode == RecoveryMode::AutoRepairTornTail {
            require_captured_wal_name(captured_file, path)?;
        }
        durable.wal_tail_repair = if !durable.read_only
            && replay_config.recovery_mode == RecoveryMode::AutoRepairTornTail
        {
            super::doctor::resume_automatic_wal_tail_repair_locked(repair_directory, replay_config)?
        } else {
            super::doctor::reject_pending_wal_doctor_repair(repair_directory)?;
            None
        };
        let wal_bytes = match captured_file.as_ref() {
            Some(file) => file.metadata()?.len(),
            None => fs::metadata(path)?.len(),
        };
        durable.set_synced_wal_bytes(wal_bytes);
        self.storage_recovery_report = combine_recovery_reports(
            before,
            self.replay_wal_interval_with_file(catalog, replay_config, source, captured_file)?,
        );
        Ok(())
    }

    /// Publishes an initial sealed snapshot with a private empty WAL.
    /// The ordinary database remains manifest-owned: changing its writer here
    /// would lose subsequent writes when ordinary open replays the manifest WAL.
    #[doc(hidden)]
    pub fn initialize_immutable_root_head(
        &mut self,
        immutable_store_root: impl AsRef<Path>,
        head_path: impl AsRef<Path>,
        project_id: [u8; 16],
        branch_id: [u8; 16],
    ) -> Result<branch_head::BranchHead> {
        self.ensure_usable()?;
        let durable = self.durable.as_ref().ok_or_else(|| {
            HawDBError::Storage(
                "immutable root initialization requires durable storage".to_string(),
            )
        })?;
        if durable.read_only {
            return Err(HawDBError::ReadOnly {
                operation: "initialize_immutable_root_head",
            });
        }
        let max_active_wal_bytes = durable.max_wal_bytes.unwrap_or(u64::MAX);
        let mut objects = ImmutableObjectStore::open(immutable_store_root.as_ref())
            .map_err(HawDBError::from_storage_error)?;
        let sealed = seal_wal_file(
            &durable.wal_path,
            durable.wal_generation,
            durable.wal_replay_start_lsn,
            max_active_wal_bytes,
            &mut objects,
        )
        .map_err(HawDBError::from_storage_error)?;
        let root = publish_sealed_root(durable, self.commit_epoch, sealed, &mut objects)?;
        let root_reference = root
            .object_reference()
            .map_err(HawDBError::from_storage_error)?;
        let generation = durable.wal_generation.checked_add(1).ok_or_else(|| {
            HawDBError::Storage("initial branch WAL generation overflow".to_string())
        })?;
        let head_path = head_path.as_ref();
        let wal_path =
            head_path.with_file_name(crate::artifact_files::wal_generation_file(generation));
        if wal_path.try_exists()? {
            // A crash may leave the private WAL before publishing the selector.
            // Only an exact empty successor can be reused; never adopt data.
            let header = crate::wal::frame::encode_binary_wal_header(generation, sealed.end_lsn);
            if fs::metadata(&wal_path)?.len() != header.len() as u64
                || fs::read(&wal_path)? != header
            {
                return Err(HawDBError::Storage(
                    "initial branch WAL is not the expected empty successor".to_string(),
                ));
            }
            return branch_head::create_initial_branch_head(
                branch_head::InitialBranchHeadRequest {
                    path: head_path,
                    project_id,
                    branch_id,
                    sealed_root: root_reference,
                    logical_commit_epoch: self.commit_epoch,
                    wal_path: &wal_path,
                    wal_generation: generation,
                    replay_start_lsn: sealed.end_lsn,
                    max_active_wal_bytes,
                },
            )
            .map_err(HawDBError::from_storage_error);
        }
        branch_head::create_child_branch_head(
            head_path,
            branch_head::ChildBranchHeadRequest {
                project_id,
                branch_id,
                sealed_root: root_reference,
                logical_commit_epoch: self.commit_epoch,
                active_wal_generation: generation,
                replay_start_lsn: sealed.end_lsn,
                head_path: head_path.to_path_buf(),
                wal_path,
            },
            max_active_wal_bytes,
        )
        .map_err(HawDBError::from_storage_error)
    }
}

fn wal_rotation_publication_error(error: branch_head::WalRotationPublicationError) -> HawDBError {
    match error {
        branch_head::WalRotationPublicationError::Head(
            branch_head::BranchHeadError::CandidatePublicationUncertain { .. },
        ) => HawDBError::StorageIntegrity(format!(
            "branch head publication is uncertain; close and reopen the branch: {error}"
        )),
        _ => HawDBError::from_storage_error(error),
    }
}

fn prepare_fresh_branch_wal_rotation(
    old_path: &Path,
    directory: &Path,
    old_generation: u64,
    start_lsn: u64,
    max_bytes: u64,
    objects: &mut ImmutableObjectStore,
) -> Result<PreparedWalRotation> {
    let mut generation = old_generation
        .checked_add(1)
        .ok_or_else(|| HawDBError::Storage("WAL generation overflow".into()))?;
    loop {
        let next_path = directory.join(crate::artifact_files::wal_generation_file(generation));
        match prepare_wal_rotation(
            old_path,
            &next_path,
            old_generation,
            generation,
            start_lsn,
            max_bytes,
            objects,
        ) {
            Ok(rotation) => return Ok(rotation),
            Err(crate::sealed_wal::SealedWalError::SuccessorAlreadyExists { .. }) => {
                // An interrupted publication can leave a durable candidate.
                // Keep it as evidence and use atomic create_new for retry.
                generation = generation
                    .checked_add(1)
                    .ok_or_else(|| HawDBError::Storage("WAL generation overflow".into()))?;
            }
            Err(error) => return Err(HawDBError::from_storage_error(error)),
        }
    }
}

/// Count only complete, contiguous transactions. A framed record is one commit,
/// including mixed schema/data batches; inner operations never advance epoch.
fn validate_source_wal(
    objects: &ImmutableObjectStore,
    root: &SealedRoot,
    head: &branch_head::BranchHead,
    path: &Path,
    config: WalReplayConfig,
) -> Result<(u64, u64)> {
    let bytes = objects
        .read(root.durable_manifest)
        .map_err(HawDBError::from_storage_error)?;
    let manifest = DurableManifest::decode(
        std::str::from_utf8(&bytes).map_err(HawDBError::from_storage_error)?,
    )?;
    if manifest.checkpoint_commit_epoch != root.checkpoint_epoch
        || manifest.wal_replay_start_lsn != root.wal_replay_start_lsn
        || root.replay_end_lsn().checked_sub(root.wal_replay_start_lsn)
            != root.commit_epoch.checked_sub(root.checkpoint_epoch)
    {
        return Err(HawDBError::StorageIntegrity(
            "sealed source recovery boundaries differ".into(),
        ));
    }
    let mut entries = root.commit_epoch - root.checkpoint_epoch;
    let mut bytes = 0u64;
    for interval in &root.sealed_wals {
        let length = interval
            .object
            .byte_length
            .checked_sub(crate::wal::frame::WAL_BINARY_FILE_HEADER_BYTES as u64)
            .ok_or_else(|| {
                HawDBError::StorageIntegrity("sealed WAL is shorter than its header".into())
            })?;
        bytes = bytes
            .checked_add(length)
            .ok_or_else(|| HawDBError::Storage("branch WAL byte count overflow".into()))?;
    }
    ensure_source_wal_budget(entries, bytes, config)?;
    branch_head::validate_active_wal_prefix_from_file(
        path,
        head.active_wal,
        config.max_bytes.unwrap_or(u64::MAX),
    )
    .map_err(HawDBError::from_storage_error)?;
    let mut cursor = match crate::wal::WalRecordCursor::open(path, config.max_record_bytes)? {
        crate::wal::WalOpenOutcome::Cursor(cursor) => *cursor,
        _ => {
            return Err(HawDBError::StorageIntegrity(
                "source private WAL has an invalid header".into(),
            ))
        }
    };
    if cursor.generation() != head.active_wal.generation
        || cursor.start_lsn() != head.active_wal.replay_start_lsn
    {
        return Err(HawDBError::StorageIntegrity(
            "source private WAL identity differs".into(),
        ));
    }
    let mut end_lsn = cursor.start_lsn();
    let mut epoch = root.commit_epoch;
    loop {
        match cursor.next()? {
            crate::wal::WalCursorEvent::Entry {
                entry, encoded_len, ..
            } => {
                if entry.lsn != end_lsn {
                    return Err(HawDBError::StorageIntegrity(
                        "source private WAL has an LSN gap".into(),
                    ));
                }
                entries = entries
                    .checked_add(1)
                    .ok_or_else(|| HawDBError::Storage("branch WAL entry count overflow".into()))?;
                bytes = bytes
                    .checked_add(encoded_len)
                    .ok_or_else(|| HawDBError::Storage("branch WAL byte count overflow".into()))?;
                ensure_source_wal_budget(entries, bytes, config)?;
                epoch = epoch
                    .checked_add(1)
                    .ok_or_else(|| HawDBError::Storage("branch commit epoch overflow".into()))?;
                crate::wal::validate_wal_op_values(std::slice::from_ref(&entry.op))?;
                validate_source_wal_op(&entry.op, epoch, config.max_batch_operations)?;
                end_lsn = end_lsn
                    .checked_add(1)
                    .ok_or_else(|| HawDBError::Storage("branch WAL LSN overflow".into()))?;
            }
            crate::wal::WalCursorEvent::TornTail { reason, .. }
            | crate::wal::WalCursorEvent::Corrupt { reason, .. } => {
                // Sealing never truncates/quarantines evidence or guesses a
                // committed prefix, even under a relaxed durability policy.
                return Err(HawDBError::StorageIntegrity(format!(
                    "source private WAL is damaged: {reason}"
                )));
            }
            crate::wal::WalCursorEvent::Eof => return Ok((epoch, end_lsn)),
        }
    }
}

fn ensure_source_wal_budget(entries: u64, bytes: u64, config: WalReplayConfig) -> Result<()> {
    if config
        .max_entries
        .is_some_and(|limit| entries > limit as u64)
    {
        return Err(HawDBError::Storage(
            "branch WAL replay entry budget exceeded".into(),
        ));
    }
    if config.max_bytes.is_some_and(|limit| bytes > limit) {
        return Err(HawDBError::Storage(
            "branch WAL replay byte budget exceeded".into(),
        ));
    }
    Ok(())
}

pub(super) fn validate_source_wal_op(
    op: &crate::wal::WalOp,
    epoch: u64,
    max_batch_ops: Option<usize>,
) -> Result<()> {
    use crate::wal::WalOp;
    let embedded_epoch = match op {
        WalOp::Relational { record } => Some(
            crate::relational::decode_relational_wal_batch(
                record,
                crate::relational::RelationalDecodeLimits::wal(),
            )
            .map_err(crate::relational::RelationalError::into_wal_recovery_error)?
            .epoch,
        ),
        WalOp::RelationalSnapshot { record } => Some(
            crate::relational::decode_relational_checkpoint(
                record,
                crate::relational::RelationalDecodeLimits::checkpoint(),
            )
            .map_err(crate::relational::RelationalError::into_wal_recovery_error)?
            .epoch,
        ),
        WalOp::Append { record } => Some(
            crate::append_table::decode_append_wal_batch(
                record,
                crate::append_table::AppendDecodeLimits::wal(),
            )
            .map_err(HawDBError::from_storage_error)?
            .epoch,
        ),
        WalOp::Batch(ops) => {
            if max_batch_ops.is_some_and(|limit| ops.len() > limit) {
                return Err(HawDBError::Storage(
                    "branch WAL batch operation budget exceeded".into(),
                ));
            }
            for op in ops {
                validate_source_wal_op(op, epoch, max_batch_ops)?;
            }
            None
        }
        _ => None,
    };
    if embedded_epoch.is_some_and(|actual| actual != epoch) {
        return Err(HawDBError::StorageIntegrity(format!(
            "source WAL transaction epoch mismatch: expected {epoch}, found {}",
            embedded_epoch.unwrap_or_default(),
        )));
    }
    Ok(())
}

fn create_child_from_sealed_head(
    catalog_path: &Path,
    parent_head_path: &Path,
    child_head_path: &Path,
    child_wal_path: &Path,
    parent: branch_head::BranchHead,
    max_active_wal_bytes: u64,
    request: branch_catalog::CreateRequest,
) -> Result<branch_catalog::BranchCreateResult> {
    if request.base_root_digest != *parent.sealed_root.sha256.as_bytes()
        || request.source_commit_epoch != parent.logical_commit_epoch
    {
        return Err(HawDBError::Storage(
            "child branch request does not match the selected parent head".to_string(),
        ));
    }
    let active_wal_generation = parent
        .active_wal
        .generation
        .checked_add(1)
        .ok_or_else(|| HawDBError::Storage("child WAL generation overflow".to_string()))?;
    let child_request = branch_head::ChildBranchHeadRequest {
        project_id: parent.project_id,
        branch_id: *request.id.as_uuid().as_bytes(),
        sealed_root: parent.sealed_root,
        logical_commit_epoch: parent.logical_commit_epoch,
        active_wal_generation,
        replay_start_lsn: parent.active_wal.replay_start_lsn,
        head_path: child_head_path.to_path_buf(),
        wal_path: child_wal_path.to_path_buf(),
    };
    let expected_parent = branch_head::ChildBranchSourceExpectation {
        branch_id: parent.branch_id,
        physical_generation: parent.physical_generation,
        logical_commit_epoch: parent.logical_commit_epoch,
        sealed_root: parent.sealed_root,
    };
    branch_catalog::create_branch_from_parent(
        catalog_path,
        parent_head_path,
        child_request,
        expected_parent,
        max_active_wal_bytes,
        request,
    )
    .map_err(HawDBError::from_storage_error)
}

fn publish_sealed_root(
    durable: &super::durable::DurableStore,
    commit_epoch: u64,
    sealed: SealedWalPublication,
    objects: &mut ImmutableObjectStore,
) -> Result<SealedRoot> {
    let manifest_bytes = fs::read(durable.manifest_path())?;
    let manifest =
        DurableManifest::decode(std::str::from_utf8(&manifest_bytes).map_err(|error| {
            HawDBError::or_stop(&error, || {
                HawDBError::Storage(format!("decode durable manifest bytes: {error}"))
            })
        })?)?;
    let durable_manifest = ObjectReference::for_bytes(
        ObjectKind::DurableManifest,
        ObjectKind::DurableManifest.current_format_version(),
        &manifest_bytes,
    );
    objects
        .publish(durable_manifest, &manifest_bytes)
        .map_err(HawDBError::from_storage_error)?;
    // Admission/publication already validated this root, and the runtime
    // lease pins its immutable closure against reclamation.
    let previous = durable.branch_runtime.as_ref().map(|branch| &branch.root);
    let same_checkpoint = previous.as_ref().is_some_and(|root| {
        root.durable_manifest == durable_manifest
            && root.checkpoint_epoch == manifest.checkpoint_commit_epoch
            && root.wal_replay_start_lsn == manifest.wal_replay_start_lsn
    });
    let (checkpoint_references, checkpoint_bindings, mut sealed_wals) = if same_checkpoint {
        // An unchanged, already-published checkpoint is shared by immutable
        // reference. Sealing must not reread/hash the mutable materialization
        // or scale with the checkpoint's data size.
        let previous = previous.expect("same checkpoint has a previous root");
        (
            previous.checkpoint_references.clone(),
            previous.checkpoint_bindings.clone(),
            previous.sealed_wals.clone(),
        )
    } else {
        let plan = durable.checkpoint_closure_plan(manifest)?;
        let bindings = checkpoint_artifact_bindings(&durable.root_path, plan.inputs())?;
        let closure = plan
            .publish_sealed_with_work(objects, crate::immutable_object::BlockWork::default())
            .map_err(HawDBError::from_storage_error)?;
        // A new manifest includes its checkpoint replay boundary. Previously
        // sealed intervals are covered and must not be replayed a second time.
        (closure.references, bindings, Vec::new())
    };
    if sealed.start_lsn < sealed.end_lsn {
        sealed_wals.push(crate::sealed_root::SealedWalReference {
            start_lsn: sealed.start_lsn,
            end_lsn: sealed.end_lsn,
            object: sealed.object,
        });
    }
    if let Some(branch) = &durable.branch_runtime
        && sealed_wals.len() > branch.max_sealed_wal_intervals
    {
        return Err(HawDBError::Storage(format!(
            "branch sealed WAL interval limit exceeded: {} > {}; checkpoint before sealing again",
            sealed_wals.len(),
            branch.max_sealed_wal_intervals
        )));
    }
    let root = SealedRoot {
        checkpoint_epoch: manifest.checkpoint_commit_epoch,
        commit_epoch,
        wal_replay_start_lsn: manifest.wal_replay_start_lsn,
        durable_manifest,
        checkpoint_references,
        checkpoint_bindings,
        sealed_wals,
    };
    let root_reference = root
        .object_reference()
        .map_err(HawDBError::from_storage_error)?;
    let encoded = root.encode().map_err(HawDBError::from_storage_error)?;
    objects
        .publish(root_reference, &encoded)
        .map_err(HawDBError::from_storage_error)?;
    Ok(root)
}

pub(in crate::store) fn checkpoint_artifact_relative_path<'path>(
    database_root: &Path,
    artifact: &'path Path,
) -> Result<&'path str> {
    let relative_path = artifact.strip_prefix(database_root).map_err(|_| {
        HawDBError::Storage(format!(
            "checkpoint closure artifact {} is outside the database directory",
            artifact.display()
        ))
    })?;
    relative_path.to_str().ok_or_else(|| {
        HawDBError::Storage(format!(
            "checkpoint closure artifact {} has a non-UTF-8 path",
            artifact.display()
        ))
    })
}

fn checkpoint_artifact_bindings(
    database_root: &Path,
    inputs: &[CheckpointArtifactInput],
) -> Result<Vec<CheckpointArtifactBinding>> {
    let mut bindings = Vec::with_capacity(inputs.len());
    for input in inputs {
        let relative_path = checkpoint_artifact_relative_path(database_root, &input.path)?;
        bindings.push(CheckpointArtifactBinding {
            relative_path: relative_path.to_string(),
            reference: input.reference,
        });
    }
    bindings.sort_unstable_by(|left, right| left.relative_path.cmp(&right.relative_path));
    Ok(bindings)
}

#[derive(Clone)]
pub(super) struct ReadyBranchRecord {
    project_id: branch_catalog::BranchId,
    branch: branch_catalog::BranchRecord,
}

pub(super) fn ready_branch_record(
    catalog_path: &Path,
    branch_id: branch_catalog::BranchId,
    expected_metadata_revision: u64,
) -> std::result::Result<ReadyBranchRecord, BranchAdmissionError> {
    let project_directory = catalog_path
        .parent()
        .ok_or(BranchAdmissionError::IdentityMismatch(
            "branch catalog has no project directory",
        ))?;
    let _metadata_lease = match branch_catalog::CatalogMetadataLease::acquire(project_directory) {
        Ok(lease) => lease,
        Err(error) if error.kind() == io::ErrorKind::WouldBlock => {
            return Err(BranchAdmissionError::Busy("branch catalog metadata"));
        }
        Err(error) => return Err(BranchAdmissionError::Catalog(error)),
    };
    ready_branch_record_with_metadata(
        catalog_path,
        branch_id,
        expected_metadata_revision,
        &_metadata_lease,
    )
}

/// [`ready_branch_record`] for an owner that already holds its branch and is
/// about to publish: waits for the catalog metadata lock instead of
/// reporting the project busy.
fn ready_branch_record_waiting(
    catalog_path: &Path,
    branch_id: branch_catalog::BranchId,
    expected_metadata_revision: u64,
) -> std::result::Result<ReadyBranchRecord, BranchAdmissionError> {
    let project_directory = catalog_path
        .parent()
        .ok_or(BranchAdmissionError::IdentityMismatch(
            "branch catalog has no project directory",
        ))?;
    let metadata = branch_catalog::CatalogMetadataLease::acquire_blocking(project_directory)
        .map_err(BranchAdmissionError::Catalog)?;
    ready_branch_record_with_metadata(
        catalog_path,
        branch_id,
        expected_metadata_revision,
        &metadata,
    )
}

fn validate_captured_admission_namespace(
    project: &CapturedProject,
    branch: &DatabaseDirectoryLease,
    branch_directory: &Path,
) -> std::result::Result<(), BranchAdmissionError> {
    project
        .require_original_namespace()
        .map_err(BranchAdmissionError::Recovery)?;
    if !branch
        .owns_directory(branch_directory)
        .map_err(|error| BranchAdmissionError::Recovery(error.into()))?
    {
        return Err(BranchAdmissionError::IdentityMismatch(
            "captured branch directory was replaced",
        ));
    }
    Ok(())
}

fn ready_branch_record_from_project(
    project: Option<&CapturedProject>,
    catalog_path: &Path,
    branch_id: branch_catalog::BranchId,
    expected_metadata_revision: u64,
    read_only_no_create: bool,
) -> std::result::Result<ReadyBranchRecord, BranchAdmissionError> {
    match project {
        Some(project) => {
            let catalog = if read_only_no_create {
                project.locked_catalog_read_only()
            } else {
                project.locked_catalog()
            }
            .map_err(|error| match error {
                HawDBError::BranchBusy { resource, .. } => BranchAdmissionError::Busy(resource),
                error => BranchAdmissionError::Recovery(error),
            })?;
            ready_branch_record_from_catalog(catalog, branch_id, expected_metadata_revision)
        }
        None => ready_branch_record(catalog_path, branch_id, expected_metadata_revision),
    }
}

struct BranchWalReplayInput<'a> {
    path: &'a Path,
    generation: u64,
    start_lsn: u64,
    captured_file: Option<&'a mut Option<fs::File>>,
}

fn require_captured_wal_name(file: &Option<fs::File>, path: &Path) -> Result<()> {
    if let Some(file) = file
        && !file.matches_native_path(path)?
    {
        return Err(HawDBError::StorageIntegrity(
            "captured active WAL was replaced".into(),
        ));
    }
    Ok(())
}

#[cfg(test)]
thread_local! {
    static AFTER_ACTIVE_WAL_CAPTURE: std::cell::RefCell<Option<Box<dyn FnOnce()>>> =
        const { std::cell::RefCell::new(None) };
    static AFTER_ADMISSION_BRANCH_CAPTURE: std::cell::RefCell<Option<Box<dyn FnOnce()>>> =
        const { std::cell::RefCell::new(None) };
}

fn ready_branch_record_with_metadata(
    catalog_path: &Path,
    branch_id: branch_catalog::BranchId,
    expected_metadata_revision: u64,
    _metadata: &branch_catalog::CatalogMetadataLease,
) -> std::result::Result<ReadyBranchRecord, BranchAdmissionError> {
    let catalog =
        branch_catalog::read_catalog(catalog_path).map_err(BranchAdmissionError::Catalog)?;
    ready_branch_record_from_catalog(catalog, branch_id, expected_metadata_revision)
}

fn ready_branch_record_from_catalog(
    catalog: branch_catalog::Catalog,
    branch_id: branch_catalog::BranchId,
    expected_metadata_revision: u64,
) -> std::result::Result<ReadyBranchRecord, BranchAdmissionError> {
    let branch = catalog
        .branches
        .iter()
        .find(|branch| branch.id == branch_id)
        .cloned()
        .ok_or(BranchAdmissionError::UnknownBranch)?;
    if branch.metadata_revision != expected_metadata_revision {
        return Err(BranchAdmissionError::StaleMetadataRevision {
            expected: expected_metadata_revision,
            actual: branch.metadata_revision,
        });
    }
    if branch.state != branch_catalog::BranchState::Ready {
        return Err(BranchAdmissionError::InvalidState(branch.state));
    }
    Ok(ReadyBranchRecord {
        project_id: catalog.project_id,
        branch,
    })
}

pub(super) fn validate_admission_binding(
    record: &ReadyBranchRecord,
    head: &branch_head::BranchHead,
    root: &SealedRoot,
    root_reference: ObjectReference,
) -> std::result::Result<(), BranchAdmissionError> {
    if head.project_id != *record.project_id.as_uuid().as_bytes() {
        return Err(BranchAdmissionError::IdentityMismatch(
            "catalog project UUID does not match branch head",
        ));
    }
    if head.branch_id != *record.branch.id.as_uuid().as_bytes() {
        return Err(BranchAdmissionError::IdentityMismatch(
            "catalog branch UUID does not match branch head",
        ));
    }
    if head.sealed_root != root_reference {
        return Err(BranchAdmissionError::IdentityMismatch(
            "branch head root reference does not match immutable root",
        ));
    }
    if head.physical_generation == 1 {
        if record.branch.base_root_digest != Some(*head.sealed_root.sha256.as_bytes()) {
            return Err(BranchAdmissionError::IdentityMismatch(
                "catalog root digest does not match branch head",
            ));
        }
        if record.branch.source_commit_epoch != root.commit_epoch {
            return Err(BranchAdmissionError::IdentityMismatch(
                "catalog source epoch does not match the initial sealed root",
            ));
        }
    }
    if root.commit_epoch < record.branch.source_commit_epoch {
        return Err(BranchAdmissionError::IdentityMismatch(
            "catalog source epoch does not match the sealed root",
        ));
    }
    if head.logical_commit_epoch != root.commit_epoch {
        return Err(BranchAdmissionError::IdentityMismatch(
            "branch head commit epoch differs from its sealed root",
        ));
    }
    if root.replay_end_lsn() != head.active_wal.replay_start_lsn {
        return Err(BranchAdmissionError::IdentityMismatch(
            "branch private WAL does not begin after the sealed root",
        ));
    }
    Ok(())
}

/// The sealed manifest of a read-only branch admission, validated exactly as
/// [`mount_branch_runtime`] validates it, with checkpoint artifacts mounted as
/// in-memory immutable-handle aliases. Nothing is written (#2029).
fn read_only_branch_runtime_manifest(
    objects: &ImmutableObjectStore,
    root: &SealedRoot,
    artifact_directory: &Path,
    lazy_out_of_core_mount: bool,
) -> Result<DurableManifest> {
    root.validate().map_err(HawDBError::from_storage_error)?;
    let bytes = objects
        .read(root.durable_manifest)
        .map_err(HawDBError::from_storage_error)?;
    let text = std::str::from_utf8(&bytes)
        .map_err(|_| HawDBError::StorageIntegrity("sealed durable manifest is not UTF-8".into()))?;
    let manifest = DurableManifest::decode(text)?;
    if manifest.checkpoint_commit_epoch != root.checkpoint_epoch
        || manifest.wal_replay_start_lsn != root.wal_replay_start_lsn
    {
        return Err(HawDBError::Storage(
            "sealed root differs from its checkpoint manifest recovery boundary".to_string(),
        ));
    }
    mount_checkpoint_bindings_with_directories(
        objects,
        artifact_directory,
        &root.checkpoint_bindings,
        None,
        false,
        lazy_out_of_core_mount,
    )?;
    Ok(manifest)
}

fn mount_branch_runtime(
    objects: &ImmutableObjectStore,
    root: &SealedRoot,
    runtime_directory: &Path,
    artifact_directory: &Path,
    derived_repair: bool,
    lazy_out_of_core_mount: bool,
) -> Result<()> {
    root.validate().map_err(HawDBError::from_storage_error)?;
    if runtime_directory.exists() {
        fs::remove_dir_all(runtime_directory)?;
    }
    fs::create_dir_all(runtime_directory)?;
    fs::create_dir_all(artifact_directory)?;
    // Future synchronous commits may depend on files in this directory. Make
    // its parent entry durable before exposing a writable branch runtime.
    crate::durability::sync_parent_directory(artifact_directory)?;
    let manifest_bytes = objects
        .read(root.durable_manifest)
        .map_err(HawDBError::from_storage_error)?;
    let manifest_path = runtime_directory.join(MANIFEST_FILE);
    fs::write(&manifest_path, manifest_bytes)?;
    let manifest = DurableManifest::load(&manifest_path)?;
    if manifest.checkpoint_commit_epoch != root.checkpoint_epoch
        || manifest.wal_replay_start_lsn != root.wal_replay_start_lsn
    {
        return Err(HawDBError::Storage(
            "sealed root differs from its checkpoint manifest recovery boundary".to_string(),
        ));
    }
    mount_checkpoint_bindings(
        objects,
        artifact_directory,
        &root.checkpoint_bindings,
        derived_repair.then_some(manifest),
        lazy_out_of_core_mount,
    )?;
    // The manifest names the checkpoint's original WAL generation. A seal
    // can omit that empty generation and begin at a newer private generation.
    // Mount an empty anchor, then replay each root interval with its own header.
    let sealed = crate::wal::frame::encode_binary_wal_header(
        manifest.wal_generation,
        root.wal_replay_start_lsn,
    );
    let sealed_wal_path = manifest.wal_path(runtime_directory);
    if let Some(parent) = sealed_wal_path.parent() {
        fs::create_dir_all(parent)?;
    }
    fs::write(sealed_wal_path, sealed)?;
    Ok(())
}

fn is_page_checksummed_checkpoint_artifact(relative_path: &str) -> bool {
    let name = Path::new(relative_path)
        .file_name()
        .and_then(|value| value.to_str())
        .unwrap_or(relative_path);
    (name.starts_with("relational-row-pages-") && name.ends_with(".pages.hawdb"))
        || (name.starts_with("relational-index-shadow-") && name.ends_with(".pages.hawdb"))
        || (name.starts_with("relational-overflow-") && name.ends_with(".extents.hawdb"))
}

fn mount_checkpoint_bindings(
    objects: &ImmutableObjectStore,
    destination: &Path,
    bindings: &[CheckpointArtifactBinding],
    derived_repair_generation: Option<DurableManifest>,
    lazy_out_of_core_mount: bool,
) -> Result<()> {
    mount_checkpoint_bindings_with_directories(
        objects,
        destination,
        bindings,
        derived_repair_generation,
        true,
        lazy_out_of_core_mount,
    )
}

/// Mounts checkpoint artifacts as immutable-handle aliases. Only a writable
/// mount creates missing parent directories (#2029).
fn mount_checkpoint_bindings_with_directories(
    objects: &ImmutableObjectStore,
    destination: &Path,
    bindings: &[CheckpointArtifactBinding],
    derived_repair_generation: Option<DurableManifest>,
    writable: bool,
    lazy_out_of_core_mount: bool,
) -> Result<()> {
    let project = crate::file_descriptors::ProjectFileDescriptors::registered(destination)?;
    let context = crate::file_descriptors::context_for_path(destination)?;
    for binding in bindings {
        let path = destination.join(&binding.relative_path);
        if writable && let Some(parent) = path.parent() {
            fs::create_dir_all(parent)?;
        }
        let file_binding = crate::immutable_files::ImmutableFileBinding {
            reference: binding.reference,
            object_path: objects.object_path(binding.reference),
        };
        let lazy_verify = lazy_out_of_core_mount
            && is_page_checksummed_checkpoint_artifact(&binding.relative_path);
        let mounted = match (writable, lazy_verify) {
            (true, true) => project
                .immutable_handles
                .mount_lazy(&path, file_binding, &context),
            (true, false) => project
                .immutable_handles
                .mount(&path, file_binding, &context),
            (false, true) => {
                project
                    .immutable_handles
                    .mount_lazy_read_only(&path, file_binding, &context)
            }
            (false, false) => {
                project
                    .immutable_handles
                    .mount_read_only(&path, file_binding, &context)
            }
        };
        if let Err(error) = mounted {
            let rebuildable = derived_repair_generation.is_some_and(|manifest| {
                let graph = manifest
                    .graph_generation()
                    .expect("checkpoint has graph identity");
                super::derived_repair::rebuildable_artifact_kind(&binding.relative_path, graph)
                    == Some(
                        super::derived_repair::DerivedArtifactKind::PersistentPropertyProjection,
                    )
                    || manifest
                        .canonical_adjacency_generation_artifacts
                        .is_some_and(|adjacency| {
                            super::derived_repair::rebuildable_artifact_kind(
                                &binding.relative_path,
                                adjacency.generation,
                            ) == Some(
                                super::derived_repair::DerivedArtifactKind::CanonicalAdjacency,
                            )
                        })
            });
            // Never reinterpret descriptor exhaustion or another I/O failure
            // as corrupt data. Ordinary admission bypasses no closure member.
            if !rebuildable
                || !matches!(
                    error.kind(),
                    io::ErrorKind::InvalidData | io::ErrorKind::NotFound
                )
            {
                if error.kind() == io::ErrorKind::InvalidData {
                    return Err(HawDBError::StorageIntegrity(error.to_string()));
                }
                return Err(error.into());
            }
        }
    }
    Ok(())
}

// Independent dataset copying belongs only to the legacy qualification helper;
// production branch admission above mounts immutable aliases without copying.
fn materialize_checkpoint_bindings(
    objects: &ImmutableObjectStore,
    destination: &Path,
    bindings: &[CheckpointArtifactBinding],
) -> Result<()> {
    let _project_files =
        match crate::file_descriptors::ProjectFileDescriptors::containing(destination)? {
            Some(project) => project,
            None => crate::file_descriptors::ProjectFileDescriptors::acquire(
                destination,
                crate::file_descriptors::DEFAULT_MAX_OPEN_FILES,
            )?,
        };
    let mut objects_by_reference = BTreeMap::new();
    for binding in bindings {
        let bytes = match objects_by_reference.entry(binding.reference) {
            Entry::Occupied(entry) => entry.into_mut(),
            Entry::Vacant(entry) => entry.insert(
                objects
                    .read(binding.reference)
                    .map_err(HawDBError::from_storage_error)?,
            ),
        };
        let path = destination.join(&binding.relative_path);
        if let Some(parent) = path.parent() {
            fs::create_dir_all(parent)?;
        }
        fs::write(&path, bytes)?;
        crate::file_descriptors::ProjectFileDescriptors::registered(&path)?
            .immutable_handles
            .bind(
                &path,
                crate::immutable_files::ImmutableFileBinding {
                    reference: binding.reference,
                    object_path: objects.object_path(binding.reference),
                },
            )?;
    }
    Ok(())
}

fn combine_recovery_reports(
    mut sealed_root: crate::projection::StorageRecoveryReport,
    private_wal: crate::projection::StorageRecoveryReport,
) -> crate::projection::StorageRecoveryReport {
    sealed_root.wal_present |= private_wal.wal_present;
    sealed_root.wal_generation = private_wal.wal_generation.or(sealed_root.wal_generation);
    sealed_root.wal_replay_start_lsn = private_wal
        .wal_replay_start_lsn
        .or(sealed_root.wal_replay_start_lsn);
    sealed_root.next_lsn_after_replay = private_wal
        .next_lsn_after_replay
        .or(sealed_root.next_lsn_after_replay);
    sealed_root.replayed_wal_entries = sealed_root
        .replayed_wal_entries
        .saturating_add(private_wal.replayed_wal_entries);
    sealed_root.replayed_wal_bytes = sealed_root
        .replayed_wal_bytes
        .saturating_add(private_wal.replayed_wal_bytes);
    sealed_root.torn_tail_ignored |= private_wal.torn_tail_ignored;
    sealed_root.torn_tail_repaired |= private_wal.torn_tail_repaired;
    sealed_root.wal_repair = private_wal.wal_repair.or(sealed_root.wal_repair);
    sealed_root.discarded_wal_tail_bytes = sealed_root
        .discarded_wal_tail_bytes
        .saturating_add(private_wal.discarded_wal_tail_bytes);
    sealed_root.torn_tail_reason =
        match (sealed_root.torn_tail_reason, private_wal.torn_tail_reason) {
            (Some(sealed), Some(private)) => {
                Some(format!("sealed root WAL: {sealed}; private WAL: {private}"))
            }
            (Some(reason), None) | (None, Some(reason)) => Some(reason),
            (None, None) => None,
        };
    sealed_root.recovered_commit_epoch = sealed_root
        .recovered_commit_epoch
        .max(private_wal.recovered_commit_epoch);
    sealed_root
}

fn copy_recovery_container(source: &Path, destination: &Path) -> Result<()> {
    if destination.exists() {
        fs::remove_dir_all(destination)?;
    }
    fs::create_dir_all(destination)?;
    for entry in fs::read_dir(source)? {
        let entry = entry?;
        let source_path = entry.path();
        let name = entry.file_name();
        if name.to_string_lossy().contains(".lock") {
            continue;
        }
        let destination_path = destination.join(name);
        if source_path.is_dir() {
            copy_recovery_container(&source_path, &destination_path)?;
        } else {
            fs::copy(source_path, destination_path)?;
        }
    }
    Ok(())
}

pub(crate) struct EphemeralBranchSnapshot {
    store: Option<GraphStore>,
    catalog: crate::schema::Catalog,
    _project_files: Option<crate::file_descriptors::ProjectFileDescriptors>,
    dir: PathBuf,
}

impl Drop for EphemeralBranchSnapshot {
    fn drop(&mut self) {
        // Release store file handles and descriptor domain before deleting the
        // ephemeral staging directory.
        drop(self.store.take());
        drop(self._project_files.take());
        let _ = fs::remove_dir_all(&self.dir);
    }
}

impl GraphStore {
    /// Opens a sealed root strictly read-only inside a disposable temporary
    /// staging directory with its own isolated lease and descriptor domain.
    pub(crate) fn open_sealed_root_read_only_ephemeral(
        immutable_store_root: &Path,
        base_root_digest: [u8; 32],
        expected_source_commit_epoch: u64,
        replay_config: WalReplayConfig,
    ) -> Result<EphemeralBranchSnapshot> {
        struct TempDirGuard(Option<PathBuf>);
        impl Drop for TempDirGuard {
            fn drop(&mut self) {
                if let Some(dir) = self.0.take() {
                    let _ = fs::remove_dir_all(dir);
                }
            }
        }

        // Read-only diff opens only published objects; never create object or
        // staging directories (#2029).
        let objects = ImmutableObjectStore::open_existing(
            immutable_store_root.to_path_buf(),
            crate::immutable_object::DEFAULT_MAX_OBJECT_BYTES,
        );
        let digest = hawdb_integrity::Sha256Digest::from_bytes(base_root_digest);
        let root_ref = objects.sealed_root_by_digest(digest)?.ok_or_else(|| {
            HawDBError::StorageIntegrity(
                "branch creation baseline sealed root is missing from immutable object store"
                    .to_string(),
            )
        })?;
        let root_bytes = objects
            .read(root_ref)
            .map_err(HawDBError::from_storage_error)?;
        let root = SealedRoot::decode(&root_bytes).map_err(HawDBError::from_storage_error)?;
        root.validate().map_err(HawDBError::from_storage_error)?;
        if root.sealed_wals.len() > replay_config.max_branch_sealed_wal_intervals {
            return Err(HawDBError::StorageIntegrity(format!(
                "sealed root has {} sealed WAL intervals, exceeding limit {}",
                root.sealed_wals.len(),
                replay_config.max_branch_sealed_wal_intervals
            )));
        }
        if root.commit_epoch != expected_source_commit_epoch {
            return Err(HawDBError::StorageIntegrity(format!(
                "branch creation baseline sealed root epoch {} differs from catalog source_commit_epoch {expected_source_commit_epoch}",
                root.commit_epoch
            )));
        }

        let dir = std::env::temp_dir().join(format!(
            "hawdb_branch_diff_{}_{}",
            std::process::id(),
            hawdb_core::generate_uuidv7()?
        ));
        fs::create_dir(&dir)?;
        let mut dir_guard = TempDirGuard(Some(dir.clone()));

        let project_files = crate::file_descriptors::ProjectFileDescriptors::acquire(
            &dir,
            replay_config.max_open_files,
        )?;
        let setup = (|| -> Result<(GraphStore, crate::schema::Catalog)> {
            let mut format_limits = replay_config;
            let manifest_bytes = objects
                .read(root.durable_manifest)
                .map_err(HawDBError::from_storage_error)?;
            let manifest_text = std::str::from_utf8(&manifest_bytes).map_err(|_| {
                HawDBError::StorageIntegrity("sealed durable manifest is not UTF-8".into())
            })?;
            let manifest_for_check = super::DurableManifest::decode(manifest_text)?;
            manifest_for_check.validate()?;
            super::format_admission::validate_sealed_formats(
                &objects,
                &root,
                manifest_for_check,
                &mut format_limits,
            )?;

            let runtime_directory = dir.join("runtime");
            let artifact_directory = dir.join("data");
            let branch_lease = Arc::new(
                DatabaseDirectoryLease::acquire(&dir).map_err(HawDBError::from_storage_error)?,
            );
            let lazy_out_of_core_mount =
                replay_config.residency_mode == crate::config::StorageResidencyMode::OutOfCore;
            let manifest = read_only_branch_runtime_manifest(
                &objects,
                &root,
                &artifact_directory,
                lazy_out_of_core_mount,
            )?;
            let durable = super::durable::DurableStore::open_branch_runtime_read_only(
                &runtime_directory,
                &artifact_directory,
                immutable_store_root,
                DurabilityPolicy::SyncOnCheckpoint,
                replay_config,
                false,
                super::durable::ReadOnlyBranchMount {
                    manifest,
                    branch_lease,
                },
            )?;
            let mut catalog = crate::schema::Catalog::default();
            let started = std::time::Instant::now();
            let (mut store, _) = GraphStore::finish_open_with_replay(
                durable,
                &mut catalog,
                replay_config,
                super::elapsed_micros(started),
                |store, catalog, replay_config| {
                    let durable = store.durable.as_ref().expect("opened durable store");
                    let mut source = RelationalRecoverySourceBuilder::new(
                        durable.wal_generation,
                        durable.wal_replay_start_lsn,
                    );
                    store.storage_recovery_report =
                        store.replay_virtual_empty_wal_anchor(replay_config)?;
                    store.replay_sealed_wals(
                        catalog,
                        &root,
                        &objects,
                        &runtime_directory,
                        replay_config,
                        &mut source,
                    )?;
                    store.finish_wal_recovery(
                        source,
                        store.storage_recovery_report.replayed_wal_entries,
                    )?;
                    Ok(std::mem::take(&mut store.storage_recovery_report))
                },
            )?;
            store.activate_out_of_core_relational_rows()?;
            if store.commit_epoch() != expected_source_commit_epoch {
                return Err(HawDBError::StorageIntegrity(format!(
                    "replayed baseline epoch {} differs from catalog source_commit_epoch {expected_source_commit_epoch}",
                    store.commit_epoch()
                )));
            }
            Ok((store, catalog))
        })();

        match setup {
            Ok((store, catalog)) => {
                let dir = dir_guard.0.take().expect("staging dir guard armed");
                Ok(EphemeralBranchSnapshot {
                    store: Some(store),
                    catalog,
                    _project_files: Some(project_files),
                    dir,
                })
            }
            Err(error) => {
                drop(project_files);
                drop(dir_guard);
                Err(error)
            }
        }
    }
}

/// Filesystem and branch identity context for computing `system.branch_changes`
/// against either a live durable store or a pinned MVCC read snapshot.
pub struct BranchChangesContext<'a> {
    pub catalog_path: &'a Path,
    pub immutable_store_root: &'a Path,
    pub active_branch_id: branch_catalog::BranchId,
    pub replay_config: WalReplayConfig,
}

impl GraphStore {
    /// Computes read-only net deltas between a branch head and its fork
    /// baseline sealed root using explicit branch metadata context (required
    /// for pinned MVCC read transactions whose snapshot store has no durable
    /// binding). Refuses bootstrap `main` (`parent_id == None`).
    pub fn branch_changes_with_context(
        &self,
        head_catalog: &crate::schema::Catalog,
        context: BranchChangesContext<'_>,
        target_branch_id: Option<branch_catalog::BranchId>,
        limits: crate::branch_changes::BranchChangesLimits,
        task: Option<&hawdb_core::RuntimeTaskContext>,
    ) -> Result<Vec<crate::branch_changes::BranchChangeRow>> {
        let catalog = branch_catalog::read_catalog(context.catalog_path)
            .map_err(HawDBError::from_storage_error)?;
        let active_id = context.active_branch_id;
        let desired_id = target_branch_id.unwrap_or(active_id);
        let record = catalog
            .branches
            .iter()
            .find(|branch| branch.id == desired_id)
            .ok_or_else(|| HawDBError::Semantic("branch does not exist".to_string()))?;
        if record.state != branch_catalog::BranchState::Ready {
            return Err(HawDBError::Semantic("branch is not ready".to_string()));
        }
        let Some(parent_id) = record.parent_id else {
            return Err(HawDBError::Semantic(
                "system.branch_changes is not supported on main (parent_branch_id is NULL)"
                    .to_string(),
            ));
        };
        let base_root_digest = record.base_root_digest.ok_or_else(|| {
            HawDBError::StorageIntegrity(
                "branch creation baseline digest is missing from catalog".to_string(),
            )
        })?;
        let mut replay_config = context.replay_config;
        replay_config.recovery_mode = RecoveryMode::Strict;
        let base_snapshot = Self::open_sealed_root_read_only_ephemeral(
            context.immutable_store_root,
            base_root_digest,
            record.source_commit_epoch,
            replay_config,
        )?;
        let base_store = base_snapshot
            .store
            .as_ref()
            .expect("ephemeral snapshot owns store");

        let external_head = if desired_id != active_id {
            let branches_dir = context
                .catalog_path
                .parent()
                .ok_or_else(|| HawDBError::StorageIntegrity("catalog has no directory".into()))?;
            let head_path = branches_dir
                .join(record.id.as_uuid().to_string())
                .join("branch.head");
            Some(
                Self::admit_read_only_branch_from_head(BranchAdmissionRequest {
                    catalog_path: context.catalog_path,
                    branch_id: record.id,
                    expected_metadata_revision: record.metadata_revision,
                    head_path: &head_path,
                    immutable_store_root: context.immutable_store_root,
                    durability: DurabilityPolicy::SyncOnCheckpoint,
                    replay_config,
                })
                .map_err(|error| match error {
                    BranchAdmissionError::Busy(resource) => HawDBError::branch_busy(resource),
                    BranchAdmissionError::Lease(DatabaseDirectoryLeaseError::AlreadyOpen) => {
                        HawDBError::branch_busy("target branch")
                    }
                    BranchAdmissionError::Recovery(error) => error,
                    other => HawDBError::from_storage_error(other),
                })?,
            )
        } else {
            None
        };

        let (active_head_catalog, active_head_store) = match external_head.as_ref() {
            Some(admitted) => (admitted.catalog(), admitted.store()),
            None => (head_catalog, self),
        };
        let header = crate::branch_changes::BranchChangeHeader {
            branch_id: record.id.as_uuid(),
            branch_name: record.name.as_str().to_string(),
            parent_branch_id: Some(parent_id.as_uuid()),
            source_revision: Some(record.source_commit_epoch),
            head_revision: active_head_store.commit_epoch(),
        };
        crate::branch_changes::diff_stores(
            &header,
            &base_snapshot.catalog,
            base_store,
            active_head_catalog,
            active_head_store,
            limits,
            task,
        )
    }

    /// Computes read-only net deltas between a branch head and its fork
    /// baseline sealed root. Refuses bootstrap `main` (`parent_id == None`).
    pub fn branch_changes(
        &self,
        head_catalog: &crate::schema::Catalog,
        target_branch_id: Option<branch_catalog::BranchId>,
        limits: crate::branch_changes::BranchChangesLimits,
        task: Option<&hawdb_core::RuntimeTaskContext>,
    ) -> Result<Vec<crate::branch_changes::BranchChangeRow>> {
        let binding = self
            .durable
            .as_ref()
            .and_then(|durable| durable.branch_runtime.as_ref())
            .ok_or_else(|| {
                HawDBError::Execution(
                    "system.branch_changes requires a durable branched database".to_string(),
                )
            })?;
        let active_branch_id =
            branch_catalog::BranchId::new(hawdb_core::Uuid::from_bytes(binding.head.branch_id))
                .map_err(HawDBError::from_storage_error)?;
        self.branch_changes_with_context(
            head_catalog,
            BranchChangesContext {
                catalog_path: binding.catalog_path(),
                immutable_store_root: binding.immutable_store_root(),
                active_branch_id,
                replay_config: WalReplayConfig {
                    recovery_mode: RecoveryMode::Strict,
                    max_branch_sealed_wal_intervals: binding.max_sealed_wal_intervals,
                    residency_mode: self.residency_mode,
                    ..WalReplayConfig::default()
                },
            },
            target_branch_id,
            limits,
            task,
        )
    }
}

#[cfg(test)]
#[path = "immutable_root/tests.rs"]
pub(super) mod tests;
