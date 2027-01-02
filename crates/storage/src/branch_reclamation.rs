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

//! Reader-safe maintenance for a live branch project's immutable storage.

use crate::branch_catalog::{self, BranchReclamationPath};
use crate::branch_head::BranchHead;
use crate::error::{HawDBError, Result};
use crate::immutable_object::{ImmutableObjectError, ImmutableObjectStore, ObjectSweepBudget};
use crate::ownership::DatabaseDirectoryLease;
use std::io;
use std::path::Path;
use std::time::Instant;

/// Per-pass work budget for one reclamation pass (#1736).
///
/// Liveness is always computed from every retained root; these limits only
/// bound how much unreachable data one pass handles: at most `max_objects`
/// objects removed and at most `max_bytes` of them re-hashed before removal
/// (objects this process published, with an unchanged inode, are not
/// re-hashed). A larger namespace is swept partially and the remainder is
/// reported as pending for the next pass, instead of refusing the whole pass;
/// callers check `pending_*` and `retry_required` rather than treating `Ok`
/// as "everything swept". An explicit pass also re-hashes
/// up to `max_bytes` of reachable objects as an integrity check; beyond that
/// reachable objects are checked for presence and exact length.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct BranchReclamationLimits {
    pub max_objects: usize,
    pub max_bytes: u64,
    /// Historical quarantine verification has a separate budget from the
    /// current object namespace and runs outside publication serialization.
    pub evidence_limits: crate::branch_abandonment::BranchAbandonmentLimits,
}

impl Default for BranchReclamationLimits {
    fn default() -> Self {
        Self {
            max_objects: 100_000,
            max_bytes: 1024 * 1024 * 1024,
            evidence_limits: Default::default(),
        }
    }
}

impl BranchReclamationLimits {
    pub(crate) fn validate(self) -> Result<()> {
        if self.max_objects == 0
            || self.max_bytes == 0
            || self.evidence_limits.max_files == 0
            || self.evidence_limits.max_bytes == 0
        {
            return Err(HawDBError::Semantic(
                "branch reclamation limits must be positive".into(),
            ));
        }
        Ok(())
    }
}

/// Automatic reclamation is concurrency-controlled; one job has no byte ceiling.
pub const AUTOMATIC_RECLAMATION_MAX_BYTES: u64 = u64::MAX;
/// Automatic reclamation finishes the complete inventory in one logical job.
pub const AUTOMATIC_RECLAMATION_MAX_OBJECTS: usize = usize::MAX;

/// One cooperative reclamation dispatch. Yield retains the same logical job;
/// it is not a resource refusal or an overall work-size limit.
#[doc(hidden)]
#[derive(Debug)]
pub enum ReclamationStep<T> {
    Yield,
    Complete(T),
}

impl BranchReclamationLimits {
    /// Uncapped automatic post-checkpoint sweeps, controlled by concurrency.
    pub fn automatic() -> Self {
        Self {
            max_objects: AUTOMATIC_RECLAMATION_MAX_OBJECTS,
            max_bytes: AUTOMATIC_RECLAMATION_MAX_BYTES,
            evidence_limits: Default::default(),
        }
    }
}

/// Evidence from one reclamation pass, or a conservative deferral. A deferral
/// performs no sweep and does not claim to have inventoried the object store.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct BranchReclamationReport {
    pub retained_objects: u64,
    pub reclaimed_objects: u64,
    pub reclaimed_bytes: u64,
    pub reclaimed_branch_directories: u64,
    pub reclaimed_staging_files: u64,
    pub deferred_for_active_leases: bool,
    pub metadata_lock_micros: u64,
    /// Unreachable objects left for a later pass: beyond this pass's budget,
    /// still being read, or whose removal failed.
    pub pending_objects: u64,
    pub pending_bytes: u64,
    /// A removal or durability barrier failed; retry the pass.
    pub retry_required: bool,
    /// Objects and bytes in the immutable namespace after this pass
    /// (staging excluded). Zero for a deferral.
    pub object_store_objects: u64,
    pub object_store_bytes: u64,
    /// Unreachable objects an automatic pass retained instead of removing:
    /// corrupt ones without quarantine evidence, and quarantined sources
    /// whose archive it could not verify. Not retryable by another pass.
    pub skipped_corrupt_objects: u64,
    pub skipped_quarantine_objects: u64,
    pub skipped_bytes: u64,
    /// The first corrupt unreachable object retained (kind and digest).
    pub corrupt_object: Option<crate::immutable_object::ObjectReference>,
    /// An automatic pass found an object reachable from this retained root
    /// missing, truncated or not decodable: live data is damaged. Nothing was
    /// removed and the namespace was not measured.
    pub damaged_live_root: Option<crate::immutable_object::ObjectReference>,
    /// Legacy root-layout files adopted by `main`'s bootstrap that are still
    /// linked at the project root and, on their own, keep `main`'s bootstrap
    /// sealed root (one full copy of the adopted generation) retained after
    /// `main`'s head moved on (#2162, #2170). Zero when no such file remains,
    /// when something else retains the root (`main` still selects it, or a
    /// child forked from it), and for a deferral. A writable open retries
    /// unlinking them; see `LegacyBootstrapRetirementReport`.
    pub legacy_bootstrap_files_pending: u64,
}

impl BranchReclamationReport {
    pub(crate) fn deferred() -> Self {
        Self {
            deferred_for_active_leases: true,
            ..Self::default()
        }
    }
}

/// Who started a pass. Explicit host calls wait for the catalog metadata
/// lock and re-hash reachable objects within budget. Automatic passes after
/// checkpoint publication yield on publication contention. Automatic jobs
/// authenticate closure metadata and check payload presence; total memory and
/// I/O are unbounded, with concurrency controlled by the project GC lease.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ReclamationTrigger {
    Explicit,
    Automatic,
}

/// Test faults for the immutable-object sweep (#1736). Each fires once.
#[doc(hidden)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ObjectReclamationFailpoint {
    /// Listing the object namespace fails before anything is removed.
    Listing,
    /// The barrier that makes every retained head and the catalog durable
    /// before the first removal fails.
    DirectorySyncBeforeRemoval,
    /// One object removal fails.
    Remove,
    /// Synchronizing an object directory after its removals fails.
    DirectorySyncAfterRemoval,
}

#[cfg(any(test, feature = "test-support"))]
thread_local! {
    static OBJECT_RECLAMATION_FAILPOINT: std::cell::Cell<Option<ObjectReclamationFailpoint>> =
        const { std::cell::Cell::new(None) };
}

/// Arms one immutable-object sweep fault on this thread.
#[cfg(any(test, feature = "test-support"))]
#[doc(hidden)]
pub fn set_object_reclamation_failpoint(failpoint: Option<ObjectReclamationFailpoint>) {
    OBJECT_RECLAMATION_FAILPOINT.with(|slot| slot.set(failpoint));
}

pub(crate) fn object_reclamation_failpoint(point: ObjectReclamationFailpoint) -> io::Result<()> {
    #[cfg(any(test, feature = "test-support"))]
    if OBJECT_RECLAMATION_FAILPOINT.with(|slot| {
        let fire = slot.get() == Some(point);
        if fire {
            slot.set(None);
        }
        fire
    }) {
        return Err(io::Error::other(format!(
            "injected immutable object reclamation failure: {point:?}"
        )));
    }
    let _ = point;
    Ok(())
}

#[derive(Clone, Copy)]
pub(crate) struct BlockReclamationWork<'a> {
    progress: &'a std::sync::Mutex<crate::immutable_object::BlockMarkProgress>,
    work: Option<&'a crate::background::CheckpointWorkContext>,
    job_id: u64,
    should_yield: Option<&'a dyn Fn() -> bool>,
    yield_on_contention: bool,
}

impl<'a> BlockReclamationWork<'a> {
    pub(crate) fn new(
        progress: &'a std::sync::Mutex<crate::immutable_object::BlockMarkProgress>,
        work: Option<&'a crate::background::CheckpointWorkContext>,
    ) -> Self {
        Self {
            progress,
            work,
            job_id: 0,
            should_yield: None,
            yield_on_contention: false,
        }
    }

    pub(crate) fn cooperative(
        mut self,
        job_id: u64,
        should_yield: &'a dyn Fn() -> bool,
        yield_on_contention: bool,
    ) -> Self {
        self.job_id = job_id;
        self.should_yield = Some(should_yield);
        self.yield_on_contention = yield_on_contention;
        self
    }
}

struct ReclamationAttempt<'a> {
    work: BlockReclamationWork<'a>,
    yielded: bool,
}

impl Drop for ReclamationAttempt<'_> {
    fn drop(&mut self) {
        if !self.yielded {
            self.work
                .progress
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .clear_job(self.work.job_id);
        }
    }
}

pub(crate) fn reclaim_owned_project(
    catalog_path: &Path,
    object_root: &Path,
    owner: &DatabaseDirectoryLease,
    head: &BranchHead,
    limits: BranchReclamationLimits,
    trigger: ReclamationTrigger,
    block_work: BlockReclamationWork<'_>,
) -> Result<BranchReclamationReport> {
    let _attempt = ReclamationAttempt {
        work: block_work,
        yielded: false,
    };
    match reclaim_owned_project_inner(
        catalog_path,
        object_root,
        owner,
        head,
        limits,
        trigger,
        block_work,
    )? {
        ReclamationStep::Complete(report) => Ok(report),
        ReclamationStep::Yield => Err(HawDBError::StorageIntegrity(
            "synchronous reclamation yielded unexpectedly".into(),
        )),
    }
}

pub(crate) fn reclaim_owned_project_step(
    catalog_path: &Path,
    object_root: &Path,
    owner: &DatabaseDirectoryLease,
    head: &BranchHead,
    limits: BranchReclamationLimits,
    block_work: BlockReclamationWork<'_>,
) -> Result<ReclamationStep<BranchReclamationReport>> {
    let mut attempt = ReclamationAttempt {
        work: block_work,
        yielded: false,
    };
    let result = reclaim_owned_project_inner(
        catalog_path,
        object_root,
        owner,
        head,
        limits,
        ReclamationTrigger::Automatic,
        block_work,
    );
    attempt.yielded = matches!(result, Ok(ReclamationStep::Yield));
    result
}

fn reclaim_owned_project_inner(
    catalog_path: &Path,
    object_root: &Path,
    owner: &DatabaseDirectoryLease,
    head: &BranchHead,
    limits: BranchReclamationLimits,
    trigger: ReclamationTrigger,
    block_work: BlockReclamationWork<'_>,
) -> Result<ReclamationStep<BranchReclamationReport>> {
    let directory = catalog_path.parent().ok_or_else(|| {
        HawDBError::StorageIntegrity("branch catalog has no project directory".into())
    })?;
    // Each dispatch validates the complete current root inventory under the
    // publication barrier. The barrier is released before cooperative Yield;
    // a changed root snapshot restarts marking before any further unlink.
    let crate::branch_abandonment::ReclamationSnapshot {
        catalog,
        proofs,
        metadata: _metadata,
    } = match trigger {
        ReclamationTrigger::Explicit => {
            crate::branch_abandonment::prepare_reclamation(catalog_path, limits.evidence_limits)?
        }
        ReclamationTrigger::Automatic if block_work.should_yield.is_some() => {
            let Some(snapshot) = crate::branch_abandonment::poll_prepare_reclamation(
                catalog_path,
                limits.evidence_limits,
            )?
            else {
                return Ok(if block_work.yield_on_contention {
                    ReclamationStep::Yield
                } else {
                    ReclamationStep::Complete(BranchReclamationReport::deferred())
                });
            };
            snapshot
        }
        ReclamationTrigger::Automatic => crate::branch_abandonment::try_prepare_reclamation(
            catalog_path,
            limits.evidence_limits,
        )?,
    };
    if !block_work
        .progress
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .claim_job(directory, block_work.job_id)
        .map_err(HawDBError::from_storage_error)?
    {
        return Ok(ReclamationStep::Complete(
            BranchReclamationReport::deferred(),
        ));
    }
    let started = Instant::now();
    if !catalog.branches.iter().any(|record| {
        *record.id.as_uuid().as_bytes() == head.branch_id
            && record.state == branch_catalog::BranchState::Ready
    }) {
        return Err(HawDBError::StorageIntegrity(
            "reclamation owner is no longer a ready catalog branch".into(),
        ));
    }
    let paths: Vec<_> = catalog
        .branches
        .iter()
        .map(|record| {
            let directory = directory.join(record.id.as_uuid().to_string());
            BranchReclamationPath {
                id: record.id,
                head_path: directory.join("branch.head"),
                directory,
            }
        })
        .collect();
    let registered = branch_catalog::reclamation_entries_with_pins(
        &catalog,
        &paths,
        (owner, head),
        limits.max_objects,
        &_metadata,
    )
    .map_err(HawDBError::from)?;
    let branches = registered.branches;
    let mut report = if branches.iter().any(|branch| branch.active_lease) {
        // A head cannot describe unpublished candidates or old reader pins of
        // an unregistered active owner, so its whole namespace is retained.
        BranchReclamationReport::deferred()
    } else {
        let mut store =
            ImmutableObjectStore::open(object_root).map_err(HawDBError::from_storage_error)?;
        let mut retained_roots = Vec::new();
        let mut legacy_bootstrap_files_pending = 0;
        let project_root = directory.parent().ok_or_else(|| {
            HawDBError::StorageIntegrity("branch directory has no project root".into())
        })?;
        for (record, entry) in catalog
            .branches
            .iter()
            .zip(&branches)
            .filter(|(record, _)| record.state != branch_catalog::BranchState::Deleted)
        {
            let Some(digest) = record.base_root_digest else {
                continue;
            };
            // Main's own creation baseline is its bootstrap root. It is only
            // compared against main's head at physical generation 1; once
            // that head moved on, children forked from it retain it through
            // their own records, and otherwise it is released after the
            // legacy root files it adopted are gone (#2162).
            if record.parent_id.is_none()
                && entry
                    .sealed_root
                    .is_some_and(|head| *head.sha256.as_bytes() != digest)
            {
                if catalog.branches.iter().any(|child| {
                    child.parent_id.is_some()
                        && child.state != branch_catalog::BranchState::Deleted
                        && child.base_root_digest == Some(digest)
                }) {
                    continue;
                }
                match crate::legacy_bootstrap::main_base_root_retention(
                    project_root,
                    &store,
                    digest,
                )? {
                    crate::legacy_bootstrap::MainBaseRootRetention::Released => continue,
                    crate::legacy_bootstrap::MainBaseRootRetention::LegacyFiles(files) => {
                        legacy_bootstrap_files_pending = files;
                    }
                    crate::legacy_bootstrap::MainBaseRootRetention::Unreadable => {}
                }
            }
            let root =
                store.sealed_root_by_digest(hawdb_integrity::Sha256Digest::from_bytes(digest))?;
            let Some(root) = root else {
                let cause = HawDBError::StorageIntegrity(
                    "catalog creation baseline is missing from the immutable inventory".into(),
                );
                return Err(
                    if record.state == branch_catalog::BranchState::Creating
                        && record.create_outcome == branch_catalog::CreateOutcome::Pending
                    {
                        HawDBError::BranchReclamationBlocked {
                            branch_id: record.id.as_uuid(),
                            catalog_revision: catalog.revision,
                            metadata_revision: record.metadata_revision,
                            cause: Box::new(cause),
                        }
                    } else {
                        cause
                    },
                );
            };
            retained_roots.push(root);
        }
        retained_roots.extend(registered.roots);
        for branch in &branches {
            if !matches!(branch.state, branch_catalog::BranchState::Deleted) {
                retained_roots.push(branch.sealed_root.ok_or_else(|| {
                    HawDBError::StorageIntegrity(
                        "live or recovery-pending branch has no sealed root".into(),
                    )
                })?);
            }
        }
        // Every head read above, and the catalog naming every base root, must
        // be durable before anything they superseded is removed: a head
        // adopted after a crash may still have an unsynchronized rename.
        let mut barrier = || -> io::Result<()> {
            object_reclamation_failpoint(ObjectReclamationFailpoint::DirectorySyncBeforeRemoval)?;
            for branch in &branches {
                if !matches!(branch.state, branch_catalog::BranchState::Deleted) {
                    crate::durability::sync_directory(&branch.directory)?;
                }
            }
            crate::durability::sync_directory(directory)
        };
        let budget = ObjectSweepBudget {
            max_objects: limits.max_objects,
            max_bytes: limits.max_bytes,
            max_verified_reachable_bytes: match trigger {
                ReclamationTrigger::Explicit => limits.max_bytes,
                ReclamationTrigger::Automatic => 0,
            },
            max_closure_metadata_bytes: u64::MAX,
            skip_unverifiable: trigger == ReclamationTrigger::Automatic,
        };
        let mut progress = block_work.progress.lock().map_err(|_| {
            HawDBError::StorageIntegrity("block mark progress mutex poisoned".into())
        })?;
        let mut progress = progress.scoped_work(block_work.work.cloned().unwrap_or_default());
        let result = if trigger == ReclamationTrigger::Automatic {
            loop {
                match store.automatic_sweep_step(
                    &retained_roots,
                    &proofs,
                    &mut progress,
                    &mut barrier,
                ) {
                    Ok(crate::immutable_object::AutomaticSweepStep::Pending) => {
                        if block_work.should_yield.is_some_and(|probe| probe()) {
                            return Ok(ReclamationStep::Yield);
                        }
                    }
                    Ok(crate::immutable_object::AutomaticSweepStep::Complete(report)) => {
                        break Ok(report)
                    }
                    Err(error) => break Err(error),
                }
            }
        } else {
            store.sweep_unreachable_bounded(&retained_roots, &proofs, budget, &mut barrier, None)
        };
        let swept = match result {
            Ok(swept) => swept,
            Err(error) => {
                let damaged_root = match &error {
                    ImmutableObjectError::ReclamationRoot { root, source }
                        if live_object_damage(source) =>
                    {
                        Some(*root)
                    }
                    _ => None,
                };
                let error = HawDBError::from(branch_catalog::reclamation_object_error(
                    &catalog, &branches, error,
                ));
                // A pending create's missing baseline keeps its typed
                // refusal; any other damaged live closure is reported.
                match damaged_root {
                    Some(root)
                        if trigger == ReclamationTrigger::Automatic
                            && !matches!(error, HawDBError::BranchReclamationBlocked { .. }) =>
                    {
                        let mut report = BranchReclamationReport {
                            retry_required: true,
                            damaged_live_root: Some(root),
                            legacy_bootstrap_files_pending,
                            ..BranchReclamationReport::default()
                        };
                        report.metadata_lock_micros =
                            u64::try_from(started.elapsed().as_micros()).unwrap_or(u64::MAX);
                        return Ok(ReclamationStep::Complete(report));
                    }
                    _ => return Err(error),
                }
            }
        };
        // Retiring a deleted branch directory inspects its quarantined
        // private remnants, which only explicit reclamation verifies.
        let reclaimed_branch_directories =
            if swept.retry_required || trigger == ReclamationTrigger::Automatic {
                0
            } else {
                store
                    .reclaim_deleted_branch_directories(&branches)
                    .map_err(HawDBError::from_storage_error)?
            };
        BranchReclamationReport {
            retained_objects: swept.retained_objects,
            reclaimed_objects: swept.reclaimed_objects,
            reclaimed_bytes: swept
                .reclaimed_bytes
                .saturating_add(swept.reclaimed_staging_bytes),
            reclaimed_branch_directories,
            reclaimed_staging_files: swept.reclaimed_staging_files,
            deferred_for_active_leases: false,
            metadata_lock_micros: 0,
            pending_objects: swept.pending_objects,
            pending_bytes: swept.pending_bytes,
            retry_required: swept.retry_required,
            object_store_objects: swept.store_objects,
            object_store_bytes: swept.store_bytes,
            skipped_corrupt_objects: swept.skipped_corrupt_objects,
            skipped_quarantine_objects: swept.skipped_quarantine_objects,
            skipped_bytes: swept.skipped_bytes,
            corrupt_object: swept.corrupt_object,
            damaged_live_root: None,
            legacy_bootstrap_files_pending,
        }
    };
    report.metadata_lock_micros = u64::try_from(started.elapsed().as_micros()).unwrap_or(u64::MAX);
    Ok(ReclamationStep::Complete(report))
}

/// Whether a mark failure means a retained closure is damaged on disk, as
/// opposed to an I/O failure that a later pass may not see.
fn live_object_damage(error: &ImmutableObjectError) -> bool {
    match error {
        ImmutableObjectError::ExistingObjectCorrupt { .. }
        | ImmutableObjectError::ReferenceMismatch
        | ImmutableObjectError::InvalidSealedRoot { .. } => true,
        ImmutableObjectError::Io { source, .. } => source.kind() == io::ErrorKind::NotFound,
        _ => false,
    }
}
