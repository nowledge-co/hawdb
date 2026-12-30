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

//! Reader-safe physical-generation retention and retryable reclamation.
//!
//! Two directories hold reclaimable generations. The durable data root holds
//! checkpoint artifacts and the data-root WAL of every generation. An admitted
//! branch also owns private WAL files beside its `branch.head`
//! (`branches/<id>/wal.<generation>.hawdb`); the durable head selects exactly
//! one of them. Both are swept by the same post-publication pass and report
//! failures through the same retryable debt receipt.

#[path = "reclamation/cooperative.rs"]
mod cooperative;
pub(in crate::store) use cooperative::GenerationReclamationCursor;

use super::{DurableStore, GenerationReclamationDebt, ObjectReclamationDebt};
use crate::artifact_files::parse_generation_file;
use crate::error::{HawDBError, Result};
use crate::file_io as fs;
use crate::store::{
    parse_append_segment_generation_file, parse_relational_overflow_extent_generation_file,
    parse_relational_row_page_artifact_generation_file,
    parse_relational_row_page_dir_blocks_generation_file, read_branch_head_for_wal_sweep,
    remove_generation_reclamation_candidate, storage_generation_for_file,
    sync_branch_directory_for_wal_sweep, sync_parent_dir,
};
use hawdb_storage::append_table::{
    append_generation_manifest_file, AppendGenerationManifest, AppendPublicationConfig,
};
use hawdb_storage::ownership::DatabaseDirectoryLease;
use std::collections::BTreeSet;

fn object_debt_from_report(
    report: &crate::branch_reclamation::BranchReclamationReport,
    previous: ObjectReclamationDebt,
) -> ObjectReclamationDebt {
    if let Some(root) = report.damaged_live_root {
        // Nothing was inventoried; keep the last measurement.
        return ObjectReclamationDebt {
            retry_required: true,
            damaged_live_root: Some(root),
            ..previous
        };
    }
    if report.deferred_for_active_leases {
        // Nothing was inventoried; keep the last measurement.
        return ObjectReclamationDebt {
            retry_required: true,
            ..previous
        };
    }
    ObjectReclamationDebt {
        retry_required: report.retry_required || report.pending_objects > 0,
        pending_objects: report.pending_objects,
        pending_bytes: report.pending_bytes,
        store_objects: report.object_store_objects,
        store_bytes: report.object_store_bytes,
        skipped_objects: report
            .skipped_corrupt_objects
            .saturating_add(report.skipped_quarantine_objects),
        skipped_bytes: report.skipped_bytes,
        corrupt_object: report.corrupt_object,
        quarantine_unverified: report.skipped_quarantine_objects > 0,
        damaged_live_root: None,
    }
}

fn discover_previous_checkpoint_generation_from_names<I>(
    current_generation: u64,
    names: I,
) -> std::io::Result<u64>
where
    I: IntoIterator<Item = std::io::Result<std::ffi::OsString>>,
{
    let mut previous = 0u64;
    for name in names {
        let name = name?;
        let Some(name) = name.to_str() else {
            continue;
        };
        if let Some(generation) = parse_generation_file(name, "checkpoint.")
            && generation < current_generation
        {
            previous = previous.max(generation);
        }
    }
    Ok(previous)
}

impl DurableStore {
    fn discover_previous_checkpoint_generation(&self) -> std::io::Result<u64> {
        let entries = fs::read_dir(&self.root_path)?;
        discover_previous_checkpoint_generation_from_names(
            self.checkpoint_epoch,
            entries.map(|entry| entry.map(|entry| entry.file_name())),
        )
    }

    pub(in crate::store) fn obsolete_generation_bytes(
        &self,
        oldest_reader_commit_epoch: Option<u64>,
    ) -> u64 {
        if oldest_reader_commit_epoch.is_none() {
            return 0;
        }
        let retain_from = if self.checkpoint_generation_retention.retains_previous() {
            self.checkpoint_epoch.saturating_sub(1)
        } else {
            self.checkpoint_epoch
        };
        let previous_graph = self
            .checkpoint_generation_retention
            .retains_previous()
            .then_some(self.previous_graph_generation)
            .flatten();
        let previous_adjacency = self
            .checkpoint_generation_retention
            .retains_previous()
            .then_some(self.previous_adjacency_generation)
            .flatten();
        let previous_property_projection = self
            .checkpoint_generation_retention
            .retains_previous()
            .then_some(self.previous_property_projection_generation)
            .flatten();
        let retain_unknown_previous_graph = self.checkpoint_generation_retention.retains_previous()
            && self.checkpoint_epoch > 1
            && self.previous_graph_generation.is_none();
        let retain_unknown_previous_adjacency =
            self.checkpoint_generation_retention.retains_previous()
                && self.checkpoint_epoch > 1
                && self.previous_adjacency_generation.is_none();
        let retain_unknown_previous_property_projection =
            self.checkpoint_generation_retention.retains_previous()
                && self.checkpoint_epoch > 1
                && self.previous_property_projection_generation.is_none();
        fs::read_dir(&self.root_path)
            .into_iter()
            .flatten()
            .filter_map(std::result::Result::ok)
            .filter_map(|entry| {
                let name = entry.file_name();
                let name = name.to_str()?;
                let generation = storage_generation_for_file(name)?;
                let retained_graph = if let Some(adjacency) =
                    crate::artifact_files::parse_adjacency_generation_file(name)
                {
                    adjacency == self.adjacency_generation()
                        || Some(adjacency) == previous_adjacency
                        || (retain_unknown_previous_adjacency && adjacency <= retain_from)
                } else if let Some(projection) =
                    crate::artifact_files::parse_property_projection_generation_file(name)
                {
                    projection == self.property_projection_generation()
                        || Some(projection) == previous_property_projection
                        || (retain_unknown_previous_property_projection
                            && projection <= retain_from)
                } else {
                    crate::artifact_files::parse_graph_generation_file(name).is_some_and(|graph| {
                        graph == self.graph_generation()
                            || Some(graph) == previous_graph
                            || (retain_unknown_previous_graph && graph <= retain_from)
                    })
                };
                (generation < retain_from && !retained_graph)
                    .then(|| entry.metadata().ok().map(|metadata| metadata.len()))
                    .flatten()
            })
            .fold(0u64, u64::saturating_add)
    }

    /// Post-publication maintenance: data-root generations, superseded
    /// branch WALs and, given the branch owner lease, unreachable project
    /// immutable objects (#1736). Never changes the publication outcome.
    pub(in crate::store) fn reclaim_old_generations(
        &mut self,
        current_generation: u64,
        previous_checkpoint_generation: u64,
        pinned_reader_generations: Option<&crate::read_view::PhysicalGenerationPins>,
        owner: Option<&DatabaseDirectoryLease>,
        work: Option<&crate::background::CheckpointWorkContext>,
    ) {
        let (mut debt, _reclaimed_bytes) = self.try_reclaim_old_generations(
            current_generation,
            previous_checkpoint_generation,
            pinned_reader_generations,
        );
        debt.objects = match owner {
            Some(owner) => self.try_reclaim_unreachable_objects_timed(owner, work).0,
            None => self.generation_reclamation_debt().objects,
        };
        // Filesystem work stays outside this lock. Publish the complete debt
        // receipt atomically to all views of this admitted runtime.
        *self
            .generation_reclamation_debt
            .lock()
            .unwrap_or_else(|error| error.into_inner()) = debt;
    }

    /// Retries obsolete data-root generation and superseded branch-WAL
    /// reclamation without performing any checkpoint or WAL allocation.
    /// Returns the total bytes unlinked by this pass.
    pub(in crate::store) fn reclaim_old_generations_zero_wal(
        &mut self,
        pinned_reader_generations: Option<&crate::read_view::PhysicalGenerationPins>,
    ) -> u64 {
        if self.read_only || self.checkpoint_epoch == 0 {
            return 0;
        }
        let previous_checkpoint_generation =
            if self.checkpoint_generation_retention.retains_previous() {
                let Ok(_descriptor_operation) = self.file_descriptor_context().internal_operation()
                else {
                    self.generation_reclamation_debt
                        .lock()
                        .unwrap_or_else(|error| error.into_inner())
                        .retry_required = true;
                    return 0;
                };
                match self.discover_previous_checkpoint_generation() {
                    Ok(previous) => previous,
                    Err(_) => {
                        // Fail closed: an unreadable directory or entry error must
                        // never be flattened into "no predecessor", which would
                        // allow unlinking the retained rollback checkpoint.
                        self.generation_reclamation_debt
                            .lock()
                            .unwrap_or_else(|error| error.into_inner())
                            .retry_required = true;
                        return 0;
                    }
                }
            } else {
                0
            };
        let (mut debt, reclaimed_bytes) = self.try_reclaim_old_generations(
            self.checkpoint_epoch,
            previous_checkpoint_generation,
            pinned_reader_generations,
        );
        debt.objects = self.generation_reclamation_debt().objects;
        *self
            .generation_reclamation_debt
            .lock()
            .unwrap_or_else(|error| error.into_inner()) = debt;
        reclaimed_bytes
    }

    pub(in crate::store) fn finish_generation_reclamation_for_job(
        &self,
        mut debt: GenerationReclamationDebt,
    ) {
        debt.objects = self.generation_reclamation_debt().objects;
        *self
            .generation_reclamation_debt
            .lock()
            .unwrap_or_else(|e| e.into_inner()) = debt;
    }

    pub(in crate::store) fn claim_reclamation_job(&self, id: u64) -> Result<bool> {
        let Some(branch) = &self.branch_runtime else {
            return Ok(true);
        };
        let _operation = self
            .file_descriptor_context()
            .internal_operation()
            .map_err(HawDBError::from_storage_error)?;
        let directory = branch.catalog_path().parent().ok_or_else(|| {
            HawDBError::StorageIntegrity("reclamation catalog has no project directory".into())
        })?;
        branch
            .block_mark_progress
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .claim_job(directory, id)
            .map_err(HawDBError::from_storage_error)
    }

    pub(in crate::store) fn reclaim_object_job_step(
        &self,
        job_id: u64,
        owner: &DatabaseDirectoryLease,
        work: &crate::background::CheckpointWorkContext,
        should_yield: &dyn Fn() -> bool,
        yield_on_contention: bool,
    ) -> Result<crate::branch_reclamation::ReclamationStep<()>> {
        use crate::branch_reclamation::ReclamationStep;
        work.checkpoint().map_err(HawDBError::from_storage_error)?;
        if self.read_only {
            return Ok(ReclamationStep::Complete(()));
        }
        let Some(branch) = &self.branch_runtime else {
            return Ok(ReclamationStep::Complete(()));
        };
        let _descriptor_operation = self
            .file_descriptor_context()
            .internal_operation()
            .map_err(HawDBError::from_storage_error)?;
        match crate::branch_reclamation::reclaim_owned_project_step(
            branch.catalog_path(),
            branch.immutable_store_root(),
            owner,
            &branch.head,
            crate::branch_reclamation::BranchReclamationLimits::automatic(),
            crate::branch_reclamation::BlockReclamationWork::new(
                &branch.block_mark_progress,
                Some(work),
            )
            .cooperative(job_id, should_yield, yield_on_contention),
        ) {
            Ok(ReclamationStep::Yield) => Ok(ReclamationStep::Yield),
            Ok(ReclamationStep::Complete(report)) => {
                self.record_object_reclamation(&report);
                Ok(ReclamationStep::Complete(()))
            }
            Err(error) => {
                self.generation_reclamation_debt
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .objects
                    .retry_required = true;
                work.checkpoint().map_err(HawDBError::from_storage_error)?;
                let _ = error;
                Ok(ReclamationStep::Complete(()))
            }
        }
    }

    /// Runs the immutable-object sweep unconditionally and records its debt,
    /// after an unpublished candidate was discarded (#2081).
    pub(in crate::store) fn reclaim_unreachable_objects_now(
        &self,
        owner: &DatabaseDirectoryLease,
        work: Option<&crate::background::CheckpointWorkContext>,
    ) -> Option<u64> {
        let (objects, lock_micros) = self.try_reclaim_unreachable_objects_timed(owner, work);
        self.generation_reclamation_debt
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .objects = objects;
        lock_micros
    }

    /// Retries only the immutable-object sweep, for a checkpoint request that
    /// found nothing new to publish while object debt remains.
    pub(in crate::store) fn retry_object_reclamation(
        &self,
        owner: &DatabaseDirectoryLease,
        work: Option<&crate::background::CheckpointWorkContext>,
    ) {
        if !self.generation_reclamation_debt().objects.retry_required {
            return;
        }
        let objects = self.try_reclaim_unreachable_objects_timed(owner, work).0;
        self.generation_reclamation_debt
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .objects = objects;
    }

    /// Records the outcome of an explicit project reclamation pass.
    pub(in crate::store) fn record_object_reclamation(
        &self,
        report: &crate::branch_reclamation::BranchReclamationReport,
    ) {
        let mut debt = self
            .generation_reclamation_debt
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        debt.objects = object_debt_from_report(report, debt.objects);
    }

    /// One automatic, bounded pass over the project immutable-object store
    /// after this runtime published a head (#1736).
    ///
    /// Liveness is the complete project mark of explicit reclamation: every
    /// non-deleted catalog branch's durable head, every recorded creation
    /// base root (children and siblings start from a sealed parent root), and
    /// every root registered by a live owner (this runtime's head, reader
    /// snapshots, prepared checkpoint candidates and handoffs, derived jobs).
    /// An unregistered active owner defers the pass. The catalog metadata
    /// lock that serializes every root publication and registration is held
    /// from catalog read through the last removal; if it is busy, the pass
    /// is deferred rather than waiting behind another publication. Every
    /// head and the catalog are synchronized before the first removal. Any
    /// deferral or failure keeps all objects and is recorded as retryable
    /// debt for the next checkpoint or reclamation call.
    /// The automatic pass, and how long it held the catalog metadata lock
    /// (`None` if it did not run under the lock).
    fn try_reclaim_unreachable_objects_timed(
        &self,
        owner: &DatabaseDirectoryLease,
        work: Option<&crate::background::CheckpointWorkContext>,
    ) -> (ObjectReclamationDebt, Option<u64>) {
        let previous = self.generation_reclamation_debt().objects;
        if self.read_only {
            return (previous, None);
        }
        let Some(branch) = &self.branch_runtime else {
            return (previous, None);
        };
        let retry = ObjectReclamationDebt {
            retry_required: true,
            ..previous
        };
        let Ok(_descriptor_operation) = self.file_descriptor_context().internal_operation() else {
            return (retry, None);
        };
        match crate::branch_reclamation::reclaim_owned_project(
            branch.catalog_path(),
            branch.immutable_store_root(),
            owner,
            &branch.head,
            crate::branch_reclamation::BranchReclamationLimits::automatic(),
            crate::branch_reclamation::ReclamationTrigger::Automatic,
            crate::branch_reclamation::BlockReclamationWork::new(&branch.block_mark_progress, work),
        ) {
            Ok(report) => (
                object_debt_from_report(&report, previous),
                (!report.deferred_for_active_leases).then_some(report.metadata_lock_micros),
            ),
            Err(_) => (retry, None),
        }
    }

    fn try_reclaim_old_generations(
        &self,
        current_generation: u64,
        previous_checkpoint_generation: u64,
        pinned_reader_generations: Option<&crate::read_view::PhysicalGenerationPins>,
    ) -> (GenerationReclamationDebt, u64) {
        let mut debt = GenerationReclamationDebt::default();
        let mut reclaimed_bytes = 0u64;
        let Ok(_descriptor_operation) = self.file_descriptor_context().internal_operation() else {
            debt.retry_required = true;
            return (debt, 0);
        };
        if self.oldest_reader_commit_epoch.is_some() && pinned_reader_generations.is_none() {
            // An open reader with an unknown pin set may still read any older
            // data-root generation, so that scan waits for a known pin set.
            // Readers never open a branch-private WAL, so its sweep proceeds.
            reclaimed_bytes = reclaimed_bytes
                .saturating_add(self.reclaim_superseded_branch_wals(None, &mut debt));
            return (debt, reclaimed_bytes);
        }

        let mut retained_generations = pinned_reader_generations
            .map(|pins| pins.checkpoint_generations().clone())
            .unwrap_or_default();
        let mut retained_graph_generations = pinned_reader_generations
            .map(|pins| pins.graph_generations().clone())
            .unwrap_or_default();
        retained_graph_generations.insert(self.graph_generation());
        let mut retained_adjacencies = pinned_reader_generations
            .map(|pins| pins.adjacency_generations().clone())
            .unwrap_or_default();
        retained_adjacencies.insert(self.adjacency_generation());
        let mut retained_property_projections = pinned_reader_generations
            .map(|pins| pins.property_projection_generations().clone())
            .unwrap_or_default();
        retained_property_projections.insert(self.property_projection_generation());
        retained_generations.insert(current_generation);
        let retain_previous = self.checkpoint_generation_retention.retains_previous()
            && previous_checkpoint_generation > 0;
        // After reopen, `previous_graph_generation` / `previous_adjacency_generation`
        // / `previous_property_projection_generation` are unknown until the next
        // checkpoint adoption. Conservatively retain older artifacts at or below
        // the rollback checkpoint so carried bundles and independently carried
        // families survive until the rollback checkpoint ages out.
        let retain_unknown_previous_graph =
            retain_previous && self.previous_graph_generation.is_none();
        let retain_unknown_previous_adjacency =
            retain_previous && self.previous_adjacency_generation.is_none();
        let retain_unknown_previous_property_projection =
            retain_previous && self.previous_property_projection_generation.is_none();
        if self.checkpoint_generation_retention.retains_previous() {
            retained_graph_generations.extend(self.previous_graph_generation);
            retained_adjacencies.extend(self.previous_adjacency_generation);
            retained_property_projections.extend(self.previous_property_projection_generation);
            // WAL rotations share the namespace and may leave gaps between
            // checkpoints. Preserve the actual preceding recovery generation.
            if previous_checkpoint_generation > 0 {
                retained_generations.insert(previous_checkpoint_generation);
            }
        }
        let (
            retained_row_page_generations,
            retained_dir_block_generations,
            retained_overflow_extent_generations,
        ) = match self.retained_relational_physical_generations(&retained_generations) {
            Ok(generations) => generations,
            Err(_) => {
                debt.retry_required = true;
                return (debt, reclaimed_bytes);
            }
        };
        let retained_append_segment_generations =
            match self.retained_append_physical_generations(&retained_generations) {
                Ok(generations) => generations,
                Err(_) => {
                    debt.retry_required = true;
                    return (debt, reclaimed_bytes);
                }
            };
        let entries = match fs::read_dir(&self.root_path) {
            Ok(entries) => entries,
            Err(_) => {
                debt.retry_required = true;
                return (debt, reclaimed_bytes);
            }
        };
        for entry in entries {
            let entry = match entry {
                Ok(entry) => entry,
                Err(_) => {
                    debt.retry_required = true;
                    continue;
                }
            };
            let name = entry.file_name();
            let Some(name) = name.to_str() else {
                continue;
            };
            let generation = storage_generation_for_file(name);
            if let Some(adjacency) = crate::artifact_files::parse_adjacency_generation_file(name) {
                if retained_adjacencies.contains(&adjacency)
                    || (retain_unknown_previous_adjacency
                        && adjacency <= previous_checkpoint_generation)
                {
                    continue;
                }
            } else if let Some(projection) =
                crate::artifact_files::parse_property_projection_generation_file(name)
            {
                if retained_property_projections.contains(&projection)
                    || (retain_unknown_previous_property_projection
                        && projection <= previous_checkpoint_generation)
                {
                    continue;
                }
            } else if let Some(graph) = crate::artifact_files::parse_graph_generation_file(name)
                && (retained_graph_generations.contains(&graph)
                    || (retain_unknown_previous_graph && graph <= previous_checkpoint_generation))
            {
                continue;
            }
            if generation.is_some_and(|generation| {
                generation < current_generation && !retained_generations.contains(&generation)
            }) {
                if parse_relational_row_page_artifact_generation_file(name)
                    .is_some_and(|generation| retained_row_page_generations.contains(&generation))
                    || parse_relational_row_page_dir_blocks_generation_file(name).is_some_and(
                        |generation| retained_dir_block_generations.contains(&generation),
                    )
                    || parse_relational_overflow_extent_generation_file(name).is_some_and(
                        |generation| retained_overflow_extent_generations.contains(&generation),
                    )
                    || parse_append_segment_generation_file(name).is_some_and(|generation| {
                        retained_append_segment_generations.contains(&generation)
                    })
                {
                    continue;
                }
                let pending_bytes = entry.metadata().map_or(0, |metadata| metadata.len());
                if remove_generation_reclamation_candidate(&entry.path()).is_err() {
                    debt.retry_required = true;
                    debt.pending_file_count = debt.pending_file_count.saturating_add(1);
                    debt.pending_bytes = debt.pending_bytes.saturating_add(pending_bytes);
                } else {
                    reclaimed_bytes = reclaimed_bytes.saturating_add(pending_bytes);
                }
            }
        }
        if sync_parent_dir(&self.manifest_path).is_err() {
            debt.retry_required = true;
        }
        reclaimed_bytes = reclaimed_bytes.saturating_add(
            self.reclaim_superseded_branch_wals(pinned_reader_generations, &mut debt),
        );
        (debt, reclaimed_bytes)
    }

    /// Removes branch-private WAL files that the durable branch head no longer
    /// selects (#1727).
    ///
    /// Recovery and admission open only `wal.<head.active_wal.generation>`
    /// beside the head; every older record is reachable through the sealed
    /// root (sealed WAL objects or the checkpoint it references). Child and
    /// sibling branches are created from a sealed parent root and own their
    /// own directory, so they never read this one. The writable runtime holds
    /// the exclusive branch directory lease, so no reader admission of this
    /// branch can race the sweep.
    ///
    /// Safety ordering: this runs only after the head selecting the newer WAL
    /// was published, and it re-reads that head from disk and synchronizes the
    /// branch directory before the first removal. A head adopted at admission
    /// after a crash may still have an unsynchronized rename; it is made
    /// durable here before anything it superseded is removed. Generations at
    /// or above the selected one (prepared successors, in-flight checkpoint
    /// candidates, interrupted-publication evidence), checkpoint-number pins
    /// and explicit branch-WAL retention declarations are never removed. API
    /// read snapshots do not open branch-private WALs. A publication name below
    /// the selected generation can no longer be selected (head generations
    /// and their WAL generations only advance), so it is reclaimed like a
    /// data-root generation below the selected checkpoint. A failure leaves
    /// the file in place and is recorded as retryable debt; the next
    /// reclamation pass retries it.
    ///
    /// Retention is deliberately separate from the data-root set: the current
    /// and previous checkpoint generations number data-root artifacts, not
    /// branch WALs, so they are not consulted here. Reader pins are physical
    /// generations in the shared namespace. Readers never open a branch WAL,
    /// so a pin that matches a branch WAL number only delays its removal.
    fn reclaim_superseded_branch_wals(
        &self,
        pinned_reader_generations: Option<&crate::read_view::PhysicalGenerationPins>,
        debt: &mut GenerationReclamationDebt,
    ) -> u64 {
        if self.read_only {
            return 0;
        }
        let Some(branch) = &self.branch_runtime else {
            return 0;
        };
        let Some(directory) = branch.head_path().parent() else {
            debt.retry_required = true;
            return 0;
        };
        let selected_generation = branch.head.active_wal.generation;
        let entries = match fs::read_dir(directory) {
            Ok(entries) => entries,
            Err(_) => {
                debt.retry_required = true;
                return 0;
            }
        };
        let mut superseded = Vec::new();
        for entry in entries {
            let entry = match entry {
                Ok(entry) => entry,
                Err(_) => {
                    debt.retry_required = true;
                    continue;
                }
            };
            let name = entry.file_name();
            let Some(generation) = name
                .to_str()
                .and_then(|name| parse_generation_file(name, "wal."))
            else {
                continue;
            };
            if generation >= selected_generation
                || pinned_reader_generations.is_some_and(|pins| pins.retains_branch_wal(generation))
            {
                continue;
            }
            let Ok(metadata) = entry.metadata() else {
                debt.retry_required = true;
                continue;
            };
            if metadata.is_file() {
                superseded.push((entry.path(), metadata.len()));
            }
        }
        if superseded.is_empty() {
            return 0;
        }
        let record_pending = |debt: &mut GenerationReclamationDebt, bytes: u64| {
            debt.retry_required = true;
            debt.pending_file_count = debt.pending_file_count.saturating_add(1);
            debt.pending_bytes = debt.pending_bytes.saturating_add(bytes);
        };
        let selected = read_branch_head_for_wal_sweep(branch.head_path())
            .is_ok_and(|head| head == branch.head);
        if !selected || sync_branch_directory_for_wal_sweep(directory).is_err() {
            for (_, bytes) in superseded {
                record_pending(debt, bytes);
            }
            return 0;
        }
        let mut reclaimed_bytes = 0u64;
        for (path, bytes) in superseded {
            if remove_generation_reclamation_candidate(&path).is_err() {
                record_pending(debt, bytes);
            } else {
                reclaimed_bytes = reclaimed_bytes.saturating_add(bytes);
            }
        }
        if crate::durability::sync_directory(directory).is_err() {
            debt.retry_required = true;
        }
        reclaimed_bytes
    }

    fn retained_relational_physical_generations(
        &self,
        retained_generations: &BTreeSet<u64>,
    ) -> Result<(BTreeSet<u64>, BTreeSet<u64>, BTreeSet<u64>)> {
        let mut row_page_generations = BTreeSet::new();
        let mut dir_block_generations = BTreeSet::new();
        let mut overflow_extent_generations = BTreeSet::new();

        for &generation in retained_generations {
            let overflow_manifest = self.root_path.join(
                hawdb_storage::relational::relational_overflow_manifest_generation_file(generation),
            );
            if overflow_manifest.exists() {
                let overflow =
                    hawdb_storage::relational::RelationalOverflowRootReader::open_generation(
                        &self.root_path,
                        generation,
                        hawdb_storage::relational::RelationalOverflowPublicationConfig::default(),
                    )
                    .map_err(HawDBError::from_storage_error)?;
                overflow
                    .visit_descriptors(|descriptor| {
                        overflow_extent_generations.insert(descriptor.physical_generation);
                        Ok(())
                    })
                    .map_err(HawDBError::from_storage_error)?;
            }

            let row_manifest = self.root_path.join(
                hawdb_storage::relational::relational_row_page_manifest_generation_file(generation),
            );
            if row_manifest.exists() {
                let rows = hawdb_storage::relational::RelationalRowPageRootReader::open_generation(
                    &self.root_path,
                    generation,
                    hawdb_storage::relational::RelationalRowPagePublicationConfig::default(),
                )
                .map_err(HawDBError::from_storage_error)?;
                dir_block_generations.extend(rows.dir_block_generations());
                let tables = rows
                    .manifest()
                    .tables
                    .iter()
                    .map(|table| table.table.clone())
                    .collect::<Vec<_>>();
                for table in tables {
                    rows.visit_table_pages(&table, |descriptor| {
                        row_page_generations.insert(descriptor.physical_generation);
                        Ok(())
                    })
                    .map_err(HawDBError::from_storage_error)?;
                }
            }
        }

        Ok((
            row_page_generations,
            dir_block_generations,
            overflow_extent_generations,
        ))
    }

    fn retained_append_physical_generations(
        &self,
        retained_generations: &BTreeSet<u64>,
    ) -> Result<BTreeSet<u64>> {
        let mut segment_generations = BTreeSet::new();
        for &generation in retained_generations {
            let path = self
                .root_path
                .join(append_generation_manifest_file(generation));
            if !path.exists() {
                continue;
            }
            let manifest = AppendGenerationManifest::read_generation(
                &self.root_path,
                generation,
                AppendPublicationConfig::default(),
            )
            .map_err(HawDBError::from_storage_error)?;
            segment_generations.extend(manifest.segments.iter().map(|segment| segment.generation));
        }
        Ok(segment_generations)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::ffi::OsString;

    #[test]
    fn discover_previous_checkpoint_generation_fails_closed_on_entry_error() {
        let names = vec![
            Ok(OsString::from("checkpoint.1.hawdb")),
            Ok(OsString::from("wal.2.hawdb")),
            Ok(OsString::from("checkpoint.3.hawdb")),
            Ok(OsString::from("checkpoint.4.hawdb")),
        ];
        assert_eq!(
            discover_previous_checkpoint_generation_from_names(4, names).unwrap(),
            3
        );

        let failing = vec![
            Ok(OsString::from("checkpoint.1.hawdb")),
            Err(std::io::Error::new(
                std::io::ErrorKind::PermissionDenied,
                "injected read_dir entry failure",
            )),
            Ok(OsString::from("checkpoint.3.hawdb")),
        ];
        assert!(discover_previous_checkpoint_generation_from_names(4, failing).is_err());
    }

    #[cfg(unix)]
    #[test]
    fn zero_wal_reclamation_fails_closed_when_data_directory_is_unreadable() {
        use crate::store::{Catalog, GraphStore};
        use hawdb_core::Value;
        use std::collections::BTreeMap;
        use std::os::unix::fs::PermissionsExt;

        let path = std::env::temp_dir().join(format!(
            "hawdb-zero-wal-unreadable-{}",
            hawdb_core::generate_uuidv7().unwrap()
        ));
        let mut catalog = Catalog::default();
        let mut store = GraphStore::open(&path, &mut catalog).unwrap();
        for id in 0..3 {
            store
                .create_node(
                    &mut catalog,
                    "Note",
                    BTreeMap::from([("id".into(), Value::Int(id))]),
                )
                .unwrap();
            store.checkpoint(&catalog).unwrap();
        }
        drop(store);

        let mut store = GraphStore::open(&path, &mut catalog).unwrap();
        let previous = path.join("checkpoint.2.hawdb");
        assert!(previous.exists());

        // Make the data directory unreadable (if running as non-root) and verify
        // zero-WAL reclamation fails closed instead of flattening to predecessor=0.
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o000)).unwrap();
        let unreadable = std::fs::read_dir(&path).is_err();
        let reclaimed = if unreadable {
            store.reclaim_obsolete_generations(None).unwrap()
        } else {
            0
        };
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o755)).unwrap();

        if unreadable {
            assert_eq!(reclaimed, 0);
            assert!(previous.exists());
            assert!(
                store
                    .storage_pressure_snapshot(None)
                    .generation_reclamation_retry_required
            );
        }
        drop(store);
        std::fs::remove_dir_all(path).unwrap();
    }

    #[test]
    fn reclaim_old_generations_preserves_pinned_recovery_deltas_and_reclaims_unpinned() {
        use crate::config::{CheckpointGenerationRetention, DurabilityPolicy, WalReplayConfig};
        use crate::read_view::PhysicalGenerationPins;
        use crate::store::{Catalog, GraphStore};
        use hawdb_core::Value;
        use std::collections::BTreeMap;

        let path = std::env::temp_dir().join(format!(
            "hawdb-recovery-delta-pin-{}",
            hawdb_core::generate_uuidv7().unwrap()
        ));
        let mut catalog = Catalog::default();
        let replay = WalReplayConfig {
            checkpoint_generation_retention: CheckpointGenerationRetention::CurrentOnly,
            ..WalReplayConfig::default()
        };
        let mut store = GraphStore::open_with_durability_and_replay_config(
            &path,
            &mut catalog,
            DurabilityPolicy::default(),
            replay,
        )
        .unwrap();
        let mut pinned_view = None;
        for id in 0..3 {
            store
                .create_node(
                    &mut catalog,
                    "Note",
                    BTreeMap::from([("id".into(), Value::Int(id))]),
                )
                .unwrap();
            store.checkpoint(&catalog).unwrap();
            if id == 0 {
                pinned_view = Some(store.published_read_view());
            }
        }
        let pinned_view = pinned_view.unwrap();
        let pinned_gen = pinned_view.physical_generation().unwrap().0;
        let current = store.durable.as_ref().unwrap().checkpoint_epoch;
        assert!(current >= 3);
        let stale_gen = pinned_gen + 1;
        assert!(stale_gen < current);

        let pinned_files = [
            format!("relational-row-delta-{pinned_gen}-111-0.run.hawdb"),
            format!("relational-row-delta-{pinned_gen}-111.manifest.hawdb"),
            format!("relational-row-delta-{pinned_gen}-111-9.prefix.hawdb"),
            format!("relational-index-recovery-{pinned_gen}-222-0.delta.hawdb"),
            format!("relational-index-recovery-{pinned_gen}-222.manifest.hawdb"),
            format!("relational-index-recovery-{pinned_gen}-222-9.prefix.hawdb"),
        ];
        let stale_files = [
            format!("relational-row-delta-{stale_gen}-333-0.run.hawdb"),
            format!("relational-row-delta-{stale_gen}-333.manifest.hawdb"),
            format!("relational-row-delta-{stale_gen}-333-9.prefix.hawdb"),
            format!("relational-index-recovery-{stale_gen}-444-0.delta.hawdb"),
            format!("relational-index-recovery-{stale_gen}-444.manifest.hawdb"),
            format!("relational-index-recovery-{stale_gen}-444-9.prefix.hawdb"),
        ];
        let current_files = [
            format!("relational-row-delta-{current}-555-0.run.hawdb"),
            format!("relational-index-recovery-{current}-666-0.delta.hawdb"),
        ];
        let selectors = [
            "relational-row-delta.manifest.hawdb",
            "relational-row-delta.lock",
            "relational-index-recovery.manifest.hawdb",
        ];
        for name in pinned_files
            .iter()
            .chain(&stale_files)
            .chain(&current_files)
        {
            std::fs::write(path.join(name), b"delta payload").unwrap();
        }
        for name in selectors {
            std::fs::write(path.join(name), b"selector").unwrap();
        }

        let pins = PhysicalGenerationPins::from_views([pinned_view]);
        let durable = store.durable.as_mut().unwrap();
        durable.reclaim_old_generations_zero_wal(Some(&pins));

        for name in &pinned_files {
            assert!(path.join(name).exists(), "pinned {name} must survive");
        }
        for name in &current_files {
            assert!(path.join(name).exists(), "current {name} must survive");
        }
        for name in selectors {
            assert!(path.join(name).exists(), "selector {name} must survive");
        }
        for name in &stale_files {
            assert!(!path.join(name).exists(), "unpinned {name} must be removed");
        }

        // Cooperative reclamation honors the same pin set and removes the
        // previously pinned recovery deltas once the pin is released.
        for name in &stale_files {
            std::fs::write(path.join(name), b"delta payload").unwrap();
        }
        let empty_pins = PhysicalGenerationPins::default();
        let mut cursor =
            GenerationReclamationCursor::new(durable, current, 0, &empty_pins).unwrap();
        let work = crate::background::CheckpointWorkContext::default();
        while let crate::branch_reclamation::ReclamationStep::Yield =
            cursor.advance(durable, &work).unwrap()
        {}
        for name in pinned_files.iter().chain(&stale_files) {
            assert!(
                !path.join(name).exists(),
                "unpinned {name} must be removed by cooperative reclamation"
            );
        }
        for name in &current_files {
            assert!(
                path.join(name).exists(),
                "current {name} must survive cooperative reclamation"
            );
        }
        for name in selectors {
            assert!(
                path.join(name).exists(),
                "selector {name} must survive cooperative reclamation"
            );
        }

        drop(store);
        std::fs::remove_dir_all(path).unwrap();
    }
}
