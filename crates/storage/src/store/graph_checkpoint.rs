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

//! Checkpoint preparation and publication, backup, residency and pressure reporting, and published-manifest accessors for [`GraphStore`].

use super::*;

#[path = "graph_checkpoint/canonical_preparation.rs"]
mod canonical_preparation;
use canonical_preparation::CanonicalPreparationState;

#[cfg(test)]
#[path = "graph_checkpoint/graph_bundle_tests.rs"]
mod graph_bundle_tests;

/// An owned, immutable source and its completed preparation plans.
///
/// A fresh execution context may continue planning after a work denial. The
/// caller must retain the original maintenance admission until this state is
/// destroyed. Artifact builders still restart their unfinished stage; this
/// state does not yet provide resumable segment/file publication.
#[doc(hidden)]
#[derive(Debug)]
pub struct CheckpointPreparation {
    source: GraphStore,
    catalog: Catalog,
    plan: PreparationPlan,
    finished: bool,
    bootstrap: Option<CheckpointCandidate>,
}

#[derive(Debug, Default)]
struct PreparationPlan {
    projected: Option<(
        Option<crate::projection::artifact::CheckpointProjectedGraphText>,
        crate::projection::artifact::CheckpointProjectedGraphRoot,
    )>,
    source_scan: Option<Option<crate::source_scan::SourceScanProjection>>,
    source_write: Option<crate::source_scan::SourceScanWritePreparation>,
    append_report: Option<hawdb_storage::append_table::AppendPublicationReport>,
    append_reader: Option<AppendGenerationReader>,
    canonical: Option<CanonicalPreparationState>,
    adjacency: Option<durable::CanonicalAdjacencyCheckpointArtifacts>,
    property_projection: Option<durable::DurableArtifactMetadata>,
    source_publication: Option<Option<source_scan::SourceScanPublication>>,
    overflow: Option<(
        crate::relational::RelationalOverflowPublicationReport,
        u64,
        u64,
    )>,
    row: Option<crate::relational::RelationalRowPagePublicationReport>,
    // Completed plan buffers can outlive the execution attempt. Keep its
    // memory controller alive; this context is never executed after pause.
    memory_owner: Option<crate::background::CheckpointWorkContext>,
    // Optional owner slot reporting the exact `.checkpoint.<gen>.prepare`
    // directory created by this preparation (#2274).
    staging_slot: Option<Arc<std::sync::Mutex<Option<PathBuf>>>>,
    // Drop the owned writers/readers before cleaning the private generation.
    stage: Option<PreparationStage>,
}

#[derive(Debug)]
struct PreparationStage {
    durable: DurableStore,
    generation: u64,
    path: PathBuf,
    armed: bool,
    clear_row_dir_migrate: bool,
    staged_migrated_dir_gen: Option<u64>,
    relational_row_dir_chunked: Option<bool>,
    unpublished: Option<crate::branch_root_pins::UnpublishedRootGuard>,
    // Last: Drop::drop discards `path` before this lease clears the slot.
    staging_lease: Option<durable::StagedDirectoryLease>,
}

impl Drop for PreparationStage {
    fn drop(&mut self) {
        if self.armed {
            if let Some(dir_gen) = self.staged_migrated_dir_gen {
                let _ =
                    fs::remove_file(self.durable.root_path().join(
                        hawdb_storage::relational::relational_row_page_dir_blocks_file(dir_gen),
                    ));
            }
            let _ = self
                .durable
                .discard_prepared_checkpoint(self.generation, &self.path);
        }
    }
}

impl CheckpointPreparation {
    /// Attaches a custody slot that records the exact `.checkpoint.<gen>.prepare`
    /// directory path once created and clears it only after publication or
    /// discard removes that directory (#2274).
    #[doc(hidden)]
    pub fn attach_staging_slot(&mut self, slot: Arc<std::sync::Mutex<Option<PathBuf>>>) {
        self.plan.staging_slot = Some(slot);
    }

    /// Identity of the immutable source captured before any preparation work.
    pub fn source_identity(&self) -> CheckpointSourceIdentity {
        self.source
            .checkpoint_source_identity()
            .expect("preparation owns a durable source")
    }

    pub fn can_continue_from(&self, source: &GraphStore) -> bool {
        self.source.ensure_usable().is_ok()
            && source.ensure_usable().is_ok()
            && source
                .durable
                .as_ref()
                .is_some_and(|durable| !durable.read_only)
            && self
                .source
                .checkpoint_source_identity()
                .zip(source.checkpoint_source_identity())
                .is_some_and(|(original, latest)| original.can_advance_to(latest))
            && self
                .source
                .durable
                .as_ref()
                .zip(source.durable.as_ref())
                .is_some_and(|(original, latest)| original.wal_path == latest.wal_path)
    }

    pub fn prepare_candidate_with_work_context(
        &mut self,
        work: &crate::background::CheckpointWorkContext,
    ) -> Result<Option<CheckpointCandidate>> {
        let _descriptor_operation = self.source.internal_descriptor_operation()?;
        if self.bootstrap.is_none() {
            let Some(prepared) = self.prepare_with_work_context(work)? else {
                return Ok(None);
            };
            let _stage = crate::background::CheckpointChargeScope::enter(
                crate::background::CheckpointChargeSource::Bootstrap,
            );
            self.bootstrap = Some(self.source.checkpoint_candidate_from_prepared(
                &self.catalog,
                prepared,
                work,
            ));
        }
        let _stage = crate::background::CheckpointChargeScope::enter(
            crate::background::CheckpointChargeSource::Bootstrap,
        );
        let result = work.classify(|work| {
            self.bootstrap
                .as_mut()
                .expect("preparation owns bootstrap")
                .bootstrap_with_work_context(work)
        });
        match result {
            Ok(()) => Ok(self.bootstrap.take()),
            Err(crate::background::CheckpointOperationError::Work(error)) => {
                Err(HawDBError::from_storage_error(error))
            }
            Err(crate::background::CheckpointOperationError::Operation(error)) => {
                if let Some(resource) = hawdb_core::error::file_descriptor_error(&error) {
                    return Err(HawDBError::from_storage_error(work.record_failure(
                        crate::background::CheckpointWorkError::FileDescriptors(resource),
                    )));
                }
                self.check_source_after_bootstrap_failure(&error, work);
                // A partial mount or physical error cannot reuse mutated roots.
                // Discard private artifacts, then rebuild from the same source.
                self.bootstrap = None;
                self.finished = false;
                Err(error)
            }
        }
    }

    fn check_source_after_bootstrap_failure(
        &self,
        error: &HawDBError,
        work: &crate::background::CheckpointWorkContext,
    ) {
        if error.requires_storage_reopen()
            && let Some(durable) = &self.source.durable
        {
            // Bootstrap has detached poison flags. Preserve live readers only
            // when the selected source is independently verified intact. If
            // that diagnostic is interrupted, integrity is unresolved: fail
            // closed rather than treating cancellation as proof of health.
            if durable
                .verify_selected_checkpoint_bindings(crate::immutable_object::BlockWork(Some(work)))
                .is_err()
            {
                self.source
                    .integrity_poisoned
                    .store(true, AtomicOrdering::Release);
            }
        }
    }

    pub fn prepare_with_work_context(
        &mut self,
        work: &crate::background::CheckpointWorkContext,
    ) -> Result<Option<PreparedCheckpoint>> {
        let _descriptor_operation = self.source.internal_descriptor_operation()?;
        if self.finished {
            return Err(HawDBError::StorageIntegrity(
                "checkpoint preparation was already consumed".into(),
            ));
        }
        let result = self
            .source
            .prepare_checkpoint_with_maintenance_inner(
                &self.catalog,
                DerivedArtifactBuildConfig::default(),
                None,
                None,
                work,
                &mut self.plan,
            )
            .map_err(downgrade_checkpoint_preparation_disk_capacity_error);
        self.source.poison_on_storage_error(&result);
        if matches!(result, Ok(Some(_))) {
            self.finished = true;
        }
        result
    }
}

/// Checkpoint preparation writes only private staging files and unreferenced
/// candidate objects; it never mutates the live manifest, WAL, or branch head.
/// A `DiskCapacity` failure (`StorageFull` / `QuotaExceeded`) during
/// preparation therefore does not invalidate the live handle (#2217).
fn downgrade_checkpoint_preparation_disk_capacity_error(error: HawDBError) -> HawDBError {
    if matches!(error, HawDBError::DiskCapacity(_)) {
        let message = error.to_string();
        error.with_storage_outcome(
            "checkpoint_prepare",
            hawdb_core::error::DiskCapacityRecovery::RetryAfterSpaceAvailable,
            message,
        )
    } else {
        error
    }
}
use crate::relational::decode_relational_checkpoint_file_with_work_context;

#[cfg(all(test, not(target_arch = "wasm32")))]
#[path = "graph_checkpoint/definition_memory_tests.rs"]
mod definition_memory_tests;

#[cfg(all(test, not(target_arch = "wasm32")))]
#[path = "graph_checkpoint/preparation_state_tests.rs"]
mod preparation_state_tests;

struct ExactRelationalOverflowCheckpoint<'a> {
    references: &'a hawdb_storage::relational::RelationalOverflowReferenceSet,
    scan: relational_row_pages::RelationalOverflowClosureScanReport,
    admitted_memory_bytes: u64,
    max_rewrite_bytes: NonZeroU64,
    task: &'a RuntimeTaskContext,
}

struct RelationalRowCompactionCheckpoint<'a> {
    config: RelationalRowPageCompactionConfig,
    admitted_memory_bytes: u64,
    task: &'a RuntimeTaskContext,
}

fn row_compaction_checkpoint(task: &RuntimeTaskContext) -> Result<()> {
    task.checkpoint().map_err(HawDBError::RuntimeTaskStopped)
}

fn row_compaction_publication_error(
    error: hawdb_storage::relational::RelationalRowPagePublicationError,
) -> HawDBError {
    match error {
        hawdb_storage::relational::RelationalRowPagePublicationError::Corrupt(_) => {
            HawDBError::StorageIntegrity(error.to_string())
        }
        _ => HawDBError::from_storage_error(error),
    }
}

fn exact_overflow_publication_error(
    error: hawdb_storage::relational::RelationalOverflowPublicationError,
) -> HawDBError {
    let message = error.to_string();
    match error {
        hawdb_storage::relational::RelationalOverflowPublicationError::UnsupportedFormat(error) => {
            HawDBError::UnsupportedStorageFormat(error)
        }
        hawdb_storage::relational::RelationalOverflowPublicationError::FileDescriptors(error) => {
            HawDBError::FileDescriptors(error)
        }
        hawdb_storage::relational::RelationalOverflowPublicationError::Corrupt(_)
        | hawdb_storage::relational::RelationalOverflowPublicationError::MissingExtent(_) => {
            HawDBError::StorageIntegrity(message)
        }
        hawdb_storage::relational::RelationalOverflowPublicationError::Admission(_)
        | hawdb_storage::relational::RelationalOverflowPublicationError::Durability(_)
        | hawdb_storage::relational::RelationalOverflowPublicationError::StaleGeneration {
            ..
        } => HawDBError::Storage(message),
        hawdb_storage::relational::RelationalOverflowPublicationError::PublishOutcomeUnknown(
            error,
        ) => *error,
        // Every overflow publisher stop is before its rename.
        hawdb_storage::relational::RelationalOverflowPublicationError::Stopped(reason) => {
            HawDBError::RuntimeTaskStopped(reason)
        }
    }
}

fn push_property_projection_definition(
    definitions: &mut Vec<PersistentPropertyProjectionDefinition>,
    admission: &mut ProjectionDefinitionAdmission<'_>,
    definition: PersistentPropertyProjectionDefinition,
    work: &crate::background::CheckpointDecodeContext,
) -> Result<()> {
    #[cfg(any(test, feature = "test-support", debug_assertions))]
    if let Some(error) = admission.refusals.take_forced() {
        admission.refusals.record(&error);
        return Err(HawDBError::from_storage_error(error));
    }
    admission.admission.admit(&definition).map_err(|error| {
        admission.refusals.record(&error);
        HawDBError::from_storage_error(error)
    })?;
    work.push(definitions, definition)
}

/// Definition admission that records budget refusals for the residency report.
struct ProjectionDefinitionAdmission<'a> {
    admission: PersistentPropertyProjectionDefinitionAdmission,
    refusals: &'a durable::PropertyProjectionBudgetRefusals,
}

fn push_relationship_property_projection_definitions(
    definitions: &mut Vec<PersistentPropertyProjectionDefinition>,
    admission: &mut ProjectionDefinitionAdmission<'_>,
    rel_type: RelTypeId,
    property: &str,
    work: &crate::background::CheckpointDecodeContext,
) -> Result<()> {
    // Emit only `RelationshipEquality` (kind 5): it stores every value in the
    // same sorted block layout as `RelationshipRange` (kind 6), so range
    // reads fall back to kind 5 with `is_range_value` filtering while cutting
    // relationship property projection disk usage in half.
    push_property_projection_definition(
        definitions,
        admission,
        PersistentPropertyProjectionDefinition {
            label_id: LabelId(rel_type.0),
            property: work.string(property)?,
            kind: PersistentPropertyProjectionKind::RelationshipEquality,
            complete: false,
        },
        work,
    )
}

impl GraphStore {
    #[doc(hidden)]
    pub fn begin_checkpoint_preparation(
        &self,
        catalog: &Catalog,
    ) -> Result<Option<CheckpointPreparation>> {
        self.ensure_usable()?;
        // A fenced handle refuses checkpoints before preparing anything (#2217).
        self.ensure_writes_allowed()?;
        if self.durable.is_none() {
            return Ok(None);
        }
        let mut source = self.checkpoint_source();
        if let Some(captured) = self.checkpoint_capture_started {
            source.checkpoint_capture_started = Some(captured);
        }
        Ok(Some(CheckpointPreparation {
            source,
            catalog: catalog.clone(),
            plan: PreparationPlan::default(),
            finished: false,
            bootstrap: None,
        }))
    }

    pub(super) fn mount_append_generation_for_recovery(&mut self) -> Result<()> {
        let Some(durable) = self.durable.as_ref() else {
            self.append_generation_reader = None;
            self.append_state = AppendState::default();
            return Ok(());
        };
        let Some(binding) = durable.append_generation_artifacts else {
            self.append_generation_reader = None;
            self.append_state = AppendState::default();
            return Ok(());
        };
        let (reader, watermarks) = AppendGenerationReader::open_with_watermarks(
            durable.root_path(),
            binding,
            self.append_publication_config,
        )
        .map_err(HawDBError::from_storage_error)?;
        self.append_state = AppendState::from_checkpoint_with_generated_order_watermarks(
            reader.manifest().schemas.clone(),
            watermarks,
            reader.generated_order_watermarks().clone(),
        )
        .map_err(HawDBError::from_storage_error)?;
        self.append_generation_reader = Some(reader);
        Ok(())
    }

    /// Retires process-local conflict stamps after validation owners advance.
    /// Read-only data pins do not hold unrelated conflict history alive.
    #[doc(hidden)]
    pub fn reclaim_version_history(&mut self) {
        // Exclusive store access prevents a new capture from this store;
        // Writable descendants inherit an already-live protection floor.
        // A later upgrade from an old read-only snapshot is fenced by the
        // version index's history floor before its writes can be published.
        let watermark = self
            .version_snapshot_pins
            .oldest_epoch()
            .unwrap_or_else(|| self.commit_epoch.saturating_add(1));
        self.version_index.prune_before(watermark);
    }

    pub fn checkpoint(&mut self, catalog: &Catalog) -> Result<()> {
        self.checkpoint_with_reader_epoch(catalog, None)
    }

    #[doc(hidden)]
    pub fn compact_relational_row_pages(
        &mut self,
        catalog: &Catalog,
        oldest_reader_commit_epoch: Option<u64>,
        config: RelationalRowPageCompactionConfig,
        task: &RuntimeTaskContext,
    ) -> Result<RelationalRowPageCompactionReport> {
        self.compact_relational_row_pages_admitted(
            catalog,
            oldest_reader_commit_epoch,
            config,
            task,
            None,
        )
    }

    /// [`Self::compact_relational_row_pages`] under an explicit admission
    /// the caller made before suspending the automatic owner (#2070); its
    /// ceiling is re-estimated on this store and raised when it grew. `None`
    /// admits here, when the store has a governor.
    #[doc(hidden)]
    pub fn compact_relational_row_pages_admitted(
        &mut self,
        catalog: &Catalog,
        oldest_reader_commit_epoch: Option<u64>,
        config: RelationalRowPageCompactionConfig,
        task: &RuntimeTaskContext,
        admission: Option<&mut crate::background::ExplicitCheckpointAdmission>,
    ) -> Result<RelationalRowPageCompactionReport> {
        let result = self.compact_relational_row_pages_inner(
            catalog,
            oldest_reader_commit_epoch,
            config,
            task,
            admission,
        );
        // Integrity and reopen-required capacity failures poison the handle; an
        // unconfirmed publication or a partly replaced sidecar fences writes (#2217).
        self.poison_on_storage_error(&result);
        result
    }

    /// The upfront governor admission requirement of a row-page compaction
    /// (#2099): the same 64 KiB owner charge plus checkpoint working-memory
    /// floor as ordinary explicit checkpoints. Transient buffers and
    /// materialized checkpoint sidecars are charged incrementally under the
    /// owner's memory controller rather than held unused in the owner charge,
    /// and an enabled columnar shadow acquires its own builder reservation
    /// after publication. Validates the configuration and the store first.
    #[doc(hidden)]
    pub fn relational_row_page_compaction_admission_bytes(
        &self,
        config: RelationalRowPageCompactionConfig,
    ) -> Result<u64> {
        self.ensure_usable()?;
        config
            .rewrite
            .validate()
            .map_err(row_compaction_publication_error)?;
        let durable = self.durable.as_ref().ok_or_else(|| {
            HawDBError::Storage(
                "relational row-page compaction requires durable storage".to_string(),
            )
        })?;
        if durable.read_only {
            return Err(HawDBError::ReadOnly {
                operation: "compact_relational_row_pages",
            });
        }
        Ok(crate::background::EXPLICIT_CHECKPOINT_WORKING_MEMORY_FLOOR_BYTES)
    }

    fn compact_relational_row_pages_inner(
        &mut self,
        catalog: &Catalog,
        oldest_reader_commit_epoch: Option<u64>,
        config: RelationalRowPageCompactionConfig,
        task: &RuntimeTaskContext,
        admission: Option<&mut crate::background::ExplicitCheckpointAdmission>,
    ) -> Result<RelationalRowPageCompactionReport> {
        self.ensure_usable()?;
        self.ensure_writes_allowed()?;
        row_compaction_checkpoint(task)?;
        let admitted_memory_bytes = self.relational_row_page_compaction_admission_bytes(config)?;
        let durable = self.durable.as_ref().expect("validated durable store");
        let materialized_sidecars = !self.canonical_base_out_of_core
            || !self.relational_state.canonical_row_metadata_only();
        // Explicit maintenance admission (#2070, #2099): a typed,
        // non-poisoning refusal with the shared 64 KiB owner charge; the
        // checkpoint working-memory floor and incremental allocations carry
        // the working memory.
        let caller_admitted = admission.is_some();
        let mut own_admission = None;
        let admission = self.explicit_compaction_admission(
            admission,
            &mut own_admission,
            crate::background::EXPLICIT_CHECKPOINT_OWNER_MEMORY_BYTES,
            task,
        )?;
        let admitted_task = admission.as_ref().map(|admission| admission.task());
        let task = admitted_task.as_ref().unwrap_or(task);
        let work = admission.as_ref().map_or_else(
            crate::background::CheckpointWorkContext::default,
            |admission| admission.work(),
        );
        let admitted = admission.is_some();
        if materialized_sidecars {
            let graph_bytes = if self.canonical_base_out_of_core {
                0
            } else {
                self.estimated_logical_record_bytes()
            };
            let materialized_estimate = graph_bytes
                .checked_add(self.relational_state.estimated_materialized_row_bytes())
                .ok_or_else(|| {
                    HawDBError::Storage(
                        "row-page checkpoint materialization estimate overflow".to_string(),
                    )
                })?;
            let limit = config.max_materialized_checkpoint_bytes.get();
            if materialized_estimate > limit {
                return Err(hawdb_core::ResourceBudgetError {
                    resource: hawdb_core::ResourceBudgetKind::MemoryBytes,
                    scope: hawdb_core::ResourceBudgetScope::Operator,
                    owner: "relational row-page compaction".to_string(),
                    memory_class: Some(hawdb_core::MemoryClass::MaterializedCheckpointSidecars),
                    requested: materialized_estimate,
                    used: 0,
                    budget: limit,
                    budget_option: hawdb_core::ResourceBudgetOption::RelationalRowPageCompactionConfigMaxMaterializedCheckpointBytes,
                    message: format!(
                        "row-page compaction exceeds its materialized checkpoint allowance: \
                         estimated {materialized_estimate} bytes exceeds limit {limit} bytes \
                         (RelationalRowPageCompactionConfig.max_materialized_checkpoint_bytes)"
                    ),
                    retryable: false,
                }
                .into());
            }
        }
        row_compaction_checkpoint(task)?;
        let prepared = self
            .prepare_explicit_maintenance_checkpoint(
                &work,
                admitted,
                "relational row-page compaction",
                |store, work| {
                    store.prepare_checkpoint_with_maintenance_controlled(
                        catalog,
                        DerivedArtifactBuildConfig::default(),
                        None,
                        Some(RelationalRowCompactionCheckpoint {
                            config,
                            admitted_memory_bytes,
                            task,
                        }),
                        work,
                    )
                },
            )?
            .ok_or_else(|| {
                HawDBError::Storage(
                    "row-page compaction did not prepare a durable checkpoint".to_string(),
                )
            })?;
        if let Err(error) = row_compaction_checkpoint(task) {
            if let Some(dir_gen) = prepared.staged_migrated_dir_gen {
                let _ =
                    fs::remove_file(durable.root_path().join(
                        hawdb_storage::relational::relational_row_page_dir_blocks_file(dir_gen),
                    ));
            }
            durable.discard_prepared_checkpoint(prepared.generation, &prepared.staging_path)?;
            return Err(error);
        }
        let report = prepared
            .relational_row_compaction_report
            .clone()
            .expect("row-page compaction preparation includes its report");
        // No pre-admitted columnar shadow (#2070, #2099): defer the shadow's
        // own non-waiting reservation until the maintenance permit's CPU and
        // I/O slots are released so a 1-slot governor can still publish it.
        let shadow_deferred =
            admitted && self.columnar_shadow.enabled && self.runtime_governor.is_some();
        self.publish_prepared_checkpoint_with_shadow_admission(
            prepared,
            oldest_reader_commit_epoch,
            shadow_deferred.then(ColumnarShadowAdmission::deferred),
        )?;
        if let Some(admission) = admission {
            admission.release_unused_floor();
        }
        if shadow_deferred && !caller_admitted {
            drop(own_admission);
            self.record_columnar_shadow_checkpoint(report.source_commit_epoch, None);
        }
        Ok(report)
    }

    #[doc(hidden)]
    pub fn compact_relational_overflow(
        &mut self,
        catalog: &Catalog,
        oldest_reader_commit_epoch: Option<u64>,
        config: RelationalOverflowCompactionConfig,
        task: &RuntimeTaskContext,
    ) -> Result<RelationalOverflowCompactionReport> {
        self.compact_relational_overflow_admitted(
            catalog,
            oldest_reader_commit_epoch,
            config,
            task,
            None,
        )
    }

    /// [`Self::compact_relational_overflow`] under an explicit admission the
    /// caller made before suspending the automatic owner (#2070); see
    /// [`Self::compact_relational_row_pages_admitted`].
    #[doc(hidden)]
    pub fn compact_relational_overflow_admitted(
        &mut self,
        catalog: &Catalog,
        oldest_reader_commit_epoch: Option<u64>,
        config: RelationalOverflowCompactionConfig,
        task: &RuntimeTaskContext,
        admission: Option<&mut crate::background::ExplicitCheckpointAdmission>,
    ) -> Result<RelationalOverflowCompactionReport> {
        let result = self.compact_relational_overflow_inner(
            catalog,
            oldest_reader_commit_epoch,
            config,
            task,
            admission,
        );
        // Integrity and reopen-required capacity failures poison the handle; an
        // unconfirmed publication or a partly replaced sidecar fences writes (#2217).
        self.poison_on_storage_error(&result);
        result
    }

    fn compact_relational_overflow_inner(
        &mut self,
        catalog: &Catalog,
        oldest_reader_commit_epoch: Option<u64>,
        config: RelationalOverflowCompactionConfig,
        task: &RuntimeTaskContext,
        admission: Option<&mut crate::background::ExplicitCheckpointAdmission>,
    ) -> Result<RelationalOverflowCompactionReport> {
        self.ensure_usable()?;
        self.ensure_writes_allowed()?;
        task.checkpoint().map_err(HawDBError::RuntimeTaskStopped)?;
        let durable = self.durable.as_ref().ok_or_else(|| {
            HawDBError::Storage(
                "relational overflow compaction requires durable storage".to_string(),
            )
        })?;
        if durable.read_only {
            return Err(HawDBError::ReadOnly {
                operation: "compact_relational_overflow",
            });
        }
        let admitted_memory_bytes = config.admission_bytes()?;
        // Explicit maintenance admission (#2070): a typed, non-poisoning
        // refusal; the fixed compaction allowance is the owner charge.
        let mut own_admission = None;
        let admission = self.explicit_compaction_admission(
            admission,
            &mut own_admission,
            admitted_memory_bytes,
            task,
        )?;
        let admitted_task = admission.as_ref().map(|admission| admission.task());
        let task = admitted_task.as_ref().unwrap_or(task);
        let work = admission.as_ref().map_or_else(
            crate::background::CheckpointWorkContext::default,
            |admission| admission.work(),
        );
        let generation = durable.next_checkpoint_generation()?;
        let (references, scan) =
            self.collect_exact_relational_overflow_closure(generation, config, task)?;
        task.checkpoint().map_err(HawDBError::RuntimeTaskStopped)?;
        let prepared = self
            .prepare_explicit_maintenance_checkpoint(
                &work,
                admission.is_some(),
                "relational overflow compaction",
                |store, work| {
                    store.prepare_checkpoint_with_maintenance_controlled(
                        catalog,
                        DerivedArtifactBuildConfig::default(),
                        Some(ExactRelationalOverflowCheckpoint {
                            references: &references,
                            scan,
                            admitted_memory_bytes,
                            max_rewrite_bytes: config.max_rewrite_bytes,
                            task,
                        }),
                        None,
                        work,
                    )
                },
            )?
            .ok_or_else(|| {
                HawDBError::Storage(
                    "relational overflow compaction did not prepare a durable checkpoint"
                        .to_string(),
                )
            })?;
        let report = prepared
            .relational_overflow_compaction_report
            .clone()
            .ok_or_else(|| {
                HawDBError::StorageIntegrity(
                    "relational overflow compaction checkpoint lost its report".to_string(),
                )
            })?;
        self.publish_prepared_checkpoint(prepared, oldest_reader_commit_epoch)?;
        if let Some(admission) = &admission {
            admission.release_unused_floor();
        }
        Ok(report)
    }

    pub fn backup_to(
        &mut self,
        catalog: &Catalog,
        destination: impl AsRef<Path>,
    ) -> Result<StorageBackupReport> {
        self.backup_to_admitted(catalog, destination, None)
    }

    /// [`Self::backup_to`] whose checkpoint runs under an explicit
    /// maintenance admission the caller made before suspending the
    /// automatic owner (#2070); its ceiling is re-estimated on this store and
    /// raised when it grew. `None` runs it unadmitted, as before.
    #[doc(hidden)]
    pub fn backup_to_admitted(
        &mut self,
        catalog: &Catalog,
        destination: impl AsRef<Path>,
        admission: Option<&mut crate::background::ExplicitCheckpointAdmission>,
    ) -> Result<StorageBackupReport> {
        if self.durable.is_none() {
            return Err(HawDBError::Storage(
                "an in-memory database cannot create a durable backup".to_string(),
            ));
        }
        match admission {
            None => self.checkpoint(catalog)?,
            Some(admission) => {
                self.refresh_explicit_checkpoint_ceiling(admission)?;
                match self.prepare_explicit_checkpoint(
                    catalog,
                    &admission.work(),
                    "backup checkpoint",
                )? {
                    Some(prepared) => self.publish_prepared_checkpoint(prepared, None)?,
                    None => self.reclaim_version_history(),
                }
                // Published: the copy below charges incrementally.
                admission.release_unused_floor();
            }
        }
        self.durable
            .as_ref()
            .expect("durable store must exist after checkpoint")
            .backup_to(destination.as_ref())
    }

    pub fn scrub_storage(&mut self) -> Result<StorageScrubReport> {
        self.ensure_usable()?;
        let durable = self.durable.as_ref().ok_or_else(|| {
            HawDBError::Storage("an in-memory database has no durable storage to scrub".to_string())
        })?;
        let result = durable.scrub_storage();
        if result.is_err() {
            self.integrity_poisoned.store(true, AtomicOrdering::Release);
        }
        result
    }

    pub fn checkpoint_with_reader_epoch(
        &mut self,
        catalog: &Catalog,
        oldest_reader_commit_epoch: Option<u64>,
    ) -> Result<()> {
        self.checkpoint_with_reader_epoch_and_build_config(
            catalog,
            oldest_reader_commit_epoch,
            DerivedArtifactBuildConfig::default(),
        )
    }

    pub(super) fn checkpoint_with_reader_epoch_and_build_config(
        &mut self,
        catalog: &Catalog,
        oldest_reader_commit_epoch: Option<u64>,
        build_config: DerivedArtifactBuildConfig,
    ) -> Result<()> {
        // A fenced handle refuses checkpoints before preparing anything (#2217).
        self.ensure_writes_allowed()?;
        let Some(prepared) = self.prepare_checkpoint_with_build_config(catalog, build_config)?
        else {
            self.reclaim_version_history();
            return Ok(());
        };
        self.publish_prepared_checkpoint(prepared, oldest_reader_commit_epoch)
    }

    #[doc(hidden)]
    pub fn checkpoint_source(&self) -> Self {
        let captured_at = std::time::Instant::now();
        // Checkpoints read data and replay WAL without validating MVCC writes.
        // Avoid pinning `version_snapshot_pins` so foreground commits keep
        // taking the constant-size baseline instead of cloning full version
        // pages for the duration of background preparation (#2163).
        let mut source = self.snapshot_for_read();
        source.checkpoint_capture_started = Some(captured_at);
        source.durable = self.durable.clone();
        if let Some(durable) = &mut source.durable
            && durable.wal_append_owner.is_none()
        {
            durable.wal_append_file = None;
        }
        source
    }

    #[doc(hidden)]
    pub fn prepare_checkpoint(&self, catalog: &Catalog) -> Result<Option<PreparedCheckpoint>> {
        self.prepare_checkpoint_with_build_config(catalog, DerivedArtifactBuildConfig::default())
    }

    /// Captures and reframes the committed suffix into the prepared generation.
    /// Call on a checkpoint source captured under the writer, while retaining
    /// the checkpoint coordinator. This does not publish a selector or change
    /// the authoritative WAL. Runtime rebasing and final identity validation
    /// are required before publication.
    #[doc(hidden)]
    pub fn prepare_checkpoint_wal_tail(
        &self,
        prepared: &PreparedCheckpoint,
    ) -> Result<CheckpointWalTail> {
        self.ensure_usable()?;
        let durable = self.durable.as_ref().ok_or_else(|| {
            HawDBError::Storage("checkpoint WAL suffix requires durable storage".into())
        })?;
        durable.prepare_checkpoint_wal_tail(prepared, self.commit_epoch)
    }

    /// Plans and admits an explicit checkpoint on this store (#2070): a scan
    /// of this store estimates the working ceiling (under a small Foreground
    /// planning admission when `planning_admission`, otherwise with no permit
    /// of its own), then Foreground maintenance with `owner_memory_bytes`
    /// plus the checkpoint working-memory floor up front is admitted. When
    /// they exceed the governor's memory capacity the call is refused before
    /// planning with a non-retryable `RuntimeAdmissionRefused`, holding
    /// nothing. Call it on an owned snapshot, holding no lock and no
    /// automatic checkpoint suspension: both admissions may wait under
    /// `task`'s policy.
    #[doc(hidden)]
    pub fn admit_explicit_checkpoint(
        &self,
        governor: &hawdb_qos::RuntimeGovernor,
        owner_memory_bytes: u64,
        blocking: bool,
        planning_admission: bool,
        task: &RuntimeTaskContext,
        wait: hawdb_core::RuntimeAdmissionWait,
    ) -> Result<crate::background::ExplicitCheckpointAdmission> {
        if let Some(refusal) =
            crate::background::explicit_checkpoint_floor_refusal(governor, owner_memory_bytes)
        {
            return Err(refusal);
        }
        let ceiling = if planning_admission {
            let planning = crate::background::admit_explicit_maintenance(
                governor,
                crate::background::EXPLICIT_CHECKPOINT_PLANNING_MEMORY_BYTES,
                0,
                crate::background::EXPLICIT_CHECKPOINT_PLANNING_MEMORY_BYTES,
                false,
                task,
                wait,
            )?;
            self.estimate_explicit_checkpoint_memory(&crate::background::explicit_work_task(
                &planning,
            ))?
        } else {
            self.estimate_explicit_checkpoint_memory(task)?
        };
        // The floor is admitted with the owner charge (#2081): other work
        // cannot crowd out the checkpoint's fixed working memory once it
        // starts.
        let owner = crate::background::admit_explicit_maintenance(
            governor,
            owner_memory_bytes,
            crate::background::EXPLICIT_CHECKPOINT_FLOOR_BEYOND_OWNER_BYTES,
            ceiling,
            blocking,
            task,
            wait,
        )?;
        Ok(crate::background::ExplicitCheckpointAdmission::new(
            owner, ceiling,
        ))
    }

    /// Re-estimates the working ceiling on this (fresh) source and raises
    /// the admitted owner's ceiling when the source grew since planning
    /// (#2070). No new admission: each charge is still admitted against the
    /// governor. Returns whether the ceiling was raised.
    #[doc(hidden)]
    pub fn refresh_explicit_checkpoint_ceiling(
        &self,
        admission: &mut crate::background::ExplicitCheckpointAdmission,
    ) -> Result<bool> {
        let estimate = self.estimate_explicit_checkpoint_memory(&admission.task())?;
        Ok(admission.raise_working_ceiling(estimate))
    }

    /// Estimates an explicit checkpoint's working ceiling. The scan keeps
    /// only scalar totals and charges no memory; `task` supplies its
    /// cancellation and deadline. The estimate is a ceiling, not a
    /// reservation.
    #[doc(hidden)]
    pub fn estimate_explicit_checkpoint_memory(&self, task: &RuntimeTaskContext) -> Result<u64> {
        let work = crate::background::CheckpointWorkContext::new(task.clone());
        crate::background::classify_explicit_checkpoint(
            &work,
            "explicit checkpoint planner",
            |work| self.checkpoint_candidate_admission_bytes_with_work_context(work),
        )
    }

    /// Prepares an explicit checkpoint whose allocations are charged to
    /// `work` (an explicit maintenance admission). A refused charge is the
    /// typed `ResourceBudgetExceeded` owned by `owner`, never poisoning.
    #[doc(hidden)]
    pub fn prepare_explicit_checkpoint(
        &self,
        catalog: &Catalog,
        work: &crate::background::CheckpointWorkContext,
        owner: &str,
    ) -> Result<Option<PreparedCheckpoint>> {
        self.prepare_explicit_maintenance_checkpoint(work, true, owner, |store, work| {
            store.prepare_checkpoint_with_work_context(catalog, work)
        })
    }

    fn prepare_explicit_maintenance_checkpoint(
        &self,
        work: &crate::background::CheckpointWorkContext,
        admitted: bool,
        owner: &str,
        prepare: impl FnOnce(
            &Self,
            &crate::background::CheckpointWorkContext,
        ) -> Result<Option<PreparedCheckpoint>>,
    ) -> Result<Option<PreparedCheckpoint>> {
        if !admitted {
            return prepare(self, work);
        }
        crate::background::classify_explicit_checkpoint(work, owner, |work| prepare(self, work))
    }

    /// The explicit admission of a compaction (#2070). A caller admission
    /// (made before the automatic owner was suspended) has its ceiling
    /// re-estimated on this store and raised if it grew; otherwise, with a
    /// governor, this store plans and admits now into `own`. `None` without a
    /// governor.
    fn explicit_compaction_admission<'a>(
        &self,
        admission: Option<&'a mut crate::background::ExplicitCheckpointAdmission>,
        own: &'a mut Option<crate::background::ExplicitCheckpointAdmission>,
        owner_memory_bytes: u64,
        task: &RuntimeTaskContext,
    ) -> Result<Option<&'a mut crate::background::ExplicitCheckpointAdmission>> {
        if let Some(admission) = admission {
            self.refresh_explicit_checkpoint_ceiling(admission)?;
            return Ok(Some(admission));
        }
        let Some(governor) = self.explicit_maintenance_governor() else {
            return Ok(None);
        };
        let wait = crate::background::explicit_maintenance_wait(task);
        // A storage-level caller owns the invariant: hold no runtime guard or suspension while this waits (#2070).
        *own = Some(self.admit_explicit_checkpoint(
            &governor,
            owner_memory_bytes,
            false,
            true,
            task,
            wait,
        )?);
        Ok(own.as_mut())
    }

    fn prepare_checkpoint_with_build_config(
        &self,
        catalog: &Catalog,
        build_config: DerivedArtifactBuildConfig,
    ) -> Result<Option<PreparedCheckpoint>> {
        self.prepare_checkpoint_with_maintenance(catalog, build_config, None, None)
    }

    fn prepare_checkpoint_with_maintenance(
        &self,
        catalog: &Catalog,
        build_config: DerivedArtifactBuildConfig,
        exact_overflow: Option<ExactRelationalOverflowCheckpoint<'_>>,
        row_compaction: Option<RelationalRowCompactionCheckpoint<'_>>,
    ) -> Result<Option<PreparedCheckpoint>> {
        self.prepare_checkpoint_with_maintenance_controlled(
            catalog,
            build_config,
            exact_overflow,
            row_compaction,
            &crate::background::CheckpointWorkContext::default(),
        )
    }

    /// Returns the legacy `SKRPGM02..=05` row-page root reader for writable
    /// stores that still need background migration to `SKRPGM06`. Always
    /// returns `Ok(None)` on read-only, non-durable, or already-migrated stores.
    #[doc(hidden)]
    pub fn open_row_page_dir_migration_source(
        &self,
    ) -> Result<
        Option<(
            PathBuf,
            hawdb_storage::relational::RelationalRowPageRootReader,
            hawdb_storage::relational::RelationalRowPagePublicationConfig,
        )>,
    > {
        let Some(durable) = self.durable.as_ref() else {
            return Ok(None);
        };
        if durable.read_only
            || durable.relational_row_generation_artifacts.is_none()
            || durable.relational_row_dir_chunked == Some(true)
        {
            return Ok(None);
        }
        // Background migration probes must not consume foreground descriptor
        // capacity or increment foreground budget rejections under strict limits.
        let _internal = durable.file_descriptor_context().internal_operation()?;
        let Some(overflow) = durable
            .relational_overflow_generation_artifacts
            .map(|_| durable.open_bound_relational_overflow())
            .transpose()?
        else {
            return Ok(None);
        };
        let row_root =
            durable.open_bound_relational_row_pages_with_work_context(&overflow, None)?;
        if !hawdb_storage::relational::RowPageDirMigrator::needs_migration(row_root.manifest()) {
            return Ok(None);
        }
        let config =
            super::relational_row_pages::canonical_row_publication_config(durable.root_path());
        Ok(Some((durable.root_path().to_path_buf(), row_root, config)))
    }

    #[doc(hidden)]
    pub fn prepare_checkpoint_with_work_context(
        &self,
        catalog: &Catalog,
        work: &crate::background::CheckpointWorkContext,
    ) -> Result<Option<PreparedCheckpoint>> {
        self.prepare_checkpoint_with_maintenance_controlled(
            catalog,
            DerivedArtifactBuildConfig::default(),
            None,
            None,
            work,
        )
    }

    fn prepare_checkpoint_with_maintenance_controlled(
        &self,
        catalog: &Catalog,
        build_config: DerivedArtifactBuildConfig,
        exact_overflow: Option<ExactRelationalOverflowCheckpoint<'_>>,
        row_compaction: Option<RelationalRowCompactionCheckpoint<'_>>,
        work: &crate::background::CheckpointWorkContext,
    ) -> Result<Option<PreparedCheckpoint>> {
        let _descriptor_operation = self.internal_descriptor_operation()?;
        let result = self
            .prepare_checkpoint_with_maintenance_inner(
                catalog,
                build_config,
                exact_overflow,
                row_compaction,
                work,
                &mut PreparationPlan::default(),
            )
            .map_err(downgrade_checkpoint_preparation_disk_capacity_error);
        self.poison_on_storage_error(&result);
        result
    }

    fn prepare_checkpoint_with_maintenance_inner(
        &self,
        catalog: &Catalog,
        build_config: DerivedArtifactBuildConfig,
        exact_overflow: Option<ExactRelationalOverflowCheckpoint<'_>>,
        row_compaction: Option<RelationalRowCompactionCheckpoint<'_>>,
        work: &crate::background::CheckpointWorkContext,
        plan: &mut PreparationPlan,
    ) -> Result<Option<PreparedCheckpoint>> {
        let Some(durable) = self.durable.as_ref() else {
            return Ok(None);
        };
        work.checkpoint().map_err(HawDBError::from_storage_error)?;
        // Charge attribution only (#2081 follow-up); never changes a charge.
        let charge_stage = crate::background::CheckpointChargeScope::enter(
            crate::background::CheckpointChargeSource::Projection,
        );
        let reused_graph = durable.reusable_graph_bundle(
            catalog,
            self.property_projection_change_commit_epoch,
            build_config,
        );
        let reused_graph_data = reused_graph.map(|bundle| bundle.data).or_else(|| {
            durable.reusable_graph_data(catalog, self.graph_data_change_commit_epoch, build_config)
        });
        let reused_adjacency = reused_graph.map(|bundle| bundle.adjacency).or_else(|| {
            durable.reusable_adjacency(catalog, self.adjacency_change_commit_epoch, build_config)
        });
        let estimated_record_bytes = self.estimated_logical_record_bytes();
        let checkpoint_out_of_core = match self.residency_mode {
            StorageResidencyMode::Materialized => false,
            StorageResidencyMode::OutOfCore => true,
            StorageResidencyMode::Auto => {
                self.canonical_base_out_of_core
                    || estimated_record_bytes > self.auto_materialize_checkpoint_bytes
            }
        };
        if plan.projected.is_none() {
            let projected = if checkpoint_out_of_core {
                (
                    None,
                    crate::projection::artifact::CheckpointProjectedGraphRoot::empty(work)?,
                )
            } else {
                let encoded = encode_projected_graph_artifacts_with_work_context(
                    catalog,
                    self,
                    self.next_projection_epoch(),
                    work,
                )?;
                let (_, artifacts) = hawdb_storage::projection::artifact::decode_projected_graph_artifacts_with_work_context(
                &encoded, work,
            )?;
                (Some(encoded), artifacts.into_root(work)?)
            };
            plan.memory_owner = Some(work.clone());
            plan.projected = Some(projected);
        }
        if plan.source_scan.is_none() {
            let source_scan_projection = (!checkpoint_out_of_core)
                .then(|| {
                    source_scan::build_with_pinned_nodes(
                        self.commit_epoch,
                        catalog.label_id("Source"),
                        &self.nodes,
                        work,
                    )
                })
                .transpose()?;
            plan.source_scan = Some(source_scan_projection);
        }
        let publish_projected_graph_artifacts = plan
            .projected
            .as_ref()
            .expect("completed projection plan")
            .0
            .is_some();
        let property_projection_records = self.canonical_base.as_ref().filter(|_| reused_graph.is_none()).map(|_| {
            let nodes = self
                .checkpoint_node_records_owned(work)?
                        .checkpoint_steps()
                .inspect(|record| self.poison_on_storage_error(record))
                .map(|record| {
                    record
                        .map(|record| record.map(crate::property_projection::CheckpointPropertyProjectionRecord::Node))
                        .map_err(|error| {
                            hawdb_storage::property_projection::PersistentPropertyProjectionError::Source(
                                error.to_string(),
                            )
                        })
                });
            let relationships = self
                .checkpoint_relationship_records_owned(work)?
                        .checkpoint_steps()
                .inspect(|record| self.poison_on_storage_error(record))
                .map(|record| {
                    record
                        .map(|record| record.map(crate::property_projection::CheckpointPropertyProjectionRecord::Relationship))
                        .map_err(|error| {
                            hawdb_storage::property_projection::PersistentPropertyProjectionError::Source(
                                error.to_string(),
                            )
                        })
                });
            Ok::<_, HawDBError>(nodes.chain(relationships))
        }).transpose()?;
        // This inventory outlives both the definitions passed to the builder
        // and the temporary borrowed relationship-key tree. Admission precedes
        // each exact string/vector capacity and each bounded tree insertion.
        let definition_memory = crate::background::CheckpointDecodeContext {
            work: work.clone(),
            memory: std::cell::RefCell::default(),
        };
        let mut property_projection_definitions = Vec::new();
        let mut property_projection_definition_admission = ProjectionDefinitionAdmission {
            admission: PersistentPropertyProjectionDefinitionAdmission::new(
                build_config.property_projection,
            ),
            refusals: &durable.property_projection_budget_refusals,
        };
        if reused_graph.is_none() {
            for index in catalog.property_indexes() {
                let kind = match index.kind {
                    IndexKind::Equality => PersistentPropertyProjectionKind::Equality,
                    IndexKind::Range => PersistentPropertyProjectionKind::Range,
                    IndexKind::FullText => PersistentPropertyProjectionKind::FullText,
                };
                push_property_projection_definition(
                    &mut property_projection_definitions,
                    &mut property_projection_definition_admission,
                    PersistentPropertyProjectionDefinition {
                        label_id: index.label_id,
                        property: definition_memory.string(&index.property)?,
                        kind,
                        complete: false,
                    },
                    &definition_memory,
                )?;
            }
            for index in catalog.composite_property_indexes() {
                let property = crate::property_projection::persistent_composite_property_identity_with_work_context(
                &index.properties,
                &definition_memory,
            ).map_err(HawDBError::from_storage_error)?;
                push_property_projection_definition(
                    &mut property_projection_definitions,
                    &mut property_projection_definition_admission,
                    PersistentPropertyProjectionDefinition {
                        label_id: index.label_id,
                        property,
                        kind: PersistentPropertyProjectionKind::CompositeEquality,
                        complete: false,
                    },
                    &definition_memory,
                )?;
            }
            let mut relationship_property_definitions = BTreeSet::new();
            // MapMemory's String plus RelTypeId payload conservatively covers this
            // borrowed (RelTypeId, &str) key without duplicating property strings.
            let mut relationship_definition_memory =
                crate::projection::predicate_checkpoint::decode::MapMemory::<RelTypeId>::default();
            for (rel_type, property, _) in self.relationship_property_index.keys() {
                let key = (*rel_type, property.as_ref());
                let unit = work.start_unit().map_err(HawDBError::from_storage_error)?;
                let new = !relationship_property_definitions.contains(&key);
                if new {
                    relationship_definition_memory.before_insert(
                        relationship_property_definitions.len(),
                        &definition_memory,
                    )?;
                    relationship_property_definitions.insert(key);
                }
                unit.finish();
                if new {
                    push_relationship_property_projection_definitions(
                        &mut property_projection_definitions,
                        &mut property_projection_definition_admission,
                        *rel_type,
                        property,
                        &definition_memory,
                    )?;
                }
            }
            if let Some(projection) = &self.persistent_property_projection {
                for definition in &projection.manifest().definitions {
                    let key = (
                        RelTypeId(definition.label_id.0),
                        definition.property.as_str(),
                    );
                    let unit = work.start_unit().map_err(HawDBError::from_storage_error)?;
                    let new = matches!(
                        definition.kind,
                        PersistentPropertyProjectionKind::RelationshipEquality
                            | PersistentPropertyProjectionKind::RelationshipRange
                    ) && !relationship_property_definitions.contains(&key);
                    if new {
                        relationship_definition_memory.before_insert(
                            relationship_property_definitions.len(),
                            &definition_memory,
                        )?;
                        relationship_property_definitions.insert(key);
                    }
                    unit.finish();
                    if new {
                        push_relationship_property_projection_definitions(
                            &mut property_projection_definitions,
                            &mut property_projection_definition_admission,
                            RelTypeId(definition.label_id.0),
                            &definition.property,
                            &definition_memory,
                        )?;
                    }
                }
            }
        }

        let adjacency_relationships = self
            .canonical_base
            .as_ref()
            .filter(|_| reused_adjacency.is_none())
            .map(|_| {
                Ok::<_, HawDBError>(
                    self.checkpoint_relationship_records_owned(work)?
                        .checkpoint_steps()
                        .inspect(|record| self.poison_on_storage_error(record))
                        .map(|record| {
                            record.map_err(|error| {
                                hawdb_storage::canonical_adjacency::CanonicalAdjacencyError::Source(
                                    error.to_string(),
                                )
                            })
                        }),
                )
            })
            .transpose()?;
        let commit_epoch = self.commit_epoch;
        let checkpoint_statistics = if reused_graph.is_some() {
            let basic = self
                .basic_statistics
                .materialize_with_work_context(self.commit_epoch, work)
                .map_err(HawDBError::from_storage_error)?;
            hawdb_storage::statistics::checkpoint::clone_retained_with_index_samples_and_work_context(
                &self.checkpoint_statistics, self.checkpoint_statistics.index_samples.iter(), catalog, basic, work,
            ).map_err(HawDBError::from_storage_error)?
        } else if checkpoint_out_of_core && !self.canonical_base_out_of_core {
            let basic = self
                .basic_statistics
                .materialize_with_work_context(self.commit_epoch, work)
                .map_err(HawDBError::from_storage_error)?;
            let mut statistics = graph_statistics_from_basic(basic, false);
            statistics.index_samples =
                hawdb_storage::statistics::checkpoint::index_samples_with_work_context(
                    catalog,
                    &self.property_index,
                    &self.composite_property_index,
                    work,
                )
                .map_err(HawDBError::from_storage_error)?;
            statistics
        } else {
            self.checkpoint_statistics_with_work_context(catalog, work)?
        };
        if plan.stage.is_none() {
            let generation = durable.next_checkpoint_generation()?;
            let unpublished = if self.checkpoint_block_mode
                == crate::config::CheckpointBlockMode::Block
                || durable.checkpoint_block_manifest.is_some()
            {
                self.branch_root_pin
                    .as_ref()
                    .map(|pin| {
                        crate::immutable_object::BlockWork(Some(work)).block(
                            HawDBError::from_storage_error,
                            || {
                                pin.registry().unpublished().map_err(|error| {
                                    if error.kind() == std::io::ErrorKind::WouldBlock {
                                        HawDBError::from_storage_error(work.record_failure(
                                            crate::background::CheckpointWorkError::Contended(
                                                "unpublished checkpoint root custody",
                                            ),
                                        ))
                                    } else {
                                        HawDBError::from_storage_error(error)
                                    }
                                })
                            },
                        )
                    })
                    .transpose()?
            } else {
                None
            };
            let (path, staging_lease) = if let Some(slot) = plan.staging_slot.as_ref() {
                let (path, lease) = durable::StagedDirectoryLease::create_with(slot, || {
                    durable.prepare_checkpoint_staging(generation)
                })?;
                (path, Some(lease))
            } else {
                (durable.prepare_checkpoint_staging(generation)?, None)
            };
            plan.stage = Some(PreparationStage {
                durable: durable.clone(),
                generation,
                path,
                armed: true,
                clear_row_dir_migrate: false,
                staged_migrated_dir_gen: None,
                relational_row_dir_chunked: None,
                unpublished,
                staging_lease,
            });
        }
        let stage = plan.stage.as_ref().expect("owned preparation generation");
        let generation = stage.generation;
        let staging_path = stage.path.clone();
        let prepared = work.classify(|work| {
            work.checkpoint().map_err(HawDBError::from_storage_error)?;
            #[cfg(test)]
            eprintln!("bounded-preparation-stage append-start");
            charge_stage.switch(crate::background::CheckpointChargeSource::Artifacts);
            if plan.append_report.is_none() {
                let append_rows = self.append_state.checkpoint_rows_with_work_context(
                    self.append_publication_config.segment.max_rows, work,
                ).map_err(HawDBError::from_storage_error)?;
                plan.append_report = Some(AppendPublisher::publish_checkpoint_with_work_context(
                    hawdb_storage::append_table::AppendCheckpointPublicationRequest {
                        directory: durable.root_path(), generation, source_commit_epoch: commit_epoch,
                        previous: self.append_generation_reader.as_ref(),
                        state: AppendPublicationState::new(self.append_state.schemas(), self.append_state.generated_order_watermarks()),
                        rows: &append_rows, config: self.append_publication_config,
                    }, work,
                ).map_err(HawDBError::from_storage_error)?);
            }
            let append_report = plan.append_report.as_ref().expect("completed append publication");
            if plan.append_reader.is_none() {
                plan.append_reader = Some(AppendGenerationReader::open_bound_with_work_context(
                    durable.root_path(), append_report.generation_artifacts, self.append_publication_config, work,
                ).map_err(HawDBError::from_storage_error)?);
            }
            charge_stage.switch(crate::background::CheckpointChargeSource::Projection);
            if let Some(encoded) = plan
                .projected
                .as_ref()
                .expect("completed projection plan")
                .0
                .as_deref()
            {
                durable.write_projected_graph_artifacts_to_with_work_context(
                    &staging_path.join(PROJECTED_GRAPHS_FILE),
                    encoded,
                    work,
                )?;
            }
            #[cfg(test)]
            eprintln!("bounded-preparation-stage source-write-start");
            if plan.source_publication.is_none() {
                plan.source_publication = Some(plan
                .source_scan
                .as_mut()
                .expect("completed source-scan plan")
                .as_mut()
                .map(|projection| {
                    let preparation = plan
                        .source_write
                        .get_or_insert_with(|| source_scan::SourceScanWritePreparation::new(work));
                    source_scan::write_with_preparation(
                        &staging_path,
                        projection,
                        preparation,
                        work,
                    )
                })
                .transpose()?);
            }
            let source_scan_publication = plan.source_publication.expect("completed Source publication");
            #[cfg(test)]
            eprintln!("bounded-preparation-stage canonical-start");
            charge_stage.switch(crate::background::CheckpointChargeSource::CanonicalWriter);
            let mut checkpoint_block_manifest = reused_graph_data
                .and_then(|data| data.checkpoint_block_manifest);
            let (canonical_manifest_artifact, property_spill_manifest_artifact) =
                if let Some(data) = reused_graph_data {
                    (data.canonical_manifest, data.property_spill_manifest)
                } else {
                    if plan.canonical.is_none() {
                        plan.canonical = Some(CanonicalPreparationState::new(self, durable, generation));
                    }
                    let canonical = plan.canonical.as_mut().expect("created canonical preparation");
                    let advance = canonical.advance(durable, work)?;
                    checkpoint_block_manifest = canonical.block_manifest();
                    advance
                };
            #[cfg(test)]
            eprintln!("bounded-preparation-stage adjacency-start");
            charge_stage.switch(crate::background::CheckpointChargeSource::Artifacts);
            if plan.adjacency.is_none() {
                plan.adjacency = Some(if let Some(adjacency) = reused_adjacency { adjacency } else { match adjacency_relationships {
                Some(relationships) => durable.write_canonical_adjacency(
                    relationships,
                    generation,
                    commit_epoch,
                    build_config.adjacency,
                    work,
                )?,
                None => durable.write_canonical_adjacency(
                    self.relationships.values().map(Some).map(Ok),
                    generation,
                    commit_epoch,
                    build_config.adjacency,
                    work,
                )?,
            }});
            }
            let canonical_adjacency_artifacts = plan.adjacency.expect("completed adjacency publication");
            #[cfg(test)]
            eprintln!("bounded-preparation-stage property-projection-start");
            if plan.property_projection.is_none() {
                plan.property_projection = Some(if let Some(bundle) = reused_graph { bundle.property_projection_manifest } else { match property_projection_records {
                Some(records) => {
                    let reuse = if let Some(previous) = self
                        .persistent_property_projection
                        .as_ref()
                        .filter(|previous| !previous.is_poisoned())
                    {
                        let dirty_node_labels = if self.node_tombstones.is_empty() {
                            let mut dirty = BTreeSet::new();
                            for node in self.nodes.values() {
                                let unit =
                                    work.start_unit().map_err(HawDBError::from_storage_error)?;
                                dirty.extend(node.labels.iter().copied());
                                unit.finish();
                            }
                            Some(dirty)
                        } else {
                            None
                        };
                        let dirty_rel_types = if self.relationship_tombstones.is_empty() {
                            let mut dirty = BTreeSet::new();
                            for relationship in self.relationships.values() {
                                let unit =
                                    work.start_unit().map_err(HawDBError::from_storage_error)?;
                                dirty.insert(relationship.rel_type);
                                unit.finish();
                            }
                            Some(dirty)
                        } else {
                            None
                        };
                        let mut reusable_definitions = BTreeSet::new();
                        for definition in &property_projection_definitions {
                            let unit =
                                work.start_unit().map_err(HawDBError::from_storage_error)?;
                            let clean = previous.manifest().supports(
                                definition.label_id,
                                &definition.property,
                                definition.kind,
                            ) && match definition.kind {
                                PersistentPropertyProjectionKind::Equality
                                | PersistentPropertyProjectionKind::Range
                                | PersistentPropertyProjectionKind::FullText
                                | PersistentPropertyProjectionKind::CompositeEquality => {
                                    dirty_node_labels
                                        .as_ref()
                                        .is_some_and(|dirty| !dirty.contains(&definition.label_id))
                                }
                                PersistentPropertyProjectionKind::RelationshipEquality
                                | PersistentPropertyProjectionKind::RelationshipRange => {
                                    dirty_rel_types.as_ref().is_some_and(|dirty| {
                                        !dirty.contains(&RelTypeId(definition.label_id.0))
                                    })
                                }
                            };
                            if clean {
                                reusable_definitions.insert((
                                    definition.kind,
                                    definition.label_id,
                                    definition.property.clone(),
                                ));
                            }
                            unit.finish();
                        }
                        (!reusable_definitions.is_empty()).then_some(
                            crate::property_projection::PersistentPropertyProjectionReuse {
                                previous,
                                reusable_definitions,
                            },
                        )
                    } else {
                        None
                    };
                    durable.write_persistent_property_projection_with_reuse(
                        property_projection_definitions,
                        records,
                        generation,
                        commit_epoch,
                        build_config.property_projection,
                        work,
                        reuse.as_ref(),
                    )?
                }
                None if self.node_tombstones.is_empty()
                    && self.relationship_tombstones.is_empty() =>
                {
                    durable.write_persistent_property_projection_from_resident_indexes(
                        property_projection_definitions,
                        crate::property_projection::ResidentPropertyProjectionIndexes {
                            property_index: &self.property_index,
                            composite_property_index: &self.composite_property_index,
                            full_text_property_index: &self.full_text_property_index,
                            relationship_property_index: &self.relationship_property_index,
                            input_record_count: (self.nodes.len() as u64)
                                .saturating_add(self.relationships.len() as u64),
                        },
                        generation,
                        commit_epoch,
                        build_config.property_projection,
                        work,
                    )?
                }
                None => durable.write_persistent_property_projection(
                    property_projection_definitions,
                    self.nodes
                        .values()
                        .map(|node| crate::property_projection::CheckpointPropertyProjectionRecord::Node(
                            crate::graph_overlay::CheckpointRecordRef::Borrowed(node)))
                        .map(Some)
                        .map(Ok)
                        .chain(
                            self.relationships
                                .values()
                                .map(|relationship| crate::property_projection::CheckpointPropertyProjectionRecord::Relationship(
                                    crate::graph_overlay::CheckpointRecordRef::Borrowed(relationship)))
                                .map(Some)
                                .map(Ok),
                        ),
                    generation,
                    commit_epoch,
                    build_config.property_projection,
                    work,
                )?,
            }});
            }
            let property_projection_manifest_artifact = plan.property_projection.expect("completed property projection publication");
            #[cfg(test)]
            eprintln!("bounded-preparation-stage relational-start");
            charge_stage.switch(crate::background::CheckpointChargeSource::RowPublication);
            // The row-page and overflow roots published below carry the
            // complete relational state, so this checkpoint writes only their
            // changed generations instead of a legacy full-row file (#1737).
            // A host that must keep a downgrade path may still request it.
            let relational_checkpoint_artifact = if self.legacy_relational_checkpoint_file {
                durable.write_relational_checkpoint(
                    &self.relational_state,
                    commit_epoch,
                    generation,
                    work,
                )?
            } else {
                durable.remove_relational_checkpoint(generation, work)?;
                None
            };
            let legacy_relational_state = relational_checkpoint_artifact
                .map(|_| {
                    let index_load = self.relational_checkpoint_index_load();
                    decode_relational_checkpoint_file_with_work_context(
                        &durable
                            .root_path()
                            .join(relational_checkpoint_generation_file(generation)),
                        RelationalDecodeLimits::checkpoint(),
                        index_load,
                        work,
                    )
                    .map(|checkpoint| checkpoint.state)
                    .map_err(HawDBError::from_storage_error)
                })
                .transpose()?;
            let mut overflow_publication_config = RelationalOverflowPublicationConfig::default();
            if let Some(exact) = exact_overflow.as_ref() {
                overflow_publication_config.max_new_extent_bytes = exact.max_rewrite_bytes;
            }
            let previous_overflow = durable
                .relational_overflow_generation_artifacts
                .map(|_| durable.open_bound_relational_overflow())
                .transpose()?;
            let previous_row = previous_overflow
                .as_ref()
                .map(|overflow| {
                    durable.open_bound_relational_row_pages_with_work_context(overflow, Some(work))
                })
                .transpose()?;
            let previous_allocated_pages = previous_row.as_ref().map_or(0, |reader| {
                reader
                    .manifest()
                    .physical_generations
                    .iter()
                    .map(|entry| entry.allocated_pages)
                    .sum()
            });
            let row_publication_config = row_compaction.as_ref().map_or_else(
                || super::relational_row_pages::canonical_row_publication_config(durable.root_path()),
                |row| {
                    hawdb_storage::relational::relational_row_page_compaction_publication_config(
                        row.config,
                    )
                },
            );
            let row_plan = self.plan_relational_row_page_checkpoint(
                previous_row,
                generation,
                commit_epoch,
                row_publication_config,
                work,
            )?;
            let max_materialized_overflow_bytes =
                usize::try_from(overflow_publication_config.max_new_extent_bytes.get())
                    .unwrap_or(usize::MAX);
            let metadata_only_rows = self.relational_state.canonical_row_metadata_only();
            if exact_overflow.is_some() && !metadata_only_rows {
                return Err(HawDBError::Storage(
                    "exact overflow compaction requires canonical metadata-only rows".to_string(),
                ));
            }
            let overflow_publisher = RelationalOverflowPublisher::new(overflow_publication_config)
                .with_work_context(work);
            let mut copied_base_extent_count = 0u64;
            let mut introduced_extent_count = 0u64;
            if plan.overflow.is_none() {
            let relational_overflow_report = if let Some(exact) = exact_overflow.as_ref() {
                let base = previous_overflow.as_ref().ok_or_else(|| {
                    HawDBError::StorageIntegrity(
                        "exact overflow compaction requires a pinned overflow root".to_string(),
                    )
                })?;
                overflow_publisher
                    .persist_generation_exact_inputs(
                        hawdb_storage::relational::RelationalOverflowExactGenerationRequest {
                            directory: durable.root_path(),
                            generation,
                            source_commit_epoch: commit_epoch,
                            base,
                            expected_previous_generation: base.manifest().generation,
                            references: exact.references,
                            task: exact.task,
                        },
                        |reference| Ok(self.relational_state.inline_overflow_extent_input(reference)),
                    )
                    .map(|report| {
                        copied_base_extent_count = report.copied_base_extent_count;
                        introduced_extent_count = report.introduced_extent_count;
                        report.publication
                    })
                    .map_err(exact_overflow_publication_error)
            } else if metadata_only_rows {
                let base = previous_overflow.as_ref().ok_or_else(|| {
                    HawDBError::StorageIntegrity(
                        "metadata-only relational checkpoint requires a pinned overflow root"
                            .to_string(),
                    )
                })?;
                let overflow_inputs = self
                    .relational_state
                    .overflow_delta_generation_inputs_with_work_context(&row_plan.deltas, work)
                    .map_err(HawDBError::from_storage_error)?;
                overflow_publisher
                    .persist_checkpoint_generation_retaining_base(
                        durable.root_path(),
                        generation,
                        commit_epoch,
                        base,
                        base.manifest().generation,
                        overflow_inputs,
                    )
                    .map_err(HawDBError::from_storage_error)
            } else {
                let overflow_inputs = self
                    .relational_state
                    .overflow_generation_inputs_with_work_context(
                        previous_overflow.is_some(),
                        max_materialized_overflow_bytes,
                        work,
                    )
                    .map_err(HawDBError::from_storage_error)?;
                overflow_publisher
                    .persist_checkpoint_generation(
                        durable.root_path(),
                        generation,
                        commit_epoch,
                        previous_overflow.as_ref(),
                        durable
                            .relational_overflow_generation_artifacts
                            .map(|binding| binding.generation),
                        overflow_inputs,
                    )
                    .map_err(HawDBError::from_storage_error)
            }?;
                plan.overflow = Some((relational_overflow_report, copied_base_extent_count, introduced_extent_count));
            }
            let (relational_overflow_report, copied_base_extent_count, introduced_extent_count) = plan.overflow.as_ref().expect("completed overflow publication");
            let copied_base_extent_count = *copied_base_extent_count;
            let introduced_extent_count = *introduced_extent_count;
            let relational_overflow_compaction_report =
                exact_overflow
                    .as_ref()
                    .map(|exact| RelationalOverflowCompactionReport {
                        source_commit_epoch: commit_epoch,
                        published_generation: generation,
                        tables_scanned: exact.scan.tables_scanned,
                        rows_scanned: exact.scan.rows_scanned,
                        pages_read: exact.scan.pages_read,
                        row_bytes_read: exact.scan.row_bytes_read,
                        hydrated_values: exact.scan.hydrated_values,
                        overlay_entries: exact.scan.overlay_entries,
                        overlay_bytes: exact.scan.overlay_bytes,
                        reference_occurrences: exact.scan.sort.reference_occurrences,
                        unique_references: exact.scan.sort.unique_references,
                        spill_run_count: exact.scan.sort.spill_run_count,
                        spill_bytes: exact.scan.sort.spill_bytes,
                        peak_sort_memory_bytes: exact.scan.sort.peak_memory_bytes,
                        previous_extent_count: previous_overflow
                            .as_ref()
                            .map_or(0, |base| base.manifest().extent_count),
                        published_extent_count: relational_overflow_report.extent_count,
                        reclaimable_base_extent_count: previous_overflow.as_ref().map_or(
                            0,
                            |base| {
                                base.manifest()
                                    .extent_count
                                    .saturating_sub(copied_base_extent_count)
                            },
                        ),
                        new_extent_count: relational_overflow_report.new_extent_count,
                        reused_extent_count: relational_overflow_report.reused_extent_count,
                        copied_base_extent_count,
                        introduced_extent_count,
                        admitted_memory_bytes: exact.admitted_memory_bytes,
                    });
            let relational_overflow_root =
                hawdb_storage::relational::RelationalOverflowRootReader::open_generation(
                    durable.root_path(),
                    generation,
                    overflow_publication_config,
                )
                .map_err(HawDBError::from_storage_error)?;
            // Resident overflow values move to the published extents once this
            // checkpoint is adopted, as they did when the state was decoded
            // from a full-row file.
            let checkpoint_relational_state = if legacy_relational_state.is_some() {
                legacy_relational_state
            } else if metadata_only_rows {
                None
            } else {
                let unit = work.start_unit().map_err(HawDBError::from_storage_error)?;
                let state = self
                    .relational_state
                    .with_overflow_segments_bound_to_root(
                        durable.root_path(),
                        &relational_overflow_root,
                    )
                    .map_err(HawDBError::from_storage_error)?;
                unit.finish();
                state
            };

            let row_request = RelationalRowPageGenerationRequest {
                directory: durable.root_path(),
                generation,
                source_commit_epoch: commit_epoch,
                base: row_plan.base.as_deref(),
                expected_previous_generation: durable
                    .relational_row_generation_artifacts
                    .map(|binding| binding.generation),
                overflow_root: Some(&relational_overflow_root),
            };
            if plan.row.is_none() {
                let prebuilt_chunked_base = if row_compaction.is_some() {
                    None
                } else {
                    match row_plan.base.as_deref() {
                        Some(base) => {
                            hawdb_storage::relational::RowPageDirMigrator::stage_ready_for_publish(
                                durable.root_path(),
                                base.manifest(),
                            )
                            .map_err(HawDBError::from_storage_error)?
                        }
                        None => None,
                    }
                };
                let staged_dir_gen = prebuilt_chunked_base
                    .as_ref()
                    .filter(|pb| pb.dir_bytes > 0)
                    .map(|pb| pb.dir_generation);
                let published_chunked_row_dir = prebuilt_chunked_base.is_some()
                    || row_plan.base.as_deref().is_none_or(|base| {
                        !hawdb_storage::relational::RowPageDirMigrator::needs_migration(
                            base.manifest(),
                        )
                    });
                if let Some(stage) = plan.stage.as_mut() {
                    stage.relational_row_dir_chunked = Some(published_chunked_row_dir);
                    if prebuilt_chunked_base.is_some() {
                        stage.clear_row_dir_migrate = true;
                        stage.staged_migrated_dir_gen = staged_dir_gen;
                    }
                }
                let row_publisher = RelationalRowPagePublisher::new(row_publication_config)
                    .with_chunked_directory(row_plan.base.is_none())
                    .with_prebuilt_chunked_base(prebuilt_chunked_base)
                    .with_work_context(work);
                let relational_row_report = match row_compaction.as_ref() {
                    Some(compaction) => {
                        row_compaction_checkpoint(compaction.task)?;
                        let result = row_publisher.persist_generation_compacting(
                            row_request,
                            row_plan.deltas,
                            compaction.config.rewrite,
                            compaction.task,
                        );
                        let report = result.map_err(row_compaction_publication_error)?;
                        plan.row = Some(report.clone());
                        row_compaction_checkpoint(compaction.task)?;
                        report
                    }
                    None => row_publisher
                        .persist_generation(row_request, row_plan.deltas)
                        .map_err(HawDBError::from_storage_error)?,
                };
                if let Some(dir_gen) = staged_dir_gen {
                    let referenced = hawdb_storage::relational::RelationalRowPageRootReader::open_generation_with_work_context(
                        durable.root_path(),
                        generation,
                        row_publication_config,
                        Some(work),
                    )
                    .map_err(HawDBError::from_storage_error)?
                    .manifest()
                    .dir_generations
                    .iter()
                    .any(|entry| entry.generation == dir_gen);
                    if !referenced {
                        let _ = fs::remove_file(
                            durable.root_path().join(
                                hawdb_storage::relational::relational_row_page_dir_blocks_file(
                                    dir_gen,
                                ),
                            ),
                        );
                        if let Some(stage) = plan.stage.as_mut() {
                            stage.staged_migrated_dir_gen = None;
                        }
                    }
                }
                plan.row = Some(relational_row_report);
            }
            // Row deltas were consumed and dropped by publication above; release
            // their planner working-memory reservation before the next stage.
            drop(row_plan.dirty_memory);
            let relational_row_report = plan.row.as_ref().expect("completed row publication");
            let relational_row_compaction_report = row_compaction
                .as_ref()
                .map(|compaction| {
                    let root =
                        hawdb_storage::relational::RelationalRowPageRootReader::open_generation_with_work_context(
                            durable.root_path(),
                            generation,
                            row_publication_config,
                            Some(work),
                        )
                        .map_err(row_compaction_publication_error)?;
                    Ok::<_, HawDBError>(RelationalRowPageCompactionReport {
                        source_commit_epoch: commit_epoch,
                        published_generation: generation,
                        root_pages: relational_row_report.root_pages,
                        dirty_pages_written: relational_row_report.dirty_pages_written,
                        relocated_pages_written: relational_row_report.relocated_pages_written,
                        reused_pages: relational_row_report.reused_pages,
                        previous_allocated_pages,
                        allocated_pages: root
                            .manifest()
                            .physical_generations
                            .iter()
                            .map(|entry| entry.allocated_pages)
                            .sum(),
                        admitted_memory_bytes: compaction.admitted_memory_bytes,
                    })
                })
                .transpose()?;
            charge_stage.switch(crate::background::CheckpointChargeSource::Artifacts);
            let relational_index_candidate =
                self.prepare_relational_index_candidate(generation, commit_epoch, Some(work));
            self.require_authoritative_relational_index_candidate(&relational_index_candidate)?;
            let relational_index = relational_index_candidate
                .as_ref()
                .and_then(|prepared| prepared.candidate.as_ref())
                .map(|report| report.generation_artifacts);
            let relationship_changes: Vec<
                hawdb_storage::projection::SearchProjectionRelationshipChange,
            > = self
                .search_projection_relationship_changes
                .iter()
                .map(|change| change.as_ref().clone())
                .collect();
            let checkpoint_artifact = durable.write_checkpoint(
                CheckpointImage {
                    catalog,
                    commit_epoch,
                    next_node_id: self.next_node_id,
                    next_rel_id: self.next_rel_id,
                    search_projection_change_log_start_epoch: self
                        .search_projection_change_log_start_epoch,
                    // The shared log is borrowed by the encoder below.
                    search_projection_graph_changes: &[],
                    capture_relationship_search_changes: self.capture_relationship_search_changes,
                    search_projection_relationship_change_log_start_epoch: self
                        .search_projection_relationship_change_log_start_epoch,
                    search_projection_relationship_changes: &relationship_changes,
                    statistics: &checkpoint_statistics,
                    projected_graphs: &self.projected_graphs,
                    initial_import_source_fingerprint: self
                        .initial_import_source_fingerprint
                        .as_deref(),
                    search_projection_database_identity: self.search_projection_database_identity,
                    relational_checkpoint: relational_checkpoint_artifact,
                },
                generation,
                self.search_projection_graph_changes.iter().map(Arc::as_ref),
                work,
            )?;
            work.checkpoint().map_err(HawDBError::from_storage_error)?;
            checkpoint_publish_failpoint(CheckpointPublishStage::CheckpointPersisted)?;
            durable.prepare_wal_generation(generation)?;
            checkpoint_publish_failpoint(CheckpointPublishStage::WalPrepared)?;
            if let Some(compaction) = row_compaction.as_ref() {
                row_compaction_checkpoint(compaction.task)?;
            }
            let checkpoint_statistics =
                CheckpointStatisticsState::with_work_context(checkpoint_statistics, work)
                    .map_err(HawDBError::from_storage_error)?;
            // Move completed roots only after the last fallible preparation
            // step. A denied step must leave its earlier plans in this state.
            let artifacts = plan.projected.take().expect("completed projection plan").1;
            Ok(PreparedCheckpoint {
                reclamation_work: work.clone(),
                _unpublished: plan.stage.as_mut().expect("owned preparation stage").unpublished.take(),
                checkpoint_graph_catalog: catalog.clone(),
                source_commit_epoch: commit_epoch,
                source_checkpoint_epoch: durable.checkpoint_epoch,
                source_next_lsn: durable.next_lsn,
                source_wal_generation: durable.wal_generation,
                source_wal_bytes: durable.wal_bytes,
                generation,
                checkpoint_out_of_core,
                projected_graph_artifacts: Some(artifacts),
                publish_projected_graph_artifacts,
                source_scan_publication,
                checkpoint_statistics,
                checkpoint_relational_state,
                checkpoint_append_reader: plan.append_reader.take().expect("completed append reader"),
                relational_index_candidate,
                relational_overflow_compaction_report,
                relational_row_compaction_report,
                manifest_artifacts: CheckpointManifestArtifacts {
                    graph_generation: reused_graph_data
                        .map_or(generation, |_| durable.graph_generation()),
                    graph_source_commit_epoch: reused_graph_data
                        .map_or(commit_epoch, |_| durable.graph_artifact_source_commit_epoch),
                    property_projection_generation: reused_graph
                        .map_or(generation, |_| durable.property_projection_generation()),
                    property_projection_source_commit_epoch: reused_graph.map_or(
                        commit_epoch,
                        |_| durable.property_projection_source_commit_epoch(),
                    ),
                    checkpoint: checkpoint_artifact,
                    relational_checkpoint: relational_checkpoint_artifact,
                    canonical_manifest: canonical_manifest_artifact,
                    checkpoint_block_manifest,
                    canonical_adjacency: canonical_adjacency_artifacts,
                    property_spill_manifest: property_spill_manifest_artifact,
                    property_projection_manifest: property_projection_manifest_artifact,
                    relational_row: relational_row_report.generation_artifacts,
                    relational_overflow: relational_overflow_report.generation_artifacts,
                    relational_index,
                    append: append_report.generation_artifacts,
                },
                staging_path: staging_path.clone(),
                clear_row_dir_migrate: plan
                    .stage
                    .as_ref()
                    .is_some_and(|stage| stage.clear_row_dir_migrate),
                staged_migrated_dir_gen: plan
                    .stage
                    .as_ref()
                    .and_then(|stage| stage.staged_migrated_dir_gen),
                relational_row_dir_chunked: plan
                    .stage
                    .as_ref()
                    .and_then(|stage| stage.relational_row_dir_chunked),
                staging_lease: None,
            })
        });
        match prepared {
            Ok(mut prepared) => {
                let mut stage = plan.stage.take().expect("owned preparation generation");
                stage.armed = false;
                prepared.staging_lease = stage.staging_lease.take();
                Ok(Some(prepared))
            }
            Err(crate::background::CheckpointOperationError::Work(error)) => {
                // Budget/cancellation/admission denial leaves private files and
                // their generation identity owned by the same preparation.
                Err(HawDBError::from_storage_error(error))
            }
            Err(crate::background::CheckpointOperationError::Operation(error)) => {
                // Preserve the existing terminal-operation disposition. Close
                // mounted handles before abandoning its private generation.
                plan.overflow = None;
                plan.row = None;
                plan.source_publication = None;
                // The Source writer owns this staging generation's handles
                // and published-file receipt. A terminal operation abandons
                // those files; only safe work denial may retain its progress.
                plan.source_write = None;
                plan.adjacency = None;
                plan.property_projection = None;
                plan.canonical = None;
                plan.append_reader = None;
                plan.append_report = None;
                plan.stage = None;
                Err(error)
            }
        }
    }

    pub(crate) fn publish_prepared_checkpoint(
        &mut self,
        prepared: PreparedCheckpoint,
        oldest_reader_commit_epoch: Option<u64>,
    ) -> Result<()> {
        self.publish_prepared_checkpoint_with_reclamation(
            prepared,
            oldest_reader_commit_epoch,
            None,
            None,
        )
    }

    /// Publication with an explicit pre-admitted shadow context: callers
    /// that already hold a governor permit (the embedded_store typed
    /// checkpoint) extend that single admission by
    /// [`GraphStore::columnar_shadow_admission_bytes`] and pass the token
    /// here; `None` lets the shadow acquire its own single non-nested
    /// admission.
    pub(crate) fn publish_prepared_checkpoint_with_shadow_admission(
        &mut self,
        prepared: PreparedCheckpoint,
        oldest_reader_commit_epoch: Option<u64>,
        shadow_admission: Option<ColumnarShadowAdmission>,
    ) -> Result<()> {
        self.publish_prepared_checkpoint_with_reclamation(
            prepared,
            oldest_reader_commit_epoch,
            None,
            shadow_admission,
        )
    }

    #[doc(hidden)]
    pub fn publish_prepared_checkpoint_with_reader_generations(
        &mut self,
        prepared: PreparedCheckpoint,
        oldest_reader_commit_epoch: Option<u64>,
        pinned_reader_generations: &crate::read_view::PhysicalGenerationPins,
        shadow_admission: Option<ColumnarShadowAdmission>,
    ) -> Result<()> {
        self.publish_prepared_checkpoint_with_reclamation(
            prepared,
            oldest_reader_commit_epoch,
            Some(pinned_reader_generations),
            shadow_admission,
        )
    }

    fn publish_prepared_checkpoint_with_reclamation(
        &mut self,
        prepared: PreparedCheckpoint,
        oldest_reader_commit_epoch: Option<u64>,
        pinned_reader_generations: Option<&crate::read_view::PhysicalGenerationPins>,
        shadow_admission: Option<ColumnarShadowAdmission>,
    ) -> Result<()> {
        let _descriptor_operation = self.internal_descriptor_operation()?;
        // A fenced handle publishes nothing more (#2217).
        self.ensure_writes_allowed()?;
        let result = self.publish_prepared_checkpoint_with_reclamation_inner(
            prepared,
            oldest_reader_commit_epoch,
            pinned_reader_generations,
            shadow_admission,
        );
        if result.is_err()
            && self.durable.as_ref().is_some_and(|durable| {
                durable.branch_runtime.as_ref().is_some_and(|branch| {
                    durable.wal_generation != branch.head.active_wal.generation
                })
            })
        {
            // A local manifest rotation is not authoritative until the branch
            // head selects it. Further writes must wait for recovery.
            self.integrity_poisoned.store(true, AtomicOrdering::Release);
        }
        self.poison_on_storage_error(&result);
        result
    }

    fn publish_prepared_checkpoint_with_reclamation_inner(
        &mut self,
        mut prepared: PreparedCheckpoint,
        oldest_reader_commit_epoch: Option<u64>,
        pinned_reader_generations: Option<&crate::read_view::PhysicalGenerationPins>,
        shadow_admission: Option<ColumnarShadowAdmission>,
    ) -> Result<()> {
        let generation = prepared.generation;
        let durable = self.durable.as_mut().ok_or_else(|| {
            HawDBError::Storage("prepared checkpoint requires durable storage".to_string())
        })?;
        if self.commit_epoch != prepared.source_commit_epoch
            || durable.checkpoint_epoch != prepared.source_checkpoint_epoch
            || durable.next_lsn != prepared.source_next_lsn
            || durable.wal_generation != prepared.source_wal_generation
            || durable.wal_bytes != prepared.source_wal_bytes
        {
            if let Some(dir_gen) = prepared.staged_migrated_dir_gen {
                let _ =
                    fs::remove_file(durable.root_path().join(
                        hawdb_storage::relational::relational_row_page_dir_blocks_file(dir_gen),
                    ));
            }
            durable.discard_prepared_checkpoint(prepared.generation, &prepared.staging_path)?;
            return Err(HawDBError::TransactionConflict {
                read_epoch: prepared.source_commit_epoch,
                committed_epoch: self.commit_epoch,
                key: format!(
                    "checkpoint source changed before publication: prepared commit/checkpoint/lsn=({},{},{}), current=({},{},{}); retry checkpoint",
                    prepared.source_commit_epoch,
                    prepared.source_checkpoint_epoch,
                    prepared.source_next_lsn,
                    self.commit_epoch,
                    durable.checkpoint_epoch,
                    durable.next_lsn,
                ),
            });
        }
        if let Err(error) = durable.publish_checkpoint_sidecars(
            &prepared.staging_path,
            prepared.publish_projected_graph_artifacts,
            prepared.source_scan_publication,
        ) {
            if let Some(dir_gen) = prepared.staged_migrated_dir_gen {
                let _ =
                    fs::remove_file(durable.root_path().join(
                        hawdb_storage::relational::relational_row_page_dir_blocks_file(dir_gen),
                    ));
            }
            let _ =
                durable.discard_prepared_checkpoint(prepared.generation, &prepared.staging_path);
            return Err(error);
        }
        // From the manifest write on, the durable selector may already name
        // the new generation (and its WAL) while this handle still follows
        // the old one, so a failure from here on requires a reopen. A branch
        // store already refuses writes then (its local WAL generation no
        // longer matches the branch head; see the caller). A store without a
        // branch has no such check: escalate so the handle is poisoned rather
        // than acknowledging commits into a WAL the manifest no longer selects.
        let branch_store = durable.branch_runtime.is_some();
        self.publish_and_adopt_checkpoint(
            &mut prepared,
            generation,
            oldest_reader_commit_epoch,
            pinned_reader_generations,
            shadow_admission,
        )
        .map_err(|error| match error {
            HawDBError::StorageIntegrity(_) => error,
            error if branch_store => error,
            error => HawDBError::StorageIntegrity(format!(
                "checkpoint publication failed after the manifest write began; close and reopen the database: {error}"
            )),
        })
    }

    /// The part of checkpoint publication that starts with the manifest
    /// write; see the caller for why its failures require a reopen.
    fn publish_and_adopt_checkpoint(
        &mut self,
        prepared: &mut PreparedCheckpoint,
        generation: u64,
        oldest_reader_commit_epoch: Option<u64>,
        pinned_reader_generations: Option<&crate::read_view::PhysicalGenerationPins>,
        shadow_admission: Option<ColumnarShadowAdmission>,
    ) -> Result<()> {
        let durable = self.durable.as_mut().ok_or_else(|| {
            HawDBError::Storage("prepared checkpoint requires durable storage".to_string())
        })?;
        durable.publish_checkpoint_manifest(
            prepared.generation,
            prepared.manifest_artifacts,
            prepared.source_commit_epoch,
            oldest_reader_commit_epoch,
            prepared.source_scan_publication,
        )?;
        durable.relational_row_dir_chunked = prepared.relational_row_dir_chunked;
        if prepared.clear_row_dir_migrate {
            let _ = hawdb_storage::relational::RowPageDirMigrator::discard(durable.root_path());
        }
        let source_scan_manifest = prepared
            .source_scan_publication
            .map(|publication| {
                source_scan::load(
                    durable.root_path(),
                    prepared.source_commit_epoch,
                    publication.descriptor_checksum(),
                )
            })
            .transpose()?
            .flatten();
        self.source_scan_manifest = source_scan_manifest.into();
        // Past the point of no return: the manifest is published, so this
        // step is never refused. Meter it instead (#2070).
        let adopt_memory = crate::background::CheckpointMemoryMeter::default();
        self.checkpoint_adopt_peak_bytes = None;
        self.adopt_prepared_checkpoint_state_with_work_context(
            prepared,
            &adopt_memory.work_context(),
        )?;
        self.checkpoint_adopt_peak_bytes = Some(adopt_memory.peak_bytes());
        // Derived shadow double-write: published after the row-oriented
        // checkpoint so its `source_commit_epoch` is the epoch this
        // checkpoint made durable. The checkpoint's Result reflects
        // canonical publication only — a shadow failure is recorded in the
        // shadow report with dirty state preserved, and the next checkpoint
        // retries.
        self.record_columnar_shadow_checkpoint(prepared.source_commit_epoch, shadow_admission);
        if self.admitted_branch_head().is_some() {
            self.publish_admitted_branch_root()?;
            checkpoint_publish_failpoint(CheckpointPublishStage::BranchHeadPublished)?;
        }
        drop(prepared._unpublished.take());
        // Generation reclamation is post-commit maintenance. It must run only
        // after every in-memory view has adopted the published generation, and
        // its failure must not change the checkpoint outcome.
        let owner = self.branch_lease.clone();
        if let Some(durable) = self.durable.as_mut() {
            durable.reclaim_old_generations(
                generation,
                prepared.source_checkpoint_epoch,
                pinned_reader_generations,
                owner.as_deref(),
                Some(&prepared.reclamation_work),
            );
        }
        self.reclaim_version_history();
        Ok(())
    }

    /// Mount the prepared base without publishing a selector. Private suffix
    /// replay and ordinary strict publication share exactly this adoption
    /// path; strict publication meters it (#2070).
    pub(super) fn adopt_prepared_checkpoint_state_with_work_context(
        &mut self,
        prepared: &mut PreparedCheckpoint,
        work: &crate::background::CheckpointWorkContext,
    ) -> Result<()> {
        if prepared.projected_graph_artifacts.is_none() {
            return Err(HawDBError::Storage(
                "prepared projection root was already adopted".into(),
            ));
        }
        let append = prepared
            .checkpoint_append_reader
            .checkpoint_state_with_work_context(work)?;
        // Complete admission and validation before taking any prepared roots.
        // A safe work denial leaves the prepared base reusable.
        self.projected_graph_artifacts =
            prepared.projected_graph_artifacts.take().ok_or_else(|| {
                HawDBError::Storage("prepared projection root was already adopted".into())
            })?;
        self.checkpoint_statistics = prepared.checkpoint_statistics.clone();
        if let Some(relational_state) = prepared.checkpoint_relational_state.take() {
            self.relational_state = relational_state;
        }
        self.append_state = append;
        if let Some(durable) = &mut self.durable {
            durable.checkpoint_graph_catalog = Some(prepared.checkpoint_graph_catalog.clone());
        }
        self.append_generation_reader = Some(prepared.checkpoint_append_reader.clone());
        if prepared.checkpoint_out_of_core {
            let durable = self.durable.as_ref().ok_or_else(|| {
                HawDBError::StorageIntegrity("checkpoint base has no durable bindings".into())
            })?;
            self.canonical_base = durable.canonical_segments.clone();
            self.canonical_adjacency = durable.canonical_adjacency.clone();
            self.persistent_property_projection = durable.persistent_property_projection.clone();
            self.canonical_base_out_of_core = true;
            self.nodes = crate::cow::CowNodeMap::default();
            self.relationships = crate::cow::CowRelMap::default();
            self.node_tombstones = CowSegment::default();
            self.relationship_tombstones = CowSegment::default();
            // Keep the adjacency maps' saturation counters (#2112).
            self.outgoing = self.outgoing.emptied();
            self.incoming = self.incoming.emptied();
            self.property_index = CowSegmentedMap::default();
            self.composite_property_index = CowSegmentedMap::default();
            self.full_text_property_index = CowSegmentedMap::default();
            self.relationship_property_index = CowSegmentedMap::default();
            self.property_name_interner = crate::graph_index::PropertyNameInterner::default();
        }
        self.mount_relational_row_pages_for_recovery()?;
        self.install_prepared_relational_index_candidate(
            prepared.relational_index_candidate.take(),
        );
        if prepared.checkpoint_out_of_core
            && self.residency_mode == StorageResidencyMode::OutOfCore
            && self
                .relational_index_shadow
                .mode
                .requires_authoritative_indexes()
            && !self.relational_state.canonical_row_metadata_only()
            && let Some(row_root) = self
                .relational_row_pages
                .read_view
                .as_ref()
                .map(|view| view.base().manifest().clone())
        {
            self.relational_state =
                crate::relational::RelationalState::from_canonical_row_root(&row_root)
                    .map_err(HawDBError::from_storage_error)?;
        }
        self.validate_authoritative_relational_index_open()
    }

    /// Checkpoint entry that carries an explicit pre-admitted shadow
    /// context from a caller already holding a governor permit.
    pub fn checkpoint_with_shadow_admission(
        &mut self,
        catalog: &Catalog,
        shadow_admission: ColumnarShadowAdmission,
    ) -> Result<()> {
        let Some(prepared) = self
            .prepare_checkpoint_with_build_config(catalog, DerivedArtifactBuildConfig::default())?
        else {
            return Ok(());
        };
        self.publish_prepared_checkpoint_with_shadow_admission(
            prepared,
            None,
            Some(shadow_admission),
        )
    }

    pub fn rebuild_projected_graph_artifacts(&mut self, catalog: &Catalog) -> Result<()> {
        let projection_epoch = self.next_projection_epoch();
        let projected_graph_artifacts =
            encode_projected_graph_artifacts(catalog, self, projection_epoch);
        let (_, artifacts) = decode_projected_graph_artifacts(&projected_graph_artifacts)?;
        if let Some(durable) = &self.durable {
            durable.write_projected_graph_artifacts(&projected_graph_artifacts)?;
        }
        self.projected_graph_artifacts = artifacts.into();
        Ok(())
    }

    pub fn storage_reclamation_watermark(
        &self,
        oldest_reader_commit_epoch: Option<u64>,
    ) -> StorageReclamationWatermark {
        match &self.durable {
            Some(durable) => {
                let safe_reclaim_commit_epoch =
                    if oldest_reader_commit_epoch == durable.oldest_reader_commit_epoch {
                        durable.safe_reclaim_commit_epoch
                    } else {
                        safe_reclaim_commit_epoch(
                            durable.checkpoint_commit_epoch,
                            oldest_reader_commit_epoch,
                        )
                    };
                StorageReclamationWatermark {
                    current_commit_epoch: self.commit_epoch,
                    checkpoint_epoch: Some(durable.checkpoint_epoch),
                    checkpoint_commit_epoch: Some(durable.checkpoint_commit_epoch),
                    oldest_reader_commit_epoch,
                    safe_reclaim_commit_epoch,
                    durable: true,
                }
            }
            None => StorageReclamationWatermark {
                current_commit_epoch: self.commit_epoch,
                checkpoint_epoch: None,
                checkpoint_commit_epoch: None,
                oldest_reader_commit_epoch,
                safe_reclaim_commit_epoch: safe_reclaim_commit_epoch(
                    self.commit_epoch,
                    oldest_reader_commit_epoch,
                ),
                durable: false,
            },
        }
    }

    pub fn storage_recovery_report(&self) -> StorageRecoveryReport {
        self.storage_recovery_report.clone()
    }

    pub fn segment_cache_snapshot(&self) -> Option<SegmentCacheSnapshot> {
        self.segment_cache_handle().map(|cache| cache.snapshot())
    }

    /// Experimental host attachment; existing cache capacity remains unchanged.
    pub fn attach_elastic_segment_cache(
        &self,
        pool: &hawdb_qos::unstable::ElasticMemoryPool,
        floor: std::num::NonZeroU64,
        reclaim_batch: std::num::NonZeroU64,
    ) -> std::result::Result<(), hawdb_qos::unstable::ElasticMemoryError> {
        self.segment_cache_handle()
            .ok_or(hawdb_qos::unstable::ElasticMemoryError::InvalidPolicy)?
            .attach_elastic(pool, floor, reclaim_batch)
    }

    fn segment_cache_handle(&self) -> Option<&Arc<crate::cache::SegmentCache>> {
        self.durable
            .as_ref()
            .map(|durable| &durable.segment_cache)
            .or_else(|| {
                self.snapshot_residency_observer
                    .as_ref()
                    .map(|observer| &observer.segment_cache)
            })
    }

    pub(super) fn residency_observer(&self) -> Option<SnapshotResidencyObserver> {
        self.durable.as_ref().map_or_else(
            || self.snapshot_residency_observer.clone(),
            |durable| {
                // Share counters, not the writable owner or its WAL handles.
                // Manifest admission metadata belongs to the captured roots.
                Some(SnapshotResidencyObserver {
                    segment_cache: Arc::clone(&durable.segment_cache),
                    checkpoint_commit_epoch: durable.checkpoint_commit_epoch,
                    graph_manifest_open_budget_bytes: durable.graph_manifest_open_budget_bytes(),
                    graph_manifest_encoded_bytes: durable.graph_manifest_encoded_bytes(),
                })
            },
        )
    }

    pub fn canonical_segment_manifest(&self) -> Option<&CanonicalSegmentManifest> {
        self.durable
            .as_ref()?
            .canonical_segments
            .as_ref()
            .map(CanonicalSegmentReader::manifest)
    }

    pub fn property_spill_manifest(&self) -> Option<&PropertySpillManifest> {
        self.durable
            .as_ref()?
            .canonical_segments
            .as_ref()?
            .property_spill_manifest()
    }

    /// Whether seeks on this graph property index can use the persistent
    /// property projection. Resident stores serve every index from memory.
    /// The registry checkpoint decision and the residency report both use
    /// this, so they never disagree (#2019).
    pub fn persistent_projection_serves_index(
        &self,
        label_id: LabelId,
        properties: &[String],
        kind: PersistentPropertyProjectionKind,
    ) -> bool {
        if !self.canonical_base_out_of_core {
            return true;
        }
        self.persistent_property_projection
            .as_ref()
            .map(PersistentPropertyProjectionReader::manifest)
            .is_some_and(|manifest| match kind {
                PersistentPropertyProjectionKind::CompositeEquality => {
                    manifest.supports_composite_equality(label_id, properties)
                }
                kind => properties
                    .first()
                    .is_some_and(|property| manifest.supports(label_id, property, kind)),
            })
    }

    /// Catalog graph property indexes the persistent property projection does
    /// not serve on an out-of-core store. Empty for resident stores.
    pub fn graph_indexes_not_served_by_persistent_projection(
        &self,
        catalog: &Catalog,
    ) -> Vec<crate::residency::UnservedGraphPropertyIndex> {
        if !self.canonical_base_out_of_core {
            return Vec::new();
        }
        let single = catalog.property_indexes().map(|index| {
            let kind = match index.kind {
                IndexKind::Equality => PersistentPropertyProjectionKind::Equality,
                IndexKind::Range => PersistentPropertyProjectionKind::Range,
                IndexKind::FullText => PersistentPropertyProjectionKind::FullText,
            };
            (index.label_id, vec![index.property.clone()], kind)
        });
        let composite = catalog.composite_property_indexes().map(|index| {
            (
                index.label_id,
                index.properties.clone(),
                PersistentPropertyProjectionKind::CompositeEquality,
            )
        });
        single
            .chain(composite)
            .filter(|(label_id, properties, kind)| {
                !self.persistent_projection_serves_index(*label_id, properties, *kind)
            })
            .map(
                |(label_id, properties, kind)| crate::residency::UnservedGraphPropertyIndex {
                    label: catalog
                        .label_name(label_id)
                        .unwrap_or("<unknown>")
                        .to_string(),
                    properties,
                    kind,
                },
            )
            .collect()
    }

    /// Refuses the next `builds` persistent property projection builds as if
    /// they exceeded the definition budget, so tests can observe the refusal
    /// report and the retry (#2019). Shared by checkpoint-source clones.
    #[cfg(any(test, feature = "test-support", debug_assertions))]
    #[doc(hidden)]
    pub fn force_property_projection_budget_refusals(&self, builds: u64) {
        if let Some(durable) = &self.durable {
            durable.property_projection_budget_refusals.force(builds);
        }
    }

    pub fn persistent_property_projection_manifest(
        &self,
    ) -> Option<&PersistentPropertyProjectionManifest> {
        self.durable
            .as_ref()?
            .persistent_property_projection
            .as_ref()
            .map(PersistentPropertyProjectionReader::manifest)
    }

    pub fn storage_residency_report(&self) -> StorageResidencyReport {
        let manifest = self
            .canonical_base
            .as_ref()
            .map(CanonicalSegmentReader::manifest);
        let estimated_delta_resident_bytes = self.estimated_delta_resident_bytes();
        let cache = self.segment_cache_snapshot().unwrap_or_default();
        let (graph_manifest_open_budget_bytes, graph_manifest_encoded_bytes) = self
            .durable
            .as_ref()
            .map(|durable| {
                (
                    durable.graph_manifest_open_budget_bytes(),
                    durable.graph_manifest_encoded_bytes(),
                )
            })
            .or_else(|| {
                self.snapshot_residency_observer.as_ref().map(|observer| {
                    (
                        observer.graph_manifest_open_budget_bytes,
                        observer.graph_manifest_encoded_bytes,
                    )
                })
            })
            .unwrap_or_default();
        let projection_refusals = self.durable.as_ref().map_or((0, None), |durable| {
            durable.property_projection_budget_refusals.snapshot()
        });
        StorageResidencyReport {
            out_of_core: self.canonical_base_out_of_core,
            canonical_generation: manifest.map(|manifest| manifest.generation.0),
            canonical_artifact_bytes: manifest.map_or(0, |manifest| manifest.artifact_len),
            canonical_adjacency_artifact_bytes: self
                .canonical_adjacency
                .as_ref()
                .map_or(0, CanonicalAdjacencyReader::artifact_len),
            persistent_property_projection_artifact_bytes: self
                .persistent_property_projection
                .as_ref()
                .map_or(0, |reader| reader.manifest().artifact_len),
            // Needs the catalog; `Database::storage_residency_report` fills it.
            unserved_graph_property_indexes: Vec::new(),
            persistent_property_projection_budget_refusals: projection_refusals.0,
            last_persistent_property_projection_budget_refusal: projection_refusals.1,
            canonical_node_count: manifest.map_or(0, |manifest| manifest.node_count),
            canonical_relationship_count: manifest
                .map_or(0, |manifest| manifest.relationship_count),
            delta_node_count: self.nodes.len(),
            delta_relationship_count: self.relationships.len(),
            node_tombstone_count: self.node_tombstones.len(),
            relationship_tombstone_count: self.relationship_tombstones.len(),
            estimated_delta_resident_bytes,
            max_out_of_core_delta_bytes: self.max_out_of_core_delta_bytes,
            delta_within_budget: self
                .max_out_of_core_delta_bytes
                .is_none_or(|limit| estimated_delta_resident_bytes <= limit),
            checkpoint_statistics_commit_epoch: self.checkpoint_statistics.computed_at_commit_epoch,
            checkpoint_statistics_complete: self.checkpoint_statistics.advanced_statistics_complete,
            checkpoint_statistics_stale: self
                .checkpoint_statistics
                .advanced_statistics_freshness(self.commit_epoch)
                != AdvancedStatisticsFreshness::Fresh,
            optimizer_statistics: self.optimizer_statistics_maintenance_report(),
            graph_manifest_open_budget_bytes,
            graph_manifest_encoded_bytes,
            segment_cache_capacity_bytes: cache.capacity_bytes,
            segment_cache_resident_bytes: cache.resident_bytes,
            segment_cache_pinned_bytes: cache.pinned_bytes,
            segment_cache_hit_count: cache.hit_count,
            segment_cache_miss_count: cache.miss_count,
            segment_cache_eviction_count: cache.eviction_count,
            segment_cache_admission_rejection_count: cache.admission_rejection_count,
            segment_cache_digest_mismatch_count: cache.digest_mismatch_count,
            graph_index_reads: self.graph_index_read_metrics.snapshot(),
            wal_sync: self.wal_sync_metrics(),
            relational_rows: self
                .relational_row_pages
                .residency_report(self.commit_epoch, &self.relational_state),
            relational_indexes: self
                .relational_index_shadow
                .residency_report(self.commit_epoch),
        }
    }

    #[cfg(feature = "test-support")]
    #[doc(hidden)]
    pub fn set_checkpoint_available_space_for_test(&mut self, bytes: u64) {
        self.durable
            .as_mut()
            .expect("durable store")
            .set_wal_available_space_override(bytes);
    }

    /// Returns a typed, non-poisoning refusal when disk capacity or free-space
    /// headroom forbids starting a background checkpoint (matching the
    /// disk-capacity guards in [`StoragePressureSnapshot::recommends_checkpoint`]).
    #[doc(hidden)]
    pub fn checkpoint_disk_capacity_refusal(&self) -> Option<HawDBError> {
        self.checkpoint_capacity_refusal_for(self.estimated_checkpoint_temporary_bytes())
    }

    /// A retained frame already owns its private files. Recheck the live
    /// volume without subtracting the fresh-start estimate a second time.
    #[doc(hidden)]
    pub fn checkpoint_resume_disk_capacity_refusal(&self) -> Option<HawDBError> {
        self.checkpoint_capacity_refusal_for(0)
    }

    fn estimated_checkpoint_temporary_bytes(&self) -> u64 {
        self.estimated_logical_record_bytes()
            .saturating_add(self.relational_state.estimated_checkpoint_bytes())
            .saturating_mul(CHECKPOINT_TEMPORARY_SPACE_MULTIPLIER)
            .max(MIN_CHECKPOINT_TEMPORARY_SPACE_BYTES)
    }

    fn checkpoint_capacity_refusal_for(&self, estimated_temp_bytes: u64) -> Option<HawDBError> {
        let durable = self.durable.as_ref()?;
        if let Some(capacity) = durable.disk_capacity_snapshot(estimated_temp_bytes)
            && (!capacity.observation_known
                || capacity.state != crate::pressure::DiskCapacityState::Healthy)
        {
            return Some(HawDBError::DiskCapacity(
                hawdb_core::error::DiskCapacityError {
                    kind: if capacity.observation_known {
                        hawdb_core::error::DiskCapacityErrorKind::Admission
                    } else {
                        hawdb_core::error::DiskCapacityErrorKind::ProbeUnavailable
                    },
                    recovery: hawdb_core::error::DiskCapacityRecovery::RetryAfterSpaceAvailable,
                    operation: "checkpoint_disk_capacity_admission".into(),
                    os_code: None,
                    message: format!(
                        "automatic checkpoint refused by disk capacity policy: {capacity:?}"
                    ),
                },
            ));
        }
        if let Some(available) = durable.available_storage_space_for_checkpoint()
            && (available == 0 || available < estimated_temp_bytes)
        {
            return Some(HawDBError::DiskCapacity(
                hawdb_core::error::DiskCapacityError {
                    kind: hawdb_core::error::DiskCapacityErrorKind::Admission,
                    recovery: hawdb_core::error::DiskCapacityRecovery::RetryAfterSpaceAvailable,
                    operation: "checkpoint_temporary_space_admission".into(),
                    os_code: None,
                    message: format!(
                        "automatic checkpoint refused by free space reserve: available_free_space_bytes={available}, estimated_checkpoint_temporary_bytes={estimated_temp_bytes}"
                    ),
                },
            ));
        }
        None
    }

    pub fn storage_pressure_snapshot(
        &self,
        oldest_reader_commit_epoch: Option<u64>,
    ) -> StoragePressureSnapshot {
        let available_free_space_bytes = self
            .durable
            .as_ref()
            .and_then(|durable| available_storage_space(durable.root_path()));
        let mut signals =
            self.storage_pressure_signals(oldest_reader_commit_epoch, available_free_space_bytes);
        signals.disk_capacity = self
            .durable
            .as_ref()
            .and_then(|durable| durable.disk_capacity_snapshot(0));
        StorageDebtController.evaluate(signals)
    }

    pub(super) fn storage_pressure_signals(
        &self,
        oldest_reader_commit_epoch: Option<u64>,
        available_free_space_bytes: Option<u64>,
    ) -> StoragePressureSignals {
        let cache = self.segment_cache_snapshot().unwrap_or_default();
        let checkpoint_commit_epoch = self
            .durable
            .as_ref()
            .map_or(self.commit_epoch, |durable| durable.checkpoint_commit_epoch);
        let (
            wal_bytes,
            wal_age_millis,
            max_wal_bytes,
            obsolete_generation_bytes,
            generation_reclamation_retry_required,
            generation_reclamation_pending_files,
            generation_reclamation_pending_bytes,
            objects,
        ) = self.durable.as_ref().map_or(
            (0, 0, None, 0, false, 0, 0, Default::default()),
            |durable| {
                let reclamation = durable.generation_reclamation_debt();
                (
                    durable.wal_bytes,
                    (self.commit_epoch > durable.checkpoint_commit_epoch)
                        .then(|| durable.wal_age_millis())
                        .flatten()
                        .unwrap_or_default(),
                    durable.max_wal_bytes,
                    durable.obsolete_generation_bytes(oldest_reader_commit_epoch),
                    reclamation.retry_required,
                    reclamation.pending_file_count,
                    reclamation.pending_bytes,
                    reclamation.objects,
                )
            },
        );
        let has_checkpoint_debt =
            self.durable.is_some() && self.commit_epoch > checkpoint_commit_epoch;
        let estimated_checkpoint_temporary_bytes = if has_checkpoint_debt {
            self.estimated_checkpoint_temporary_bytes()
        } else {
            0
        };
        let property_projection_debt =
            self.persistent_property_projection
                .as_ref()
                .map_or(0, |reader| {
                    // A carried graph projection remains valid through its
                    // latest checkpoint even though serialized E stays older.
                    // Detached views retain that captured coverage, not a
                    // live writer clock. Only later graph changes create debt.
                    let valid_through = self
                        .durable
                        .as_ref()
                        .map(|durable| durable.checkpoint_commit_epoch)
                        .or_else(|| {
                            self.snapshot_residency_observer
                                .as_ref()
                                .map(|observer| observer.checkpoint_commit_epoch)
                        })
                        .unwrap_or(reader.manifest().source_commit_epoch)
                        .max(reader.manifest().source_commit_epoch);
                    usize::try_from(self.graph_change_commit_epoch.saturating_sub(valid_through))
                        .unwrap_or(usize::MAX)
                });

        StoragePressureSignals {
            current_commit_epoch: self.commit_epoch,
            checkpoint_commit_epoch,
            wal_bytes,
            wal_age_millis,
            max_wal_bytes,
            delta_bytes: if self.canonical_base_out_of_core {
                self.estimated_delta_resident_bytes()
            } else {
                0
            },
            max_delta_bytes: if self.canonical_base_out_of_core {
                self.max_out_of_core_delta_bytes
            } else {
                None
            },
            adjacency_debt_entries: self.adjacency_debt_entries(),
            projection_debt_operations: property_projection_debt,
            generation_reclamation_retry_required,
            generation_reclamation_pending_files,
            generation_reclamation_pending_bytes,
            object_store_files: objects.store_objects,
            object_store_bytes: objects.store_bytes,
            object_reclamation_retry_required: objects.retry_required,
            object_reclamation_pending_files: objects.pending_objects,
            object_reclamation_pending_bytes: objects.pending_bytes,
            object_reclamation_skipped_files: objects.skipped_objects,
            object_reclamation_skipped_bytes: objects.skipped_bytes,
            object_reclamation_corrupt_object: objects.corrupt_object,
            object_reclamation_quarantine_unverified: objects.quarantine_unverified,
            object_reclamation_damaged_live_root: objects.damaged_live_root,
            oldest_reader_commit_epoch,
            obsolete_generation_bytes,
            estimated_checkpoint_temporary_bytes,
            available_free_space_bytes,
            disk_capacity: None,
            cache_capacity_bytes: cache.capacity_bytes,
            cache_resident_bytes: cache.resident_bytes,
            cache_pinned_bytes: cache.pinned_bytes,
            integrity_poisoned: self.storage_handle_poisoned(),
        }
    }

    #[doc(hidden)]
    pub fn checkpoint_estimated_operations(&self) -> usize {
        let graph_operations = self
            .basic_statistics
            .node_count
            .saturating_add(self.basic_statistics.relationship_count);
        usize::try_from(graph_operations)
            .unwrap_or(usize::MAX)
            .saturating_add(self.relational_state.total_row_count())
            .max(1)
    }

    pub(super) fn estimated_delta_resident_bytes(&self) -> u64 {
        let tombstones = self
            .node_tombstones
            .len()
            .saturating_add(self.relationship_tombstones.len()) as u64;
        [
            self.nodes.delta_pressure_bytes(),
            self.relationships.delta_pressure_bytes(),
            self.outgoing.delta_pressure_bytes(),
            self.incoming.delta_pressure_bytes(),
            self.property_index.delta_pressure_bytes(),
            self.composite_property_index.delta_pressure_bytes(),
            self.full_text_property_index.delta_pressure_bytes(),
            self.relationship_property_index.delta_pressure_bytes(),
            tombstones.saturating_mul(32),
        ]
        .into_iter()
        .fold(0u64, u64::saturating_add)
    }

    #[cfg(test)]
    pub(super) fn estimated_delta_resident_bytes_reference(&self) -> u64 {
        let record_bytes = self
            .nodes
            .values()
            .fold(0u64, |bytes, node| {
                bytes.saturating_add(estimated_node_record_bytes(node))
            })
            .saturating_add(
                self.relationships
                    .values()
                    .fold(0u64, |bytes, relationship| {
                        bytes.saturating_add(estimated_relationship_record_bytes(relationship))
                    }),
            );
        let tombstone_bytes = (self
            .node_tombstones
            .len()
            .saturating_add(self.relationship_tombstones.len())
            as u64)
            .saturating_mul(32);
        let adjacency_bytes =
            self.outgoing
                .values()
                .chain(self.incoming.values())
                .fold(0u64, |bytes, posting| {
                    bytes
                        .saturating_add(48)
                        .saturating_add((posting.len() as u64).saturating_mul(24))
                });
        let node_index_bytes = self
            .property_index
            .values()
            .chain(self.composite_property_index.values())
            .chain(self.full_text_property_index.values())
            .fold(0u64, |bytes, posting| {
                bytes
                    .saturating_add(64)
                    .saturating_add((posting.len() as u64).saturating_mul(24))
            });
        let relationship_index_bytes =
            self.relationship_property_index
                .values()
                .fold(0u64, |bytes, posting| {
                    bytes
                        .saturating_add(64)
                        .saturating_add((posting.len() as u64).saturating_mul(24))
                });
        record_bytes
            .saturating_add(tombstone_bytes)
            .saturating_add(adjacency_bytes)
            .saturating_add(node_index_bytes)
            .saturating_add(relationship_index_bytes)
    }

    /// Logical bytes of the canonical base plus every resident or delta
    /// record. Constant time: node and relationship maps maintain the sum of
    /// the same per-record estimate on every insert, update and removal, so
    /// commit admission and pressure reports do not grow with the graph
    /// (#2032). [`Self::estimated_logical_record_bytes_reference`] is the
    /// full-walk reference.
    #[doc(hidden)]
    pub fn estimated_logical_record_bytes(&self) -> u64 {
        self.canonical_base
            .as_ref()
            .map_or(0, |reader| reader.manifest().artifact_len)
            .saturating_add(self.nodes.delta_pressure_bytes())
            .saturating_add(self.relationships.delta_pressure_bytes())
    }

    /// Full-walk reference for [`Self::estimated_logical_record_bytes`], for
    /// tests and consistency checks. Each call counts one walk.
    #[doc(hidden)]
    pub fn estimated_logical_record_bytes_reference(&self) -> u64 {
        self.logical_record_byte_walks
            .fetch_add(1, AtomicOrdering::Relaxed);
        let base_bytes = self
            .canonical_base
            .as_ref()
            .map_or(0, |reader| reader.manifest().artifact_len);
        self.nodes
            .values()
            .fold(base_bytes, |bytes, node| {
                bytes.saturating_add(estimated_node_record_bytes(node))
            })
            .saturating_add(self.relationships.values().fold(0, |bytes, relationship| {
                bytes.saturating_add(estimated_relationship_record_bytes(relationship))
            }))
    }

    /// Full logical-record walks performed by this database's stores.
    #[doc(hidden)]
    pub fn logical_record_byte_walks(&self) -> u64 {
        self.logical_record_byte_walks.load(AtomicOrdering::Relaxed)
    }
}
