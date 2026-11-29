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

//! Shadow recovery state for canonical relational row-page roots.

#[doc(hidden)]
pub use hawdb_storage::relational_row_workspace::RelationalTransactionRowView;
use hawdb_storage::relational_row_workspace::{
    hydrate_sparse_relational_workspace, nonzero_min, RelationalSparseLiveHydrationOptions,
    RelationalSparseLiveHydrationReport,
};
pub(super) use hawdb_storage::relational_row_workspace::{
    RelationalProvenAbsenceConstraintIndex, RelationalSparseLiveWorkspace,
};

use super::{GraphStore, RelationalOverflowCompactionConfig};
use hawdb_storage::{
    config::StorageResidencyMode,
    relational::{
        RelationalConstraintIndex, RelationalError, RelationalHydrationBudget,
        RelationalIndexChangeCapture, RelationalIndexChangeCaptureLimits,
        RelationalMutationOutcome, RelationalOverflowReferenceSet,
        RelationalOverflowReferenceSetBuilder, RelationalOverflowReferenceSortReport,
        RelationalRecoveryFence, RelationalRecoverySourceIdentity, RelationalReplayAccess,
        RelationalReplayAccessSet, RelationalRowChangeCapture, RelationalRowChangeCaptureLimits,
        RelationalRowDeltaBuilder, RelationalRowDeltaError, RelationalRowDeltaReader,
        RelationalRowDeltaReport, RelationalRowPageCheckpointError, RelationalRowPageLiveError,
        RelationalRowPageMutationError, RelationalRowPageMutationPlanner,
        RelationalRowPageProjectedRange, RelationalRowPagePublicationConfig,
        RelationalRowPageReadView, RelationalRowPageRecoveredValue, RelationalRowPageRootReader,
        RelationalRowPageSnapshotReadError, RelationalRowPageSnapshotReadLimits,
        RelationalRowPageSnapshotReader, RelationalRowPageTableDelta, RelationalSparseLiveStage,
        RelationalSparseRecoveryRow, RelationalState, RelationalTransaction, RelationalValue,
    },
};
use std::collections::{BTreeMap, BTreeSet};
use std::num::{NonZeroU64, NonZeroUsize};
use std::ops::Bound;
use std::sync::Arc;

#[cfg(test)]
use hawdb_storage::relational::RelationalRowDeltaConfig;
pub use hawdb_storage::relational::RelationalRowPageRecoveryStatus;

pub(super) use hawdb_storage::relational::{
    RelationalRowLiveUnavailable, RelationalRowPageServingResources, RelationalRowPageState,
};

// Test hooks stay compiled in every build, like the other `*_for_test`
// storage hooks, because Bazel builds root tests against the non-test
// storage library. The fast path is one relaxed load.
static ROW_PUBLICATION_CONFIG_OVERRIDE_ACTIVE: std::sync::atomic::AtomicBool =
    std::sync::atomic::AtomicBool::new(false);

static ROW_PUBLICATION_CONFIG_OVERRIDES: std::sync::Mutex<
    Vec<(std::path::PathBuf, RelationalRowPagePublicationConfig)>,
> = std::sync::Mutex::new(Vec::new());

/// Overrides the canonical checkpoint row-page publication config for
/// databases below `directory`, or removes the override. Test support only:
/// it lets tests force a small dirty budget for one database (#1593).
#[doc(hidden)]
pub fn set_relational_row_publication_config_override_for_test(
    directory: &std::path::Path,
    config: Option<RelationalRowPagePublicationConfig>,
) {
    let mut overrides = ROW_PUBLICATION_CONFIG_OVERRIDES
        .lock()
        .unwrap_or_else(|error| error.into_inner());
    overrides.retain(|(path, _)| path != directory);
    if let Some(config) = config {
        overrides.push((directory.to_path_buf(), config));
    }
    ROW_PUBLICATION_CONFIG_OVERRIDE_ACTIVE
        .store(!overrides.is_empty(), std::sync::atomic::Ordering::Relaxed);
}

/// The row-page publication config of an ordinary canonical checkpoint.
pub(super) fn canonical_row_publication_config(
    root: &std::path::Path,
) -> RelationalRowPagePublicationConfig {
    if ROW_PUBLICATION_CONFIG_OVERRIDE_ACTIVE.load(std::sync::atomic::Ordering::Relaxed)
        && let Some((_, config)) = ROW_PUBLICATION_CONFIG_OVERRIDES
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .iter()
            .find(|(path, _)| root.starts_with(path))
    {
        return *config;
    }
    RelationalRowPagePublicationConfig::default()
}

/// A refused working-memory charge of the row checkpoint capture or planner,
/// typed as the memory budget refusal it is (#2065): never `Storage`, never
/// poisoning. Inside the automatic owner's classified preparation the same
/// refusal is also recorded as a deferred memory denial, so the owner waits
/// for memory to free and retries instead of counting an operation failure.
fn checkpoint_memory_refusal(
    error: &crate::background::CheckpointWorkError,
    owner: &str,
) -> crate::error::HawDBError {
    // The governor decides retryability: a denial that fits its memory
    // capacity is crowded out by other work; one above it never fits. A
    // static reservation ceiling is never retryable (#2081).
    let (requested, budget, retryable) = match error {
        crate::background::CheckpointWorkError::Memory(
            hawdb_core::RuntimeMemoryError::ReservationExceeded {
                requested_bytes,
                available_bytes,
            },
        ) => (*requested_bytes, *available_bytes, false),
        crate::background::CheckpointWorkError::Memory(
            hawdb_core::RuntimeMemoryError::AdmissionDenied {
                requested_bytes,
                available_bytes,
                retryable,
            },
        ) => (*requested_bytes, *available_bytes, *retryable),
        crate::background::CheckpointWorkError::Memory(
            hawdb_core::RuntimeMemoryError::Pressure,
        ) => (0, 0, true),
        error => return crate::error::HawDBError::from_storage_error(error.clone()),
    };
    hawdb_core::ResourceBudgetError {
        resource: hawdb_core::ResourceBudgetKind::MemoryBytes,
        scope: hawdb_core::ResourceBudgetScope::Operator,
        owner: owner.into(),
        memory_class: Some("checkpoint_working_memory"),
        requested,
        used: 0,
        budget,
        budget_option: "RuntimeTaskContext.memory_reservation.memory_bytes",
        message: format!("{owner} exceeded the checkpoint memory reservation: {error}"),
        retryable,
    }
    .into()
}

/// The bound of one checkpoint's row change capture: the recovery delta and
/// the live overlay under its base (#2065).
///
/// Live admission charges the delta with the overlay, so their changes fit
/// one live envelope together: at most `max_entries` recorded versions and
/// `max_bytes` resident bytes. A capture holds each distinct key once, with
/// encoded bytes no larger than its admission charge, but its conservative
/// peak adds a key-set entry per key to the change slot and key that
/// admission charged; that addition is smaller than the change charge itself.
/// So twice the live limits hold every capture of a debt that admission
/// accepted, and its memory stays within two envelopes.
///
/// Before #2065 admission charged the overlay alone, leaving up to a delta
/// plus a full overlay (or both recovered from the WAL as one delta). Twice
/// the limits also hold that debt, so a store written by an earlier release
/// drains instead of refusing every checkpoint. The row-page planner collects
/// each table's changes under the same limits. Encoded bytes stay within the
/// publication's dirty budget.
pub(super) fn checkpoint_capture_limits(
    live: RelationalRowChangeCaptureLimits,
    config: RelationalRowPagePublicationConfig,
) -> RelationalRowChangeCaptureLimits {
    const TWO: NonZeroUsize = NonZeroUsize::new(2).unwrap();
    RelationalRowChangeCaptureLimits {
        max_entries: live.max_entries.saturating_mul(TWO),
        max_bytes: nonzero_min(
            live.max_bytes.saturating_mul(TWO),
            NonZeroUsize::new(usize::try_from(config.max_dirty_bytes.get()).unwrap_or(usize::MAX))
                .unwrap(),
        ),
    }
}

pub(super) struct RelationalRowPageCheckpointPlan {
    pub base: Option<Arc<RelationalRowPageRootReader>>,
    pub deltas: Vec<RelationalRowPageTableDelta>,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(super) struct RelationalOverflowClosureScanReport {
    pub tables_scanned: usize,
    pub rows_scanned: usize,
    pub pages_read: usize,
    pub row_bytes_read: usize,
    pub hydrated_values: usize,
    pub overlay_entries: usize,
    pub overlay_bytes: usize,
    pub sort: RelationalOverflowReferenceSortReport,
}

#[cfg(any(test, feature = "test-support", debug_assertions))]
thread_local! {
    static DISCARD_READ_ONLY_ROW_REPLAY: std::cell::Cell<bool> =
        const { std::cell::Cell::new(false) };
}

/// While alive, read-only recovery on this thread discards its in-memory row
/// view at the first replayed commit, as when a commit exceeds the live
/// limits, so tests can observe the fallback (#2029).
#[cfg(any(test, feature = "test-support", debug_assertions))]
#[doc(hidden)]
#[must_use]
pub struct DiscardReadOnlyRowReplay(());

#[cfg(any(test, feature = "test-support", debug_assertions))]
impl DiscardReadOnlyRowReplay {
    pub fn arm() -> Self {
        DISCARD_READ_ONLY_ROW_REPLAY.with(|flag| flag.set(true));
        Self(())
    }
}

#[cfg(any(test, feature = "test-support", debug_assertions))]
impl Drop for DiscardReadOnlyRowReplay {
    fn drop(&mut self) {
        DISCARD_READ_ONLY_ROW_REPLAY.with(|flag| flag.set(false));
    }
}

impl GraphStore {
    #[doc(hidden)]
    pub fn set_relational_monotonic_append_fast_path_enabled(&mut self, enabled: bool) {
        self.relational_row_pages.monotonic_append_fast_path_enabled = enabled;
    }

    /// Selects whether checkpoints also write the legacy full-row relational
    /// file. The canonical row-page and overflow roots carry the complete
    /// relational state either way (#1737). The legacy file does not let releases
    /// before persistent format 7 reopen the database: they refuse the v2
    /// storage manifest every checkpoint publishes (#1976).
    pub fn set_legacy_relational_checkpoint_file_enabled(&mut self, enabled: bool) {
        self.legacy_relational_checkpoint_file = enabled;
    }

    pub(super) fn activate_out_of_core_relational_rows(&mut self) -> crate::error::Result<()> {
        if self.residency_mode != StorageResidencyMode::OutOfCore
            || !matches!(
                self.relational_checkpoint_index_load(),
                hawdb_storage::relational::RelationalCheckpointIndexLoad::OmitMaterializedPostings
            )
            || self.relational_state.is_empty()
        {
            return Ok(());
        }
        self.open_relational_row_snapshot_reader()?.ok_or_else(|| {
            crate::error::HawDBError::StorageIntegrity(
                "out-of-core relational activation requires a canonical row view".to_string(),
            )
        })?;
        if !self
            .relational_index_shadow
            .residency_report(self.commit_epoch)
            .serving
        {
            return Err(crate::error::HawDBError::StorageIntegrity(
                "out-of-core relational activation requires an authoritative index view"
                    .to_string(),
            ));
        }
        if self.relational_state.canonical_row_metadata_only() {
            return Ok(());
        }
        let read_only = self
            .durable
            .as_ref()
            .is_some_and(|durable| durable.read_only);
        if !read_only {
            return Err(crate::error::HawDBError::StorageIntegrity(
                "writable out-of-core relational activation did not mount canonical metadata-only rows"
                    .to_string(),
            ));
        }
        self.relational_state.omit_materialized_rows();
        Ok(())
    }

    pub(super) fn plan_relational_row_page_checkpoint(
        &self,
        base: Option<RelationalRowPageRootReader>,
        generation: u64,
        source_commit_epoch: u64,
        config: RelationalRowPagePublicationConfig,
        work: &crate::background::CheckpointWorkContext,
    ) -> crate::error::Result<RelationalRowPageCheckpointPlan> {
        let Some(base) = base else {
            return self.plan_relational_row_page_rebuild(generation, source_commit_epoch, config);
        };
        // A pending schema checkpoint keeps the other tables incremental when
        // its rewrite view is current and every rewritten table still exists
        // with resident rows. A dropped table, a later commit or an
        // out-of-core state falls back to a full rebuild (#1593).
        let (view, rewritten) = match self.relational_row_pages.read_view.as_ref() {
            Some(view) => (view, None),
            None => match self
                .relational_row_pages
                .schema_rewrite
                .as_ref()
                .filter(|rewrite| {
                    rewrite.view.identity().visible_commit_epoch == source_commit_epoch
                        && !self.relational_state.canonical_row_metadata_only()
                        && rewrite
                            .tables
                            .iter()
                            .all(|table| self.relational_state.table_schema(table).is_some())
                }) {
                Some(rewrite) => (&rewrite.view, Some(&rewrite.tables)),
                None => {
                    return self.plan_relational_row_page_rebuild(
                        generation,
                        source_commit_epoch,
                        config,
                    );
                }
            },
        };
        let is_rewritten = |table: &str| rewritten.is_some_and(|tables| tables.contains(table));
        let base = Arc::new(base);
        let identity = view.identity();
        let base_manifest = base.manifest();
        if identity.base_generation != base_manifest.generation
            || identity.base_commit_epoch != base_manifest.source_commit_epoch
            || identity.root_set_digest != base_manifest.root_set_digest
            || identity.visible_commit_epoch != source_commit_epoch
        {
            return Err(crate::error::HawDBError::Storage(format!(
                "relational row checkpoint view {identity:?} does not match base {}/{}/{} at source epoch {source_commit_epoch}",
                base_manifest.generation,
                base_manifest.source_commit_epoch,
                base_manifest.root_set_digest,
            )));
        }
        let metadata_only = self.relational_state.canonical_row_metadata_only();
        let capture_limits =
            checkpoint_capture_limits(self.relational_row_pages.live_limits, config);
        // The capture and the per-table change sets below are charged to the
        // checkpoint's runtime memory reservation before they grow, and stay
        // charged until planning ends (#2065).
        let (capture, mut capture_memory) = view
            .checkpoint_capture_with_memory(
                |table, primary_key| {
                    if metadata_only {
                        view.checkpoint_overlay_row(table, primary_key)
                    } else {
                        Ok(self.relational_state.row(table, primary_key).cloned())
                    }
                },
                capture_limits,
                work,
            )
            .map_err(|error| match &error {
                RelationalRowPageCheckpointError::Memory(work_error) => {
                    checkpoint_memory_refusal(work_error, "relational row checkpoint capture")
                }
                _ => crate::error::HawDBError::from_storage_error(error),
            })?;
        let RelationalRowChangeCapture::Captured { changes, .. } = capture else {
            return Err(crate::error::HawDBError::Storage(
                "relational row checkpoint capture was unexpectedly invalidated".to_string(),
            ));
        };
        // A rewritten table is replaced whole; its earlier changes are in it.
        let mut table_counts = BTreeMap::<&str, usize>::new();
        for change in changes.iter().filter(|change| !is_rewritten(&change.table)) {
            *table_counts.entry(change.table.as_str()).or_default() += 1;
        }
        let regrouped_bytes = table_counts
            .iter()
            .try_fold(0usize, |bytes, (table, count)| {
                count
                    .checked_mul(std::mem::size_of::<
                        hawdb_storage::relational::RelationalRowChange,
                    >())
                    .and_then(|vector| vector.checked_add(table.len()))
                    .and_then(|table_bytes| bytes.checked_add(table_bytes))
            })
            .and_then(|bytes| capture_memory.charged_bytes().checked_add(bytes))
            .ok_or_else(|| {
                crate::error::HawDBError::Storage(
                    "relational row checkpoint regrouping accounting overflow".to_string(),
                )
            })?;
        capture_memory.charge_to(regrouped_bytes).map_err(|error| {
            checkpoint_memory_refusal(&error, "relational row checkpoint capture")
        })?;
        let mut changes_by_table = table_counts
            .into_iter()
            .map(|(table, count)| (table.to_string(), Vec::with_capacity(count)))
            .collect::<BTreeMap<String, Vec<_>>>();
        for change in changes
            .into_iter()
            .filter(|change| !is_rewritten(&change.table))
        {
            changes_by_table
                .get_mut(change.table.as_str())
                .expect("every captured table was counted")
                .push(change);
        }
        // An insert followed by deletion can leave no row changes while still
        // advancing the allocation fence. Publish that metadata at checkpoint.
        for table in &base_manifest.tables {
            if !is_rewritten(&table.table)
                && self.relational_state.last_row_id(&table.table) != table.last_row_id
            {
                changes_by_table.entry(table.table.clone()).or_default();
            }
        }
        let changed_tables = changes_by_table.len() + rewritten.map_or(0, BTreeSet::len);
        if changed_tables > config.max_tables.get() {
            return Err(crate::error::HawDBError::Storage(format!(
                "relational row checkpoint changes reference {changed_tables} tables, exceeding limit {}",
                config.max_tables
            )));
        }
        let mut deltas = Vec::with_capacity(changes_by_table.len());
        let mut planned_dirty_pages = 0usize;
        let mut planned_dirty_bytes = 0u64;
        for (table, changes) in changes_by_table {
            let remaining_pages = config
                .max_dirty_pages
                .get()
                .checked_sub(planned_dirty_pages)
                .and_then(NonZeroUsize::new)
                .ok_or_else(|| {
                    crate::error::HawDBError::Storage(format!(
                        "relational row checkpoint exhausted its {} dirty-page limit before planning table {table}",
                        config.max_dirty_pages
                    ))
                })?;
            let remaining_bytes = config
                .max_dirty_bytes
                .get()
                .checked_sub(planned_dirty_bytes)
                .and_then(NonZeroU64::new)
                .ok_or_else(|| {
                    crate::error::HawDBError::Storage(format!(
                        "relational row checkpoint exhausted its {} dirty-byte limit before planning table {table}",
                        config.max_dirty_bytes
                    ))
                })?;
            let planner = RelationalRowPageMutationPlanner::new(
                Some(&base),
                generation,
                source_commit_epoch,
                RelationalRowPagePublicationConfig {
                    max_dirty_pages: remaining_pages,
                    max_dirty_bytes: remaining_bytes,
                    ..config
                },
            )
            .map_err(crate::error::HawDBError::from_storage_error)?
            .with_change_limits(capture_limits)
            .with_change_memory(work);
            let schema = self.relational_state.table_schema(&table).ok_or_else(|| {
                crate::error::HawDBError::Storage(format!(
                    "relational row checkpoint change references missing table {table}"
                ))
            })?;
            let recorded = base_manifest
                .tables
                .binary_search_by(|candidate| candidate.table.cmp(&table))
                .ok()
                .map(|index| base_manifest.tables[index].schema_digest);
            let schema_digest =
                crate::relational::schema_digest_for_binding(schema, recorded, None)
                    .map_err(crate::error::HawDBError::from_storage_error)?;
            let mut plan = planner
                .plan_table(&table, schema_digest, schema.columns.len(), changes)
                .map_err(|error| match &error {
                    RelationalRowPageMutationError::Memory(work_error) => {
                        checkpoint_memory_refusal(work_error, "relational row checkpoint planner")
                    }
                    _ => crate::error::HawDBError::from_storage_error(error),
                })?;
            planned_dirty_pages = planned_dirty_pages
                .checked_add(plan.dirty_pages)
                .ok_or_else(|| {
                    crate::error::HawDBError::Storage(
                        "relational row checkpoint dirty-page accounting overflow".to_string(),
                    )
                })?;
            // Encoded page bytes, not the v1 slot (#1593); see
            // `RelationalRowPagePublicationConfig::max_dirty_bytes`.
            let mut table_dirty_bytes = 0u64;
            for page in &plan.delta.dirty_pages {
                table_dirty_bytes = page
                    .encoded_len(config.page_limits)
                    .ok()
                    .and_then(|bytes| table_dirty_bytes.checked_add(bytes))
                    .ok_or_else(|| {
                        crate::error::HawDBError::Storage(
                            "relational row checkpoint dirty-byte accounting overflow".to_string(),
                        )
                    })?;
            }
            planned_dirty_bytes = planned_dirty_bytes
                .checked_add(table_dirty_bytes)
                .ok_or_else(|| {
                    crate::error::HawDBError::Storage(
                        "relational row checkpoint dirty-byte accounting overflow".to_string(),
                    )
                })?;
            plan.delta.last_row_id = self.relational_state.last_row_id(&table);
            deltas.push(plan.delta);
        }
        for table in rewritten.into_iter().flatten() {
            let remaining_pages = config
                .max_dirty_pages
                .get()
                .checked_sub(planned_dirty_pages)
                .and_then(NonZeroUsize::new)
                .ok_or_else(|| {
                    crate::error::HawDBError::Storage(format!(
                        "relational row checkpoint exhausted its {} dirty-page limit before rewriting table {table}",
                        config.max_dirty_pages
                    ))
                })?;
            let remaining_bytes = config
                .max_dirty_bytes
                .get()
                .checked_sub(planned_dirty_bytes)
                .and_then(NonZeroU64::new)
                .ok_or_else(|| {
                    crate::error::HawDBError::Storage(format!(
                        "relational row checkpoint exhausted its {} dirty-byte limit before rewriting table {table}",
                        config.max_dirty_bytes
                    ))
                })?;
            // Continue the base table's page-id allocator.
            let next_page_id = base
                .table_root(table)
                .ok()
                .map_or(NonZeroU64::MIN, |root| root.next_page_id);
            // `table_root` reports a table absent from the base (CREATE
            // TABLE) as an error; such a table starts its allocator at 1.
            let delta = self
                .relational_state
                .row_page_table_replacement_delta(
                    table,
                    generation,
                    source_commit_epoch,
                    next_page_id,
                    RelationalRowPagePublicationConfig {
                        max_dirty_pages: remaining_pages,
                        max_dirty_bytes: remaining_bytes,
                        ..config
                    },
                )
                .map_err(crate::error::HawDBError::from_storage_error)?;
            planned_dirty_pages = planned_dirty_pages
                .checked_add(delta.dirty_pages.len())
                .ok_or_else(|| {
                    crate::error::HawDBError::Storage(
                        "relational row checkpoint dirty-page accounting overflow".to_string(),
                    )
                })?;
            for page in &delta.dirty_pages {
                planned_dirty_bytes = page
                    .encoded_len(config.page_limits)
                    .ok()
                    .and_then(|bytes| planned_dirty_bytes.checked_add(bytes))
                    .ok_or_else(|| {
                        crate::error::HawDBError::Storage(
                            "relational row checkpoint dirty-byte accounting overflow".to_string(),
                        )
                    })?;
            }
            deltas.push(delta);
        }
        Ok(RelationalRowPageCheckpointPlan {
            base: Some(base),
            deltas,
        })
    }

    fn plan_relational_row_page_rebuild(
        &self,
        generation: u64,
        source_commit_epoch: u64,
        config: RelationalRowPagePublicationConfig,
    ) -> crate::error::Result<RelationalRowPageCheckpointPlan> {
        let deltas = self
            .relational_state
            .row_page_snapshot_deltas(generation, source_commit_epoch, config)
            .map_err(crate::error::HawDBError::from_storage_error)?;
        Ok(RelationalRowPageCheckpointPlan { base: None, deltas })
    }

    pub(super) fn mount_relational_row_pages_for_recovery(&mut self) -> crate::error::Result<()> {
        let Some(durable) = self.durable.as_ref() else {
            return Ok(());
        };
        if durable.checkpoint_epoch == 0 {
            self.relational_row_pages = RelationalRowPageState::default();
            return Ok(());
        }
        let checkpoint_generation = durable.checkpoint_epoch;
        let checkpoint_commit_epoch = durable.checkpoint_commit_epoch;
        let read_only = !durable.recovery_artifact_writes_allowed;
        let root = durable.root_path().to_path_buf();
        let delta_config = self.relational_row_pages.delta_config;
        let overflow_root = Arc::new(durable.open_bound_relational_overflow()?);
        let reader = durable.open_bound_relational_row_pages(&overflow_root)?;
        let manifest = reader.manifest();
        if manifest.generation != checkpoint_generation
            || manifest.source_commit_epoch != checkpoint_commit_epoch
        {
            return Err(crate::error::HawDBError::Storage(format!(
                "canonical relational row root {}/{} does not match checkpoint {checkpoint_generation}/{checkpoint_commit_epoch}",
                manifest.generation, manifest.source_commit_epoch
            )));
        }
        let root_pages = manifest.root_page_count;
        let generation = manifest.generation;
        let source_commit_epoch = manifest.source_commit_epoch;
        RelationalRowDeltaBuilder::validate_base_state(
            &reader,
            &self.relational_state,
            delta_config,
        )
        .map_err(|error| {
            crate::error::HawDBError::or_stop(&error, || {
                crate::error::HawDBError::Storage(format!(
                    "canonical relational row root could not be pinned: {error}"
                ))
            })
        })?;
        let expected_previous =
            match RelationalRowDeltaReader::latest_generation(&root, delta_config) {
                Ok(generation) => generation,
                Err(error) => {
                    self.mark_relational_row_page_recovery_unavailable(
                        self.commit_epoch,
                        format!("published relational row delta selector is invalid: {error}"),
                    );
                    return Ok(());
                }
            };
        let reader = Arc::new(reader);
        let base_view = Arc::new(RelationalRowPageReadView::from_base(Arc::clone(&reader)));
        self.relational_row_pages.read_only_replay_view = read_only.then(|| Arc::clone(&base_view));
        self.relational_row_pages.read_view = Some(base_view);
        self.relational_row_pages.serving_resources =
            Some(Arc::new(RelationalRowPageServingResources {
                base_overflow: overflow_root,
                cache: Arc::clone(&durable.segment_cache),
                store_id: durable.store_id(),
            }));
        self.relational_row_pages.recovery_report = None;
        self.relational_row_pages.schema_checkpoint_required = false;
        self.relational_row_pages.schema_checkpoint_deferred = None;
        self.relational_row_pages.schema_rewrite = None;
        self.relational_row_pages.schema_checkpoint_can_wait = false;
        self.relational_row_pages.recovery_status =
            RelationalRowPageRecoveryStatus::CheckpointReady {
                generation,
                source_commit_epoch,
                root_pages,
            };
        if !read_only {
            match RelationalRowDeltaBuilder::new_for_checkpoint_recovery(
                &root,
                &reader,
                expected_previous,
                &self.relational_state,
                delta_config,
            ) {
                Ok(builder) => self.relational_row_pages.recovery_builder = Some(builder),
                Err(error) => self.mark_relational_row_page_recovery_unavailable(
                    self.commit_epoch,
                    format!("relational row recovery builder could not start: {error}"),
                ),
            }
        }
        Ok(())
    }

    /// The #2065 envelope of one checkpoint's relational row charges: the
    /// capture, and the planner's change set of each table, each charge at
    /// most `max_bytes` (their `CheckpointMemoryCharge` cap), so the row part
    /// of a checkpoint's working memory stays within twice it (#2081).
    #[doc(hidden)]
    pub fn checkpoint_row_capture_limits(&self) -> RelationalRowChangeCaptureLimits {
        let config = self
            .durable
            .as_ref()
            .map_or_else(RelationalRowPagePublicationConfig::default, |durable| {
                canonical_row_publication_config(durable.root_path())
            });
        checkpoint_capture_limits(self.relational_row_pages.live_limits, config)
    }

    pub(super) fn relational_row_recovery_capture_limits(
        &self,
    ) -> Option<RelationalRowChangeCaptureLimits> {
        self.relational_row_pages
            .recovery_builder
            .as_ref()
            .map(RelationalRowDeltaBuilder::capture_limits)
            .or_else(|| {
                (self
                    .durable
                    .as_ref()
                    .is_some_and(|durable| durable.read_only)
                    && self.relational_row_pages.read_view.is_some())
                .then(|| self.relational_row_pages.delta_config.capture_limits())
            })
    }

    /// Hydrates exactly one authenticated WAL access set without attaching the
    /// checkpoint rows to the metadata-only relational state.
    ///
    /// Earlier WAL rows are read from the unpublished recovery builder first;
    /// only misses reach the immutable checkpoint root. Sparse staging admits
    /// the returned vector again before it can affect logical row counts.
    pub(super) fn hydrate_sparse_relational_recovery_access(
        &self,
        replay_access: &RelationalReplayAccessSet,
        limits: RelationalRowChangeCaptureLimits,
    ) -> Result<Vec<RelationalSparseRecoveryRow>, RelationalError> {
        self.hydrate_sparse_relational_recovery_access_with_work_context(
            replay_access,
            limits,
            None,
        )
    }

    pub(super) fn hydrate_sparse_relational_recovery_access_with_work_context(
        &self,
        replay_access: &RelationalReplayAccessSet,
        limits: RelationalRowChangeCaptureLimits,
        allocations: Option<&crate::background::CheckpointDecodeContext>,
    ) -> Result<Vec<RelationalSparseRecoveryRow>, RelationalError> {
        if !self.relational_state.canonical_row_metadata_only() {
            return Err(RelationalError::Admission(
                "sparse WAL hydration requires canonical metadata-only relational state"
                    .to_string(),
            ));
        }
        if replay_access.entries().len() > limits.max_entries.get() {
            return Err(RelationalError::Admission(format!(
                "sparse WAL hydration contains {} entries, exceeding limit {}",
                replay_access.entries().len(),
                limits.max_entries
            )));
        }
        let builder = self
            .relational_row_pages
            .recovery_builder
            .as_ref()
            .ok_or_else(|| {
                RelationalError::Corruption(
                    "sparse WAL hydration requires an unpublished row recovery builder".to_string(),
                )
            })?;
        let view = self
            .relational_row_pages
            .read_view
            .as_ref()
            .ok_or_else(|| {
                RelationalError::Corruption(
                    "sparse WAL hydration requires a pinned checkpoint row view".to_string(),
                )
            })?;
        let resources = self
            .relational_row_pages
            .serving_resources
            .as_ref()
            .ok_or_else(|| {
                RelationalError::Corruption(
                    "sparse WAL hydration requires pinned row serving resources".to_string(),
                )
            })?;
        let base_view = Arc::new(RelationalRowPageReadView::from_base(view.pinned_base()));
        let reader = RelationalRowPageSnapshotReader::new(
            base_view,
            Arc::clone(&resources.base_overflow),
            None,
            Arc::clone(&resources.cache),
            resources.store_id,
        )
        .map_err(map_sparse_snapshot_read_error)?;
        let max_bytes = limits.max_bytes.get();
        let mut hydration = RelationalHydrationBudget {
            max_rows: limits.max_entries.get(),
            max_compressed_bytes: max_bytes,
            max_decompressed_bytes: max_bytes,
            max_memory_bytes: max_bytes,
            ..RelationalHydrationBudget::default()
        };
        let default_task = hawdb_core::RuntimeTaskContext::default();
        let task = allocations.map_or(&default_task, |context| context.task_context());
        // Requested-field vectors are scratch, unlike returned access rows.
        // Destroy the map before refunding its separate allocation inventory.
        let fields_allocations =
            allocations.map(|context| crate::background::CheckpointDecodeContext {
                work: context.work.clone(),
                memory: Default::default(),
            });
        let mut requested_fields = BTreeMap::<&str, Vec<usize>>::new();
        let mut fields_memory = crate::projection::predicate_checkpoint::decode::MapMemory::<(
            &str,
            Vec<usize>,
        )>::default();
        let mut hydrated = match allocations {
            Some(context) => context
                .vector_capacity(replay_access.entries().len())
                .map_err(RelationalError::from_admission)?,
            None => Vec::with_capacity(replay_access.entries().len()),
        };
        let mut read_bytes = 0usize;
        for access in replay_access.entries() {
            if let Some(context) = allocations {
                context.checkpoint().map_err(RelationalError::from_work)?;
            }
            let schema = self
                .relational_state
                .table_schema(&access.table)
                .ok_or_else(|| {
                    RelationalError::Corruption(format!(
                        "sparse WAL access references unknown table {}",
                        access.table
                    ))
                })?;
            let column_count = schema.columns.len();
            let table = match allocations {
                Some(context) => std::borrow::Cow::Owned(
                    context
                        .string(&access.table)
                        .map_err(RelationalError::from_admission)?,
                ),
                None => std::borrow::Cow::Borrowed(access.table.as_str()),
            };
            let primary_key = match allocations {
                Some(context) => std::borrow::Cow::Owned(
                    clone_sparse_recovery_key_with_work_context(&access.primary_key, context)?,
                ),
                None => std::borrow::Cow::Borrowed(&access.primary_key),
            };
            if !requested_fields.contains_key(access.table.as_str()) {
                let fields = match fields_allocations.as_ref() {
                    Some(context) => {
                        fields_memory
                            .before_insert(requested_fields.len(), context)
                            .map_err(RelationalError::from_admission)?;
                        let mut fields = context
                            .vector_capacity(column_count)
                            .map_err(RelationalError::from_admission)?;
                        fields.extend(0..column_count);
                        fields
                    }
                    None => (0..column_count).collect(),
                };
                requested_fields.insert(access.table.as_str(), fields);
            }
            let fields = requested_fields
                .get(access.table.as_str())
                .expect("requested fields initialized");
            let (staged, recovery_report) = builder
                .lookup_staged_with_allocations(table.as_ref(), primary_key.as_ref(), allocations)
                .map_err(map_sparse_row_delta_error)?;
            charge_sparse_recovery_read_bytes(
                &mut read_bytes,
                recovery_report.bytes_read,
                max_bytes,
            )?;
            let row = match staged {
                Some(RelationalRowPageRecoveredValue::Present(row)) => Some(
                    self.relational_state
                        .hydrate_owned_sparse_recovery_row_with_context(
                            row,
                            &mut hydration,
                            Some(task),
                            allocations,
                        )?,
                ),
                Some(RelationalRowPageRecoveredValue::Deleted) => None,
                None => {
                    let remaining_bytes = max_bytes.checked_sub(read_bytes).ok_or_else(|| {
                        RelationalError::Admission(
                            "sparse WAL hydration read-byte accounting underflow".to_string(),
                        )
                    })?;
                    let Some(remaining_bytes) = NonZeroUsize::new(remaining_bytes) else {
                        return Err(RelationalError::Admission(format!(
                            "sparse WAL hydration exhausted its {max_bytes}-byte read limit"
                        )));
                    };
                    let mut snapshot_limits = RelationalRowPageSnapshotReadLimits {
                        max_overlay_entries: limits.max_entries,
                        max_overlay_bytes: limits.max_bytes,
                        ..RelationalRowPageSnapshotReadLimits::default()
                    };
                    snapshot_limits.demand.max_bytes = remaining_bytes;
                    let point = match allocations {
                        Some(context) => reader.point_projected_with_hydration_mode(
                            crate::relational::CheckpointSnapshotPointRequest {
                                table: table.as_ref(),
                                primary_key: primary_key.as_ref(),
                                requested_fields: fields,
                                limits: snapshot_limits,
                                hydration: &mut hydration,
                                task,
                                hydration_fields: Some(fields),
                                allocations: Some(context),
                            },
                        ),
                        None => reader.point_projected(
                            table.as_ref(),
                            primary_key.as_ref(),
                            fields,
                            snapshot_limits,
                            &mut hydration,
                            task,
                        ),
                    };
                    let (projected, point_report) =
                        point.map_err(map_sparse_snapshot_read_error)?;
                    charge_sparse_recovery_read_bytes(
                        &mut read_bytes,
                        u64::try_from(point_report.demand.bytes_read).map_err(|_| {
                            RelationalError::Admission(
                                "sparse WAL checkpoint read bytes exceed u64".to_string(),
                            )
                        })?,
                        max_bytes,
                    )?;
                    projected
                        .map(|projected| {
                            if projected.fields.len() != column_count
                                || projected
                                    .fields
                                    .iter()
                                    .enumerate()
                                    .any(|(ordinal, field)| field.ordinal != ordinal)
                            {
                                return Err(RelationalError::Corruption(format!(
                                    "sparse WAL point read returned an incomplete row for {}",
                                    access.table
                                )));
                            }
                            projected.into_relational_row_with_allocations(allocations)
                        })
                        .transpose()?
                }
            };
            hydrated.push(RelationalSparseRecoveryRow {
                table: table.into_owned(),
                primary_key: primary_key.into_owned(),
                row,
            });
        }
        Ok(hydrated)
    }

    /// Closes one live transaction's exact row and constraint working set
    /// against a generation-pinned canonical snapshot before WAL publication.
    pub(super) fn hydrate_sparse_relational_live_workspace(
        &self,
        transaction: &RelationalTransaction,
        index_capture_limits: RelationalIndexChangeCaptureLimits,
        row_capture_limits: RelationalRowChangeCaptureLimits,
        constraint_index: &dyn RelationalConstraintIndex,
    ) -> Result<RelationalSparseLiveWorkspace, RelationalError> {
        let reader = self
            .open_relational_row_snapshot_reader()
            .map_err(|error| RelationalError::Corruption(error.to_string()))?
            .ok_or_else(|| {
                RelationalError::Corruption(
                    "sparse relational live hydration requires a canonical row snapshot"
                        .to_string(),
                )
            })?;
        self.hydrate_sparse_relational_workspace_with_report(
            &self.relational_state,
            reader,
            transaction,
            index_capture_limits,
            row_capture_limits,
            constraint_index,
        )
        .map(
            |(rows, _, proven_absent_primary_keys)| RelationalSparseLiveWorkspace {
                rows,
                proven_absent_primary_keys,
            },
        )
    }

    #[doc(hidden)]
    pub fn stage_sparse_relational_transaction_statement(
        &self,
        state: &RelationalState,
        rows: &RelationalTransactionRowView,
        transaction: RelationalTransaction,
        constraint_index: &dyn RelationalConstraintIndex,
        capture_mutation_rows: bool,
    ) -> Result<
        (
            RelationalState,
            RelationalIndexChangeCapture,
            RelationalRowChangeCapture,
            Vec<RelationalMutationOutcome>,
        ),
        RelationalError,
    > {
        let index_capture_limits =
            self.relational_index_live_capture_limits().ok_or_else(|| {
                RelationalError::Corruption(
                    "sparse relational transaction requires authoritative index limits".to_string(),
                )
            })?;
        let row_capture_limits = self.relational_row_live_capture_limits().ok_or_else(|| {
            RelationalError::Corruption(
                "sparse relational transaction requires canonical row limits".to_string(),
            )
        })?;
        let reader = self
            .open_relational_transaction_row_snapshot_reader(rows)
            .map_err(|error| RelationalError::Corruption(error.to_string()))?;
        let (hydrated_workspace, _, proven_absent_primary_keys) = self
            .hydrate_sparse_relational_workspace_with_report(
                state,
                reader,
                &transaction,
                index_capture_limits,
                row_capture_limits,
                constraint_index,
            )?;
        let proven_constraint_index = RelationalProvenAbsenceConstraintIndex::new(
            constraint_index,
            &proven_absent_primary_keys,
        );
        state
            .stage_sparse_transaction_with_authoritative_replay_access_outcomes_and_row_capture(
                RelationalSparseLiveStage {
                    transaction,
                    hydrated_workspace,
                    mutation_limits: self.relational_mutation_limits,
                    overflow_config: self.relational_overflow_config,
                    index_capture_limits,
                    row_capture_limits,
                    constraint_index: &proven_constraint_index,
                },
                capture_mutation_rows,
            )
            .map(|(next, index_capture, row_capture, _, outcomes)| {
                (next, index_capture, row_capture, outcomes)
            })
    }

    fn hydrate_sparse_relational_workspace_with_report(
        &self,
        state: &RelationalState,
        reader: RelationalRowPageSnapshotReader,
        transaction: &RelationalTransaction,
        index_capture_limits: RelationalIndexChangeCaptureLimits,
        row_capture_limits: RelationalRowChangeCaptureLimits,
        constraint_index: &dyn RelationalConstraintIndex,
    ) -> Result<
        (
            Vec<RelationalSparseRecoveryRow>,
            RelationalSparseLiveHydrationReport,
            BTreeSet<RelationalReplayAccess>,
        ),
        RelationalError,
    > {
        hydrate_sparse_relational_workspace(
            state,
            reader,
            transaction,
            constraint_index,
            RelationalSparseLiveHydrationOptions {
                mutation_limits: self.relational_mutation_limits,
                overflow_config: self.relational_overflow_config,
                index_capture_limits,
                row_capture_limits,
                monotonic_append_fast_path_enabled: self
                    .relational_row_pages
                    .monotonic_append_fast_path_enabled,
            },
            Arc::clone(&self.relational_row_pages.monotonic_append_metrics),
        )
    }

    pub(super) fn record_relational_row_recovery_capture_with_work_context(
        &mut self,
        epoch: u64,
        capture: Option<RelationalRowChangeCapture>,
        work: Option<&crate::background::CheckpointWorkContext>,
    ) -> Result<(), RelationalError> {
        let Some(capture) = capture else {
            return Ok(());
        };
        if let RelationalRowChangeCapture::RequiresCheckpoint { tables, .. } = &capture {
            // A schema rewrite cannot be served from an in-memory view.
            self.relational_row_pages.read_only_replay_view = None;
            self.mark_relational_row_page_schema_checkpoint_required(epoch, tables.clone());
            return Ok(());
        }
        let Some(mut builder) = self.relational_row_pages.recovery_builder.take() else {
            self.advance_read_only_relational_row_recovery(epoch, Some(capture));
            return Ok(());
        };
        let result = match work {
            Some(work) => {
                work.classify(|scoped| builder.record_with_work_context(epoch, capture, scoped))
            }
            None => builder
                .record(epoch, capture)
                .map_err(crate::background::CheckpointOperationError::Operation),
        };
        match result {
            Ok(()) => self.relational_row_pages.recovery_builder = Some(builder),
            Err(crate::background::CheckpointOperationError::Operation(error)) => self
                .mark_relational_row_page_recovery_unavailable(
                    epoch,
                    format!("relational WAL row overlay could not advance: {error}"),
                ),
            Err(crate::background::CheckpointOperationError::Work(error)) => {
                self.mark_relational_row_page_recovery_unavailable(epoch, error.to_string());
                return Err(RelationalError::from_work(error));
            }
        }
        Ok(())
    }

    pub(super) fn advance_relational_row_recovery_epoch(&mut self, epoch: u64) {
        let Some(mut builder) = self.relational_row_pages.recovery_builder.take() else {
            self.advance_read_only_relational_row_recovery(epoch, None);
            return;
        };
        match builder.advance_empty(epoch) {
            Ok(()) => self.relational_row_pages.recovery_builder = Some(builder),
            Err(error) => self.mark_relational_row_page_recovery_unavailable(
                epoch,
                format!("relational row recovery epoch could not advance: {error}"),
            ),
        }
    }

    /// Read-only recovery cannot publish a row delta, so it advances the
    /// checkpoint read view by each replayed commit as an in-memory live
    /// batch, exactly as a writer's live commits do. If a commit does not fit
    /// the live limits, the view is dropped and recovery falls back to a
    /// writer-published delta (#2029).
    fn advance_read_only_relational_row_recovery(
        &mut self,
        epoch: u64,
        capture: Option<RelationalRowChangeCapture>,
    ) {
        if !self
            .durable
            .as_ref()
            .is_some_and(|durable| durable.read_only)
            || !matches!(
                self.relational_row_pages.recovery_status,
                RelationalRowPageRecoveryStatus::CheckpointReady { .. }
            )
        {
            return;
        }
        let Some(view) = self.relational_row_pages.read_only_replay_view.take() else {
            return;
        };
        #[cfg(any(test, feature = "test-support", debug_assertions))]
        if DISCARD_READ_ONLY_ROW_REPLAY.with(std::cell::Cell::get) {
            return;
        }
        if view.identity().visible_commit_epoch >= epoch {
            self.relational_row_pages.read_only_replay_view = Some(view);
            return;
        }
        if let Ok(next) = view.advance(epoch, capture, self.relational_row_pages.live_limits) {
            self.relational_row_pages.read_only_replay_view = Some(Arc::new(next));
        }
    }

    pub(super) fn invalidate_relational_row_page_recovery(
        &mut self,
        recovered_commit_epoch: u64,
        reason: impl Into<String>,
    ) {
        if self.relational_row_pages.recovery_builder.is_some()
            || self.relational_row_pages.read_view.is_some()
            || self.relational_row_pages.schema_rewrite.is_some()
        {
            // Whole-snapshot WAL replaces both schema and rows. A live read
            // view cannot advance with an empty delta over the old tables.
            self.mark_relational_row_page_unavailable(recovered_commit_epoch, true, reason.into());
        }
    }

    pub(super) fn relational_row_live_capture_limits(
        &self,
    ) -> Option<RelationalRowChangeCaptureLimits> {
        (self
            .relational_row_pages
            .current_read_view(self.commit_epoch)
            .is_some()
            || self
                .relational_row_pages
                .current_waiting_schema_rewrite(self.commit_epoch)
                .is_some())
        .then_some(self.relational_row_pages.live_limits)
    }

    pub(super) fn stage_relational_row_live_publication(
        &self,
        next_epoch: u64,
        capture: Option<RelationalRowChangeCapture>,
    ) -> Option<Result<Arc<RelationalRowPageReadView>, RelationalRowLiveUnavailable>> {
        self.relational_row_pages
            .stage_live_publication(self.commit_epoch, next_epoch, capture)
    }

    pub(super) fn require_relational_row_live_publication(
        &self,
        next_epoch: u64,
        publication: &Option<Result<Arc<RelationalRowPageReadView>, RelationalRowLiveUnavailable>>,
    ) -> crate::error::Result<()> {
        match publication {
            Some(Ok(view)) if view.identity().visible_commit_epoch == next_epoch => Ok(()),
            Some(Ok(view)) => Err(crate::error::HawDBError::StorageIntegrity(format!(
                "canonical relational row view staged visible epoch {} for commit {next_epoch}",
                view.identity().visible_commit_epoch
            ))),
            Some(Err(unavailable))
                if matches!(
                    &unavailable.error,
                    RelationalRowPageLiveError::RequiresCheckpoint { .. }
                ) =>
            {
                Ok(())
            }
            Some(Err(unavailable)) => match &unavailable.error {
                RelationalRowPageLiveError::Corrupt(_) => {
                    Err(crate::error::HawDBError::StorageIntegrity(format!(
                        "canonical relational row view could not stage commit {next_epoch}: {}",
                        unavailable.error
                    )))
                }
                RelationalRowPageLiveError::Admission(_)
                | RelationalRowPageLiveError::Headroom(_)
                | RelationalRowPageLiveError::Invalidated(_)
                | RelationalRowPageLiveError::AdmissionLimit(_)
                | RelationalRowPageLiveError::InvalidatedLimit(_) => {
                    Err(super::live_overlay_limit_or_storage(
                        unavailable.error.live_overlay_limit().map(Box::new),
                        format!(
                            "canonical relational row view rejected commit {next_epoch} before WAL append: {}",
                            unavailable.error
                        ),
                    ))
                }
                RelationalRowPageLiveError::RequiresCheckpoint { .. } => unreachable!(),
            },
            None if matches!(
                self.relational_row_pages.recovery_status,
                RelationalRowPageRecoveryStatus::Missing
            ) => Ok(()),
            // A pending schema checkpoint dropped the view. Resident rows
            // remain authoritative with the WAL; the checkpoint rebuilds the
            // row root from them (#1593).
            None if self.relational_row_pages.schema_checkpoint_required
                && !self.relational_state.canonical_row_metadata_only() =>
            {
                Ok(())
            }
            None if self.relational_row_pages.schema_checkpoint_required => Err(
                self.relational_row_schema_checkpoint_pending_error(&format!(
                    "out-of-core relational commit {next_epoch}"
                )),
            ),
            None => Err(crate::error::HawDBError::StorageIntegrity(format!(
                "canonical relational row view has no current reader for commit {next_epoch}: {:?}",
                self.relational_row_pages.recovery_status
            ))),
        }
    }

    /// The live-overlay shortfall when headroom alone rejects a staged commit:
    /// every failing required publication fits its empty overlay, so a drain
    /// can make room for the same commit (#1479).
    pub(super) fn relational_live_headroom_shortfall(
        &self,
        index: &Option<
            Result<
                Arc<hawdb_storage::relational_index_view::RelationalIndexReadView>,
                hawdb_storage::relational::RelationalIndexLiveUnavailable,
            >,
        >,
        rows: &Option<Result<Arc<RelationalRowPageReadView>, RelationalRowLiveUnavailable>>,
    ) -> Option<hawdb_storage::relational::RelationalLiveOverlayShortfall> {
        let index = if self
            .relational_index_shadow
            .mode
            .requires_authoritative_indexes()
        {
            match index {
                Some(Err(unavailable)) => Some(unavailable.shortfall?),
                _ => None,
            }
        } else {
            // A non-authoritative index view degrades instead of rejecting.
            None
        };
        let rows = match rows {
            Some(Err(unavailable)) => match &unavailable.error {
                RelationalRowPageLiveError::Headroom(shortfall) => Some(*shortfall),
                RelationalRowPageLiveError::RequiresCheckpoint { .. } => None,
                _ => return None,
            },
            _ => None,
        };
        // Row admission is the larger envelope; report it when both fall short.
        rows.or(index)
    }

    pub(super) fn publish_relational_row_live_view(
        &mut self,
        publication: Option<Result<Arc<RelationalRowPageReadView>, RelationalRowLiveUnavailable>>,
    ) {
        match publication {
            None => {}
            Some(Ok(view)) => {
                let identity = view.identity();
                self.relational_row_pages.schema_checkpoint_required = false;
                self.relational_row_pages.schema_checkpoint_deferred = None;
                self.relational_row_pages.schema_rewrite = None;
                self.relational_row_pages.schema_checkpoint_can_wait = false;
                self.relational_row_pages.recovery_status =
                    RelationalRowPageRecoveryStatus::LiveCurrent {
                        base_generation: identity.base_generation,
                        base_commit_epoch: identity.base_commit_epoch,
                        visible_commit_epoch: identity.visible_commit_epoch,
                        live_batches: view.live_batch_count(),
                        live_entries: view.live_entry_count(),
                        live_encoded_bytes: view.live_encoded_bytes(),
                        live_resident_bytes: view.live_resident_bytes(),
                    };
                self.relational_row_pages.read_view = Some(view);
            }
            Some(Err(unavailable)) => {
                let checkpoint_required = matches!(
                    &unavailable.error,
                    RelationalRowPageLiveError::RequiresCheckpoint { .. }
                );
                let schema_rewrite = unavailable.schema_rewrite.filter(|_| checkpoint_required);
                let can_wait = match &unavailable.error {
                    RelationalRowPageLiveError::RequiresCheckpoint { tables }
                        if schema_rewrite.is_some() =>
                    {
                        self.relational_row_schema_rewrite_can_wait(
                            unavailable.failed_commit_epoch,
                            tables,
                        )
                    }
                    _ => false,
                };
                // Name every table the pending checkpoint rewrites.
                let reason = match &schema_rewrite {
                    Some(rewrite) => RelationalRowPageLiveError::RequiresCheckpoint {
                        tables: rewrite.tables.iter().cloned().collect(),
                    }
                    .to_string(),
                    None => unavailable.error.to_string(),
                };
                self.relational_row_pages.read_view = None;
                self.relational_row_pages.schema_checkpoint_required = checkpoint_required;
                self.relational_row_pages.schema_checkpoint_deferred = None;
                self.relational_row_pages.schema_rewrite = schema_rewrite;
                self.relational_row_pages.schema_checkpoint_can_wait = can_wait;
                self.relational_row_pages.recovery_status =
                    RelationalRowPageRecoveryStatus::LiveUnavailable {
                        base_generation: unavailable.identity.base_generation,
                        base_commit_epoch: unavailable.identity.base_commit_epoch,
                        last_visible_commit_epoch: unavailable.identity.visible_commit_epoch,
                        failed_commit_epoch: unavailable.failed_commit_epoch,
                        checkpoint_required,
                        reason,
                    };
            }
        }
    }

    pub(super) fn finish_relational_row_page_recovery(
        &mut self,
        recovery_source: Option<RelationalRecoverySourceIdentity>,
    ) {
        let Some(builder) = self.relational_row_pages.recovery_builder.take() else {
            if let RelationalRowPageRecoveryStatus::CheckpointReady {
                generation,
                source_commit_epoch,
                ..
            } = self.relational_row_pages.recovery_status
                && self.commit_epoch > source_commit_epoch
            {
                let Some(recovery_source) = recovery_source else {
                    self.mark_relational_row_page_recovery_unavailable(
                        self.commit_epoch,
                        "WAL recovery did not produce a relational recovery source identity"
                            .to_string(),
                    );
                    return;
                };
                let replay_view = self
                    .relational_row_pages
                    .read_only_replay_view
                    .take()
                    .filter(|view| view.identity().visible_commit_epoch == self.commit_epoch);
                // No builder recorded this published delta; its debt is unknown.
                match self.open_relational_row_delta_view(self.commit_epoch, recovery_source, None)
                {
                    Ok((view, delta)) => {
                        let manifest = delta.manifest();
                        if self.relational_state.canonical_row_metadata_only()
                            && let Err(error) = self.relational_state.adopt_recovered_row_counts(
                                manifest.tables().iter().map(|table| {
                                    (table.table.as_str(), table.row_count, table.last_row_id)
                                }),
                            )
                        {
                            self.mark_relational_row_page_recovery_unavailable(
                                self.commit_epoch,
                                format!(
                                    "read-only recovery row counts do not match the canonical catalog: {error}"
                                ),
                            );
                            return;
                        }
                        self.relational_row_pages.read_view = Some(view);
                        self.relational_row_pages.recovery_status =
                            RelationalRowPageRecoveryStatus::WalRecovered {
                                base_generation: manifest.base.generation,
                                delta_generation: manifest.delta_generation,
                                base_commit_epoch: manifest.base.source_commit_epoch,
                                recovered_commit_epoch: manifest.visible_commit_epoch,
                                delta_runs: manifest.run_count(),
                                delta_entries: manifest.total_entries(),
                                peak_dirty_bytes: None,
                            };
                    }
                    // Without an exact published delta, read-only recovery
                    // serves the WAL tail it replayed in memory (#2029).
                    Err(_) if replay_view.is_some() => {
                        self.publish_relational_row_live_view(replay_view.map(Ok));
                    }
                    Err(error) => {
                        self.relational_row_pages.read_view = None;
                        self.relational_row_pages.read_only_unpublished_row_delta = self
                            .durable
                            .as_ref()
                            .is_some_and(|durable| durable.read_only);
                        self.relational_row_pages.recovery_status =
                            RelationalRowPageRecoveryStatus::Unavailable {
                                base_generation: Some(generation),
                                base_commit_epoch: Some(source_commit_epoch),
                                recovered_commit_epoch: self.commit_epoch,
                                checkpoint_required: false,
                                reason: format!(
                                    "read-only recovery requires an exact published row delta: {error}"
                                ),
                            };
                    }
                }
            }
            return;
        };
        if self.commit_epoch == builder.base_commit_epoch() {
            return;
        }
        let Some(recovery_source) = recovery_source else {
            self.mark_relational_row_page_recovery_unavailable(
                self.commit_epoch,
                "WAL recovery did not produce a relational recovery source identity".to_string(),
            );
            return;
        };
        match builder.finish_with_state(
            self.commit_epoch,
            recovery_source,
            None,
            &self.relational_state,
        ) {
            Ok(report) => {
                match self.open_relational_row_delta_view(
                    self.commit_epoch,
                    recovery_source,
                    Some(report.recorded_resident_bytes),
                ) {
                    Ok((view, _delta)) => {
                        self.relational_row_pages.read_view = Some(view);
                        self.relational_row_pages.recovery_status =
                            RelationalRowPageRecoveryStatus::WalRecovered {
                                base_generation: report.generation.base_generation,
                                delta_generation: report.generation.delta_generation,
                                base_commit_epoch: report.base_commit_epoch,
                                recovered_commit_epoch: report.visible_commit_epoch,
                                delta_runs: report.runs,
                                delta_entries: report.entries,
                                peak_dirty_bytes: Some(report.peak_dirty_bytes),
                            };
                        self.relational_row_pages.recovery_report = Some(report);
                    }
                    Err(error) => self.mark_relational_row_page_recovery_unavailable(
                        self.commit_epoch,
                        format!("published relational row delta could not be pinned: {error}"),
                    ),
                }
            }
            Err(error) => self.mark_relational_row_page_recovery_unavailable(
                self.commit_epoch,
                format!("relational row recovery could not finish: {error}"),
            ),
        }
    }

    fn open_relational_row_delta_view(
        &self,
        expected_visible_commit_epoch: u64,
        expected_recovery_source: RelationalRecoverySourceIdentity,
        recorded_resident_bytes: Option<usize>,
    ) -> Result<
        (
            Arc<RelationalRowPageReadView>,
            Arc<RelationalRowDeltaReader>,
        ),
        RelationalRowDeltaError,
    > {
        self.open_relational_row_delta_generation(
            expected_visible_commit_epoch,
            expected_recovery_source,
            None,
            None,
            None,
            recorded_resident_bytes,
        )
    }

    fn open_relational_row_delta_generation(
        &self,
        expected_visible_commit_epoch: u64,
        expected_recovery_source: RelationalRecoverySourceIdentity,
        generation: Option<crate::relational::RelationalRowDeltaGeneration>,
        prefix: Option<&std::path::Path>,
        work: Option<&crate::background::CheckpointWorkContext>,
        recorded_resident_bytes: Option<usize>,
    ) -> Result<
        (
            Arc<RelationalRowPageReadView>,
            Arc<RelationalRowDeltaReader>,
        ),
        RelationalRowDeltaError,
    > {
        let durable = self.durable.as_ref().ok_or_else(|| {
            RelationalRowDeltaError::Admission(
                "relational row delta recovery requires a durable store".to_string(),
            )
        })?;
        let base = self
            .relational_row_pages
            .read_view
            .as_ref()
            .map(|view| view.pinned_base())
            .ok_or_else(|| {
                RelationalRowDeltaError::Admission(
                    "relational row delta recovery requires a pinned row root".to_string(),
                )
            })?;
        let fence =
            RelationalRecoveryFence::new(expected_visible_commit_epoch, expected_recovery_source);
        let delta = match (prefix, generation) {
            (Some(path), _) => match work {
                Some(work) => RelationalRowDeltaReader::open_private_prefix_with_work_context(
                    path,
                    &base,
                    fence,
                    self.relational_row_pages.delta_config,
                    work,
                )?,
                None => RelationalRowDeltaReader::open_private_prefix_with_recovery_fence(
                    path,
                    &base,
                    fence,
                    self.relational_row_pages.delta_config,
                )?,
            },
            (None, Some(generation)) => {
                RelationalRowDeltaReader::open_generation_with_recovery_fence(
                    durable.root_path(),
                    generation,
                    &base,
                    fence,
                    self.relational_row_pages.delta_config,
                )?
            }
            (None, None) => RelationalRowDeltaReader::open_latest_with_recovery_fence(
                durable.root_path(),
                &base,
                fence,
                self.relational_row_pages.delta_config,
            )?
            .ok_or_else(|| {
                RelationalRowDeltaError::Admission(
                    "relational row delta selector is missing".to_string(),
                )
            })?,
        };
        let delta = Arc::new(delta);
        let view = RelationalRowPageReadView::from_recovery_delta(base, Arc::clone(&delta))?;
        let view = Arc::new(match recorded_resident_bytes {
            Some(bytes) => view.with_recovery_delta_resident_bytes(bytes),
            None => view,
        });
        Ok((view, delta))
    }

    pub(super) fn finish_private_relational_row_page_recovery(
        &mut self,
        recovery_source: Option<RelationalRecoverySourceIdentity>,
        work: &crate::background::CheckpointWorkContext,
    ) -> super::Result<Option<crate::relational::PreparedRelationalRecoverySelector>> {
        let Some(builder) = self.relational_row_pages.recovery_builder.as_mut() else {
            return Ok(None);
        };
        if self.commit_epoch == builder.base_commit_epoch() {
            return Ok(None);
        }
        let recovery_source = recovery_source.ok_or_else(|| {
            super::HawDBError::StorageIntegrity("private row recovery source is missing".into())
        })?;
        let report = builder
            .seal_private_with_state(
                self.commit_epoch,
                recovery_source,
                None,
                &self.relational_state,
                work,
            )
            .map_err(|error| {
                super::HawDBError::or_stop(&error, || {
                    super::HawDBError::Storage(format!("private row recovery: {error}"))
                })
            })?;
        let root = self
            .durable
            .as_ref()
            .expect("row recovery requires durability")
            .root_path();
        let immutable = root.join(crate::relational::relational_row_delta_prefix_file(
            report.generation.base_generation,
            report.generation.delta_generation,
            report.visible_commit_epoch,
        ));
        let (view, _) = self
            .open_relational_row_delta_generation(
                self.commit_epoch,
                recovery_source,
                None,
                Some(&immutable),
                Some(work),
                Some(report.recorded_resident_bytes),
            )
            .map_err(|error| {
                super::HawDBError::or_stop(&error, || {
                    super::HawDBError::Storage(format!("pin private row recovery: {error}"))
                })
            })?;
        let selector = crate::relational::PreparedRelationalRecoverySelector::prepare(
            &immutable,
            root.join(crate::relational::RELATIONAL_ROW_DELTA_MANIFEST_FILE),
        )
        .map_err(|error| {
            super::HawDBError::or_stop(&error, || {
                super::HawDBError::Storage(format!("prepare private row selector: {error}"))
            })
        })?
        .with_generation_alias(
            immutable.clone(),
            root.join(
                crate::relational::relational_row_delta_manifest_generation_file(
                    report.generation.base_generation,
                    report.generation.delta_generation,
                ),
            ),
        );
        self.relational_row_pages.read_view = Some(view);
        self.relational_row_pages.recovery_status = RelationalRowPageRecoveryStatus::WalRecovered {
            base_generation: report.generation.base_generation,
            delta_generation: report.generation.delta_generation,
            base_commit_epoch: report.base_commit_epoch,
            recovered_commit_epoch: report.visible_commit_epoch,
            delta_runs: report.runs,
            delta_entries: report.entries,
            peak_dirty_bytes: Some(report.peak_dirty_bytes),
        };
        self.relational_row_pages.recovery_report = Some(report);
        Ok(Some(selector))
    }

    fn mark_relational_row_page_recovery_unavailable(
        &mut self,
        recovered_commit_epoch: u64,
        reason: String,
    ) {
        self.mark_relational_row_page_unavailable(recovered_commit_epoch, false, reason);
    }

    fn mark_relational_row_page_schema_checkpoint_required(
        &mut self,
        recovered_commit_epoch: u64,
        tables: Vec<String>,
    ) {
        self.mark_relational_row_page_unavailable(
            recovered_commit_epoch,
            true,
            format!(
                "schema-changing WAL requires a canonical row checkpoint for tables {}",
                tables.join(",")
            ),
        );
    }

    fn mark_relational_row_page_unavailable(
        &mut self,
        recovered_commit_epoch: u64,
        checkpoint_required: bool,
        reason: String,
    ) {
        let (base_generation, base_commit_epoch) = self.relational_row_pages.base_identity();
        self.relational_row_pages.recovery_builder = None;
        self.relational_row_pages.read_view = None;
        self.relational_row_pages.schema_checkpoint_required = checkpoint_required;
        self.relational_row_pages.schema_checkpoint_deferred = None;
        self.relational_row_pages.schema_rewrite = None;
        self.relational_row_pages.schema_checkpoint_can_wait = false;
        self.relational_row_pages.recovery_status = RelationalRowPageRecoveryStatus::Unavailable {
            base_generation,
            base_commit_epoch,
            recovered_commit_epoch,
            checkpoint_required,
            reason,
        };
    }

    #[doc(hidden)]
    pub fn relational_row_schema_checkpoint_required(&self) -> bool {
        self.relational_row_pages.schema_checkpoint_required
    }

    /// Whether the pending schema checkpoint may wait for the next ordinary
    /// checkpoint instead of running inside the commit that required it.
    ///
    /// It may while each schema change since the last checkpoint rewrote only
    /// tables that were empty in its commit, no commit has written a row to
    /// such a table since, and the incremental rewrite plan is current. Until it publishes, the
    /// durable WAL holds the schema change, resident rows serve reads and
    /// recovery replays it exactly as after a crash before the checkpoint
    /// (#1942).
    #[doc(hidden)]
    pub fn relational_row_schema_checkpoint_can_wait(&self) -> bool {
        self.relational_row_pages
            .current_waiting_schema_rewrite(self.commit_epoch)
            .is_some()
    }

    /// A pending rewrite can wait when rows stay resident with materialized
    /// indexes, so no out-of-core row or persistent index view waits for it,
    /// every table the commit's schema change rewrites is empty, and any
    /// earlier pending rewrite was waiting too.
    fn relational_row_schema_rewrite_can_wait(
        &self,
        commit_epoch: u64,
        commit_tables: &[String],
    ) -> bool {
        (!self.relational_row_pages.schema_checkpoint_required
            || self
                .relational_row_pages
                .current_waiting_schema_rewrite(commit_epoch.saturating_sub(1))
                .is_some())
            && self.durable.is_some()
            && self.relational_state.materialized_rows_resident()
            && !self.relational_state.canonical_row_metadata_only()
            && !self
                .relational_index_shadow
                .mode
                .publishes_persistent_indexes()
            && commit_tables.iter().all(|table| {
                self.relational_state.table_schema(table).is_some()
                    && self.relational_state.row_count(table) == 0
            })
    }

    /// Records a resource or budget failure of the required schema
    /// checkpoint. The checkpoint stays pending and the WAL stays
    /// authoritative; commits stop retrying it until a checkpoint succeeds
    /// or the database reopens (#1593).
    #[doc(hidden)]
    pub fn defer_relational_row_schema_checkpoint(&mut self, reason: String) {
        if self.relational_row_pages.schema_checkpoint_required {
            self.relational_row_pages.schema_checkpoint_deferred = Some(reason);
        }
    }

    /// The deferred failure of a still-pending schema checkpoint.
    #[doc(hidden)]
    pub fn relational_row_schema_checkpoint_deferred(&self) -> Option<&str> {
        self.relational_row_pages
            .schema_checkpoint_deferred
            .as_deref()
            .filter(|_| self.relational_row_pages.schema_checkpoint_required)
    }

    /// The error for out-of-core relational row access while a required
    /// schema checkpoint is pending: rows are served only by canonical row
    /// pages, which do not yet reflect the schema change.
    fn relational_row_schema_checkpoint_pending_error(
        &self,
        access: &str,
    ) -> crate::error::HawDBError {
        crate::error::HawDBError::Storage(format!(
            "{access} is unavailable: a relational schema checkpoint is pending at commit epoch {}{}; out-of-core relational rows are served by canonical row pages, which do not reflect the schema change until a checkpoint succeeds",
            self.commit_epoch,
            self.relational_row_pages
                .schema_checkpoint_deferred
                .as_deref()
                .map(|reason| format!(" (last attempt: {reason})"))
                .unwrap_or_default(),
        ))
    }

    pub fn relational_row_page_recovery_status(&self) -> &RelationalRowPageRecoveryStatus {
        &self.relational_row_pages.recovery_status
    }

    pub fn relational_row_delta_recovery_report(&self) -> Option<&RelationalRowDeltaReport> {
        self.relational_row_pages.recovery_report.as_ref()
    }

    #[doc(hidden)]
    pub fn begin_authoritative_relational_transaction_rows(
        &self,
    ) -> crate::error::Result<Option<RelationalTransactionRowView>> {
        if !self.relational_state.canonical_row_metadata_only() {
            return Ok(None);
        }
        let view = match self
            .relational_row_pages
            .current_read_view(self.commit_epoch)
            .cloned()
        {
            Some(view) => view,
            None if self.relational_row_pages.schema_checkpoint_required => {
                return Err(self.relational_row_schema_checkpoint_pending_error(
                    "out-of-core relational transaction",
                ));
            }
            None => {
                return Err(crate::error::HawDBError::StorageIntegrity(
                    "metadata-only transaction requires a current canonical row view".to_string(),
                ));
            }
        };
        Ok(Some(RelationalTransactionRowView::new(
            view,
            self.relational_row_pages.live_limits,
        )))
    }

    #[doc(hidden)]
    pub fn open_relational_row_snapshot_reader(
        &self,
    ) -> crate::error::Result<Option<RelationalRowPageSnapshotReader>> {
        let Some(view) = self
            .relational_row_pages
            .current_read_view(self.commit_epoch)
            .cloned()
        else {
            return match &self.relational_row_pages.recovery_status {
                RelationalRowPageRecoveryStatus::Missing => Ok(None),
                // Resident rows serve reads while a schema checkpoint is
                // pending; out-of-core rows have no current reader (#1593).
                _ if self.relational_row_pages.schema_checkpoint_required
                    && !self.relational_state.canonical_row_metadata_only() =>
                {
                    Ok(None)
                }
                _ if self.relational_row_pages.schema_checkpoint_required => Err(self
                    .relational_row_schema_checkpoint_pending_error("out-of-core relational read")),
                _ if self.relational_row_pages.read_only_unpublished_row_delta => {
                    Err(crate::error::HawDBError::ReadOnly {
                        operation: "reading relational rows committed after the last checkpoint \
                            (their WAL tail needs a writable open or a checkpoint to publish a row delta)",
                    })
                }
                status => Err(crate::error::HawDBError::StorageIntegrity(format!(
                    "canonical relational row reader is unavailable at commit epoch {}: {status:?}",
                    self.commit_epoch
                ))),
            };
        };
        self.open_relational_row_snapshot_reader_for_view(view)
            .map(Some)
    }

    pub(super) fn collect_exact_relational_overflow_closure(
        &self,
        generation: u64,
        config: RelationalOverflowCompactionConfig,
        task: &hawdb_core::RuntimeTaskContext,
    ) -> crate::error::Result<(
        RelationalOverflowReferenceSet,
        RelationalOverflowClosureScanReport,
    )> {
        if !self.relational_state.canonical_row_metadata_only() {
            return Err(crate::error::HawDBError::Storage(
                "exact overflow compaction requires canonical metadata-only relational rows"
                    .to_string(),
            ));
        }
        task.checkpoint()
            .map_err(crate::error::HawDBError::RuntimeTaskStopped)?;
        let durable = self.durable.as_ref().ok_or_else(|| {
            crate::error::HawDBError::Storage(
                "exact overflow compaction requires durable storage".to_string(),
            )
        })?;
        let view = self
            .relational_row_pages
            .current_read_view(self.commit_epoch)
            .ok_or_else(|| {
                crate::error::HawDBError::StorageIntegrity(
                    "exact overflow compaction requires a current relational row view".to_string(),
                )
            })?;
        let manifest = view.base().manifest();
        let current_rows = self.relational_state.total_row_count();
        if current_rows > config.max_scan_rows.get() {
            return Err(crate::error::HawDBError::Storage(format!(
                "overflow compaction needs {current_rows} row visits, exceeding limit {}",
                config.max_scan_rows
            )));
        }
        let root_pages = usize::try_from(manifest.root_page_count).map_err(|_| {
            crate::error::HawDBError::Storage(
                "overflow compaction page count exceeds this target".to_string(),
            )
        })?;
        if root_pages > config.max_scan_pages.get() {
            return Err(crate::error::HawDBError::Storage(format!(
                "overflow compaction needs {root_pages} row pages, exceeding limit {}",
                config.max_scan_pages
            )));
        }
        // A table's read budget bounds each page by the writer's maximum.
        let page_bytes = usize::try_from(manifest.max_page_bytes).map_err(|_| {
            crate::error::HawDBError::Storage(
                "overflow compaction page size exceeds this target".to_string(),
            )
        })?;
        // v2 pages have exact lengths: the live inventory is the scan size.
        let estimated_scan_bytes = manifest
            .physical_generations
            .iter()
            .try_fold(0u64, |total, entry| total.checked_add(entry.live_bytes))
            .and_then(|bytes| usize::try_from(bytes).ok())
            .ok_or_else(|| {
                crate::error::HawDBError::Storage(
                    "overflow compaction scan byte count overflow".to_string(),
                )
            })?;
        if estimated_scan_bytes > config.max_scan_bytes.get() {
            return Err(crate::error::HawDBError::Storage(format!(
                "overflow compaction needs {estimated_scan_bytes} row bytes, exceeding limit {}",
                config.max_scan_bytes
            )));
        }

        let reader = self.open_relational_row_snapshot_reader()?.ok_or_else(|| {
            crate::error::HawDBError::StorageIntegrity(
                "exact overflow compaction could not open the current row snapshot".to_string(),
            )
        })?;
        let mut references = RelationalOverflowReferenceSetBuilder::new(
            durable.root_path(),
            generation,
            config.reference_sort,
        )
        .map_err(crate::error::HawDBError::from_storage_error)?;
        let mut report = RelationalOverflowClosureScanReport::default();
        let mut remaining_overlay_entries = config.max_overlay_entries.get();
        let mut remaining_overlay_bytes = config.max_overlay_bytes.get();
        for schema in self.relational_state.table_schemas() {
            task.checkpoint()
                .map_err(crate::error::HawDBError::RuntimeTaskStopped)?;
            let requested_fields = (0..schema.columns.len()).collect::<Vec<_>>();
            let table_root = view
                .base()
                .table_root(&schema.name)
                .map_err(|error| crate::error::HawDBError::StorageIntegrity(error.to_string()))?;
            let table_pages = usize::try_from(table_root.page_count).map_err(|_| {
                crate::error::HawDBError::Storage(
                    "overflow compaction table page count exceeds this target".to_string(),
                )
            })?;
            let table_rows = self.relational_state.row_count(&schema.name);
            let table_bytes = table_pages.checked_mul(page_bytes).ok_or_else(|| {
                crate::error::HawDBError::Storage(
                    "overflow compaction table read-byte count overflow".to_string(),
                )
            })?;
            let limits = RelationalRowPageSnapshotReadLimits {
                demand: hawdb_storage::relational::RelationalRowPageDemandReadLimits {
                    max_pages: NonZeroUsize::new(table_pages.max(1)).unwrap(),
                    max_rows: NonZeroUsize::new(table_rows.max(1)).unwrap(),
                    max_bytes: NonZeroUsize::new(table_bytes.max(1)).unwrap(),
                    ..hawdb_storage::relational::RelationalRowPageDemandReadLimits::default()
                },
                max_overlay_entries: NonZeroUsize::new(remaining_overlay_entries.max(1)).unwrap(),
                max_overlay_bytes: NonZeroUsize::new(remaining_overlay_bytes.max(1)).unwrap(),
            };
            let mut callback_error = None;
            let table_report = reader.visit_projected_range_unhydrated(
                RelationalRowPageProjectedRange {
                    table: &schema.name,
                    lower: Bound::Unbounded,
                    upper: Bound::Unbounded,
                    requested_fields: &requested_fields,
                },
                limits,
                task,
                |row| {
                    for field in row.fields {
                        if let RelationalValue::Overflow(reference) = field.value
                            && let Err(error) = references.push(reference)
                        {
                            callback_error = Some(error);
                            return false;
                        }
                    }
                    true
                },
            );
            let table_report = table_report.map_err(|error| {
                let message = format!(
                    "exact overflow closure scan failed for table {}: {error}",
                    schema.name
                );
                match error {
                    hawdb_storage::relational::RelationalRowPageSnapshotReadError::UnsupportedFormat(error) => crate::error::HawDBError::UnsupportedStorageFormat(error),
        hawdb_storage::relational::RelationalRowPageSnapshotReadError::FileDescriptors(error) => crate::error::HawDBError::FileDescriptors(error),
                    hawdb_storage::relational::RelationalRowPageSnapshotReadError::Corrupt(_)
                    | hawdb_storage::relational::RelationalRowPageSnapshotReadError::MissingTable(
                        _,
                    ) => crate::error::HawDBError::StorageIntegrity(message),
                    hawdb_storage::relational::RelationalRowPageSnapshotReadError::Stopped(
                        reason,
                    ) => crate::error::HawDBError::RuntimeTaskStopped(reason),
                    hawdb_storage::relational::RelationalRowPageSnapshotReadError::Admission(_)
                    | hawdb_storage::relational::RelationalRowPageSnapshotReadError::Durability(
                        _,
                    ) => crate::error::HawDBError::Storage(message),
                }
            })?;
            if let Some(error) = callback_error {
                return Err(crate::error::HawDBError::from_storage_error(error));
            }
            if table_report.demand.stopped_early {
                return Err(crate::error::HawDBError::StorageIntegrity(format!(
                    "exact overflow closure scan stopped before table {} completed",
                    schema.name
                )));
            }
            if table_report.demand.hydrated_values != 0
                || table_report.demand.compressed_hydration_bytes != 0
                || table_report.demand.decompressed_hydration_bytes != 0
            {
                return Err(crate::error::HawDBError::StorageIntegrity(format!(
                    "exact overflow closure scan hydrated payloads for table {}",
                    schema.name
                )));
            }
            remaining_overlay_entries = remaining_overlay_entries
                .checked_sub(table_report.overlay_entries)
                .ok_or_else(|| {
                    crate::error::HawDBError::Storage(
                        "overflow compaction overlay entry budget exhausted".to_string(),
                    )
                })?;
            remaining_overlay_bytes = remaining_overlay_bytes
                .checked_sub(table_report.overlay_resident_bytes)
                .ok_or_else(|| {
                    crate::error::HawDBError::Storage(
                        "overflow compaction overlay byte budget exhausted".to_string(),
                    )
                })?;
            report.tables_scanned += 1;
            report.rows_scanned = report
                .rows_scanned
                .checked_add(table_report.demand.rows_emitted)
                .ok_or_else(|| {
                    crate::error::HawDBError::Storage(
                        "overflow compaction row count overflow".to_string(),
                    )
                })?;
            report.pages_read = report
                .pages_read
                .checked_add(table_report.demand.pages_read)
                .ok_or_else(|| {
                    crate::error::HawDBError::Storage(
                        "overflow compaction page count overflow".to_string(),
                    )
                })?;
            report.row_bytes_read = report
                .row_bytes_read
                .checked_add(table_report.demand.bytes_read)
                .ok_or_else(|| {
                    crate::error::HawDBError::Storage(
                        "overflow compaction read-byte count overflow".to_string(),
                    )
                })?;
            report.hydrated_values += table_report.demand.hydrated_values;
            report.overlay_entries += table_report.overlay_entries;
            report.overlay_bytes += table_report.overlay_resident_bytes;
        }
        if report.rows_scanned != current_rows {
            return Err(crate::error::HawDBError::StorageIntegrity(format!(
                "exact overflow closure scanned {} rows, expected {current_rows}",
                report.rows_scanned
            )));
        }
        let references = references
            .finish()
            .map_err(crate::error::HawDBError::from_storage_error)?;
        report.sort = references.report();
        Ok((references, report))
    }

    #[doc(hidden)]
    pub fn open_relational_transaction_row_snapshot_reader(
        &self,
        rows: &RelationalTransactionRowView,
    ) -> crate::error::Result<RelationalRowPageSnapshotReader> {
        let Some(committed) = self
            .relational_row_pages
            .current_read_view(self.commit_epoch)
        else {
            return Err(crate::error::HawDBError::StorageIntegrity(
                "transaction-private row view lost its committed base".to_string(),
            ));
        };
        let committed_identity = committed.identity();
        let transaction_identity = rows.read_view().identity();
        if committed_identity.base_generation != transaction_identity.base_generation
            || committed_identity.base_commit_epoch != transaction_identity.base_commit_epoch
            || committed_identity.root_set_digest != transaction_identity.root_set_digest
            || committed_identity.delta_generation != transaction_identity.delta_generation
        {
            return Err(crate::error::HawDBError::StorageIntegrity(
                "transaction-private row view differs from its committed base".to_string(),
            ));
        }
        self.open_relational_row_snapshot_reader_for_view(Arc::clone(rows.read_view()))
    }

    fn open_relational_row_snapshot_reader_for_view(
        &self,
        view: Arc<RelationalRowPageReadView>,
    ) -> crate::error::Result<RelationalRowPageSnapshotReader> {
        let resources = self
            .relational_row_pages
            .serving_resources
            .as_ref()
            .ok_or_else(|| {
                crate::error::HawDBError::StorageIntegrity(
                    "canonical relational row reader has no pinned serving resources".to_string(),
                )
            })?;
        RelationalRowPageSnapshotReader::new(
            view,
            Arc::clone(&resources.base_overflow),
            None,
            Arc::clone(&resources.cache),
            resources.store_id,
        )
        .map_err(|error| match error {
            RelationalRowPageSnapshotReadError::UnsupportedFormat(error) => {
                crate::error::HawDBError::UnsupportedStorageFormat(error)
            }
            error => crate::error::HawDBError::StorageIntegrity(format!(
                "canonical relational row reader could not open: {error}"
            )),
        })
    }
}

fn map_sparse_row_delta_error(error: RelationalRowDeltaError) -> RelationalError {
    match error {
        RelationalRowDeltaError::UnsupportedFormat(error) => {
            RelationalError::UnsupportedFormat(error)
        }
        RelationalRowDeltaError::FileDescriptors(error) => RelationalError::FileDescriptors(error),
        RelationalRowDeltaError::Stopped(reason) => RelationalError::Stopped(reason),
        RelationalRowDeltaError::Admission(message)
        | RelationalRowDeltaError::Invalidated(message) => RelationalError::Admission(message),
        RelationalRowDeltaError::RequiresCheckpoint { tables } => {
            RelationalError::Admission(format!(
                "sparse WAL hydration requires a relational checkpoint for tables {}",
                tables.join(",")
            ))
        }
        RelationalRowDeltaError::Corrupt(message)
        | RelationalRowDeltaError::Durability(message) => RelationalError::Corruption(message),
        RelationalRowDeltaError::Publication(
            hawdb_storage::relational::RelationalRowPagePublicationError::UnsupportedFormat(error),
        ) => RelationalError::UnsupportedFormat(error),
        error @ (RelationalRowDeltaError::Publication(_)
        | RelationalRowDeltaError::Row(_)
        | RelationalRowDeltaError::StaleGeneration { .. }
        | RelationalRowDeltaError::StaleBase { .. }) => {
            match hawdb_core::error::file_descriptor_error(&error) {
                Some(error) => RelationalError::FileDescriptors(error),
                None => RelationalError::Corruption(error.to_string()),
            }
        }
    }
}

fn charge_sparse_recovery_read_bytes(
    read_bytes: &mut usize,
    additional: u64,
    max_bytes: usize,
) -> Result<(), RelationalError> {
    let additional = usize::try_from(additional).map_err(|_| {
        RelationalError::Admission(
            "sparse WAL hydration read bytes exceed platform capacity".to_string(),
        )
    })?;
    let next = read_bytes.checked_add(additional).ok_or_else(|| {
        RelationalError::Admission("sparse WAL hydration read-byte counter overflow".to_string())
    })?;
    if next > max_bytes {
        return Err(RelationalError::Admission(format!(
            "sparse WAL hydration reads require {next} bytes, exceeding limit {max_bytes}"
        )));
    }
    *read_bytes = next;
    Ok(())
}

fn clone_sparse_recovery_key_with_work_context(
    key: &crate::relational::RelationalKey,
    context: &crate::background::CheckpointDecodeContext,
) -> Result<crate::relational::RelationalKey, RelationalError> {
    key.clone_with_allocations(context)
}

fn map_sparse_snapshot_read_error(error: RelationalRowPageSnapshotReadError) -> RelationalError {
    match error {
        RelationalRowPageSnapshotReadError::UnsupportedFormat(error) => {
            RelationalError::UnsupportedFormat(error)
        }
        RelationalRowPageSnapshotReadError::FileDescriptors(error) => {
            RelationalError::FileDescriptors(error)
        }
        RelationalRowPageSnapshotReadError::Admission(message) => {
            RelationalError::Admission(message)
        }
        RelationalRowPageSnapshotReadError::Stopped(reason) => RelationalError::Stopped(reason),
        RelationalRowPageSnapshotReadError::MissingTable(table) => RelationalError::Corruption(
            format!("sparse WAL snapshot is missing authenticated table {table}"),
        ),
        RelationalRowPageSnapshotReadError::Corrupt(message)
        | RelationalRowPageSnapshotReadError::Durability(message) => {
            RelationalError::Corruption(message)
        }
    }
}

#[cfg(test)]
mod tests {
    mod overflow_compaction;
    mod relational_checkpoint_writes;
    mod relational_row_bytes;

    use super::*;
    use crate::schema::Catalog;
    use crate::store::GraphStore;
    use hawdb_core::{RuntimeCancellationToken, RuntimeTaskContext};
    use hawdb_storage::{
        config::{DurabilityPolicy, RelationalIndexMode, StorageResidencyMode, WalReplayConfig},
        relational::{
            relational_overflow_extent_file, relational_overflow_manifest_generation_file,
            relational_row_page_manifest_generation_file, RelationalColumnDefault,
            RelationalColumnSchema, RelationalComparisonOp, RelationalConflictAction,
            RelationalHydrationBudget, RelationalInsertMode, RelationalKey,
            RelationalMutationLimits, RelationalOverflowConfig, RelationalPredicate, RelationalRow,
            RelationalRowPagePublicationConfig, RelationalRowPagePublisher,
            RelationalRowPageRootReader, RelationalRowPageSnapshotReadLimits, RelationalScalarType,
            RelationalTableSchema, RelationalTransaction, RelationalUpdateAssignment,
            RelationalUpdateValue, RelationalUpsertAssignment, RelationalUpsertValue,
            RelationalValue, RelationalWrite, RELATIONAL_INDEX_RECOVERY_MANIFEST_FILE,
        },
    };
    use std::collections::BTreeMap;

    #[test]
    fn durable_open_replays_wal_into_a_generation_pinned_row_delta() {
        let replay = WalReplayConfig::default();
        let path = seed_row_root_with_wal_insert("wal-delta", replay);

        let mut catalog = Catalog::default();
        let mut store = GraphStore::open_with_durability_and_replay_config(
            &path,
            &mut catalog,
            DurabilityPolicy::default(),
            replay,
        )
        .unwrap();
        let recovery_status = store.relational_row_page_recovery_status();
        assert!(
            matches!(
                recovery_status,
                RelationalRowPageRecoveryStatus::WalRecovered {
                    base_generation: 1,
                    base_commit_epoch: 1,
                    recovered_commit_epoch: 2,
                    delta_entries: 1,
                    peak_dirty_bytes: Some(_),
                    ..
                }
            ),
            "unexpected recovery status: {recovery_status:?}"
        );
        let report = store.relational_row_delta_recovery_report().unwrap();
        assert_eq!(report.replayed_batches, 1);
        assert_eq!(report.entries, 1);
        assert_eq!(report.runs, 1);
        assert!(
            report.peak_dirty_bytes <= RelationalRowDeltaConfig::default().max_dirty_bytes.get()
        );
        let view = Arc::clone(store.relational_row_pages.read_view.as_ref().unwrap());
        assert!(matches!(
            view.overlay_value("documents", &key(2)).unwrap(),
            Some(hawdb_storage::relational::RelationalRowPageRecoveredValue::Present(value))
                if value == row(2, "two")
        ));
        let snapshot = store.snapshot();
        assert!(Arc::ptr_eq(
            &view,
            snapshot.relational_row_pages.read_view.as_ref().unwrap()
        ));
        let reader = snapshot
            .open_relational_row_snapshot_reader()
            .unwrap()
            .expect("checkpoint snapshot reader");
        let mut hydration = RelationalHydrationBudget::default();
        let (projected, report) = reader
            .point_projected(
                "documents",
                &key(2),
                &[1],
                RelationalRowPageSnapshotReadLimits::default(),
                &mut hydration,
                &RuntimeTaskContext::default(),
            )
            .unwrap();
        assert_eq!(
            projected.unwrap().fields[0].value,
            RelationalValue::Text("two".to_string())
        );
        assert_eq!(
            report.identity.visible_commit_epoch,
            snapshot.commit_epoch()
        );
        store
            .commit_relational_transaction(
                &mut catalog,
                RelationalTransaction {
                    writes: vec![RelationalWrite::Insert {
                        table: "documents".to_string(),
                        rows: vec![row(3, "three")],
                        mode: RelationalInsertMode::Error,
                    }],
                },
            )
            .unwrap();
        assert!(matches!(
            store.relational_row_page_recovery_status(),
            RelationalRowPageRecoveryStatus::LiveCurrent {
                base_generation: 1,
                base_commit_epoch: 1,
                visible_commit_epoch: 3,
                live_batches: 1,
                live_entries: 1,
                ..
            }
        ));
        let current = store.relational_row_pages.read_view.as_ref().unwrap();
        assert!(matches!(
            current.overlay_value("documents", &key(3)).unwrap(),
            Some(hawdb_storage::relational::RelationalRowPageRecoveredValue::Present(value))
                if value == row(3, "three")
        ));
        assert!(!Arc::ptr_eq(&view, current));
        assert!(Arc::ptr_eq(
            &view,
            snapshot.relational_row_pages.read_view.as_ref().unwrap()
        ));

        let before_graph_commit = Arc::clone(current);
        store
            .create_node(&mut catalog, "Note", BTreeMap::new())
            .unwrap();
        assert!(matches!(
            store.relational_row_page_recovery_status(),
            RelationalRowPageRecoveryStatus::LiveCurrent {
                visible_commit_epoch: 4,
                live_batches: 1,
                live_entries: 1,
                ..
            }
        ));
        let after_graph_commit = store.relational_row_pages.read_view.as_ref().unwrap();
        assert_eq!(after_graph_commit.latest_live_commit_epoch(), Some(3));
        assert!(!Arc::ptr_eq(&before_graph_commit, after_graph_commit));
        assert!(matches!(
            after_graph_commit
                .overlay_value("documents", &key(3))
                .unwrap(),
            Some(hawdb_storage::relational::RelationalRowPageRecoveredValue::Present(value))
                if value == row(3, "three")
        ));

        let pinned_epoch_four = Arc::clone(after_graph_commit);
        let pinned_before_ddl = store.snapshot();
        store
            .commit_relational_transaction(
                &mut catalog,
                RelationalTransaction {
                    writes: vec![RelationalWrite::AddColumn {
                        table: "documents".to_string(),
                        column: RelationalColumnSchema {
                            name: "archived".to_string(),
                            scalar_type: RelationalScalarType::Boolean,
                            nullable: false,
                            default: Some(RelationalColumnDefault::Literal(
                                RelationalValue::Boolean(false),
                            )),
                        },
                    }],
                },
            )
            .unwrap();
        assert!(matches!(
            store.relational_row_page_recovery_status(),
            RelationalRowPageRecoveryStatus::LiveUnavailable {
                base_generation: 1,
                base_commit_epoch: 1,
                last_visible_commit_epoch: 4,
                failed_commit_epoch: 5,
                checkpoint_required: true,
                reason,
            } if reason.contains("requires a schema checkpoint")
        ));
        assert!(store.relational_row_pages.read_view.is_none());
        // Resident rows serve reads while the schema checkpoint is pending
        // (#1593); there is no canonical row reader to open.
        assert!(matches!(
            store.open_relational_row_snapshot_reader(),
            Ok(None)
        ));
        assert!(Arc::ptr_eq(
            &pinned_epoch_four,
            pinned_before_ddl
                .relational_row_pages
                .read_view
                .as_ref()
                .unwrap()
        ));

        std::fs::remove_dir_all(path).unwrap();
    }

    #[test]
    fn sparse_writable_recovery_hydrates_checkpoint_and_prior_wal_rows() {
        let seed = WalReplayConfig {
            relational_index_mode: RelationalIndexMode::Shadow,
            ..WalReplayConfig::default()
        };
        let path = seed_row_root("sparse-writable-hydration", seed);
        let mut oracle_catalog = Catalog::default();
        let oracle = GraphStore::open_with_durability_and_replay_config(
            &path,
            &mut oracle_catalog,
            DurabilityPolicy::default(),
            seed,
        )
        .unwrap();
        let index_limits = oracle.relational_index_live_capture_limits().unwrap();
        let row_limits = oracle.relational_row_live_capture_limits().unwrap();
        let first = RelationalTransaction {
            writes: vec![RelationalWrite::Insert {
                table: "documents".to_string(),
                rows: vec![row(2, "two")],
                mode: RelationalInsertMode::Error,
            }],
        };
        let (after_first, _, _, first_access) = oracle
            .relational_state
            .stage_transaction_with_index_row_and_replay_access(
                first.clone(),
                oracle.relational_mutation_limits,
                oracle.relational_overflow_config,
                index_limits,
                row_limits,
            )
            .unwrap();
        let checkpoint_probe = RelationalTransaction {
            writes: vec![RelationalWrite::DeleteByPrimaryKey {
                table: "documents".to_string(),
                keys: vec![key(1)],
            }],
        };
        let (_, _, _, checkpoint_access) = oracle
            .relational_state
            .stage_transaction_with_index_row_and_replay_access(
                checkpoint_probe,
                oracle.relational_mutation_limits,
                oracle.relational_overflow_config,
                index_limits,
                row_limits,
            )
            .unwrap();
        let second = RelationalTransaction {
            writes: vec![RelationalWrite::UpdateWhere {
                table: "documents".to_string(),
                assignments: vec![RelationalUpdateAssignment {
                    column: "body".to_string(),
                    value: RelationalUpdateValue::Value(RelationalValue::Text(
                        "updated".to_string(),
                    )),
                }],
                predicate: RelationalPredicate::Compare {
                    column: "body".to_string(),
                    op: RelationalComparisonOp::Eq,
                    value: RelationalValue::Text("two".to_string()),
                },
            }],
        };
        let (expected, _, _, second_access) = after_first
            .stage_transaction_with_index_row_and_replay_access(
                second.clone(),
                oracle.relational_mutation_limits,
                oracle.relational_overflow_config,
                index_limits,
                row_limits,
            )
            .unwrap();
        assert_eq!(first_access.entries().len(), 1);
        assert_eq!(second_access.entries().len(), 2);
        drop(oracle);

        let replay = WalReplayConfig {
            residency_mode: StorageResidencyMode::OutOfCore,
            relational_index_mode: RelationalIndexMode::Authoritative,
            ..WalReplayConfig::default()
        };
        let mut catalog = Catalog::default();
        let mut store = GraphStore::open_with_durability_and_replay_config(
            &path,
            &mut catalog,
            DurabilityPolicy::default(),
            replay,
        )
        .unwrap();
        assert!(store.relational_state.canonical_row_metadata_only());
        store.mount_relational_row_pages_for_recovery().unwrap();
        store.mount_relational_index_shadow_for_recovery();

        let read_budget_error = store
            .hydrate_sparse_relational_recovery_access(
                &checkpoint_access,
                RelationalRowChangeCaptureLimits {
                    max_entries: row_limits.max_entries,
                    max_bytes: NonZeroUsize::new(1).unwrap(),
                },
            )
            .unwrap_err();
        assert!(
            matches!(
                &read_budget_error,
                RelationalError::Admission(message) if message.contains("byte")
            ),
            "unexpected sparse recovery budget error: {read_budget_error:?}"
        );

        store
            .stage_recovered_relational_transaction(first, Some(first_access), 2, None)
            .unwrap();
        assert!(store.relational_state.canonical_row_metadata_only());
        assert!(!store.relational_state.materialized_rows_resident());
        assert_eq!(store.relational_state.row_count("documents"), 2);
        assert!(matches!(
            store
                .relational_row_pages
                .recovery_builder
                .as_ref()
                .unwrap()
                .lookup_staged("documents", &key(2))
                .unwrap()
                .0,
            Some(RelationalRowPageRecoveredValue::Present(value)) if value == row(2, "two")
        ));

        store
            .stage_recovered_relational_transaction(second, Some(second_access), 3, None)
            .unwrap();
        assert!(store.relational_state.canonical_row_metadata_only());
        assert_eq!(
            store.relational_state.row_count("documents"),
            expected.row_count("documents")
        );
        assert!(matches!(
            store
                .relational_row_pages
                .recovery_builder
                .as_ref()
                .unwrap()
                .lookup_staged("documents", &key(2))
                .unwrap()
                .0,
            Some(RelationalRowPageRecoveredValue::Present(value)) if value == row(2, "updated")
        ));

        drop(store);
        std::fs::remove_dir_all(path).unwrap();
    }

    #[test]
    fn live_row_admission_rejects_before_wal_append() {
        let replay = WalReplayConfig::default();
        let path = seed_row_root_with_wal_insert("live-admission", replay);
        let mut catalog = Catalog::default();
        let mut store = GraphStore::open_with_durability_and_replay_config(
            &path,
            &mut catalog,
            DurabilityPolicy::default(),
            replay,
        )
        .unwrap();
        let commit_epoch = store.commit_epoch;
        let next_lsn = store.durable.as_ref().unwrap().next_lsn;
        let previous_limits = store.relational_row_pages.live_limits;
        store.relational_row_pages.live_limits = RelationalRowChangeCaptureLimits {
            max_entries: NonZeroUsize::new(1).unwrap(),
            max_bytes: previous_limits.max_bytes,
        };

        let error = store
            .commit_relational_transaction(
                &mut catalog,
                RelationalTransaction {
                    writes: vec![RelationalWrite::Insert {
                        table: "documents".to_string(),
                        rows: vec![row(3, "three"), row(4, "four")],
                        mode: RelationalInsertMode::Error,
                    }],
                },
            )
            .unwrap_err();

        assert!(error.to_string().contains("before WAL append"));
        assert_eq!(store.commit_epoch, commit_epoch);
        assert_eq!(store.durable.as_ref().unwrap().next_lsn, next_lsn);
        assert!(store.relational_state.row("documents", &key(3)).is_none());
        assert!(store.relational_state.row("documents", &key(4)).is_none());
        assert!(matches!(
            store.relational_row_page_recovery_status(),
            RelationalRowPageRecoveryStatus::WalRecovered {
                recovered_commit_epoch: 2,
                ..
            }
        ));

        std::fs::remove_dir_all(path).unwrap();
    }

    #[test]
    fn metadata_only_writable_commit_hydrates_live_candidates_and_publishes_rows() {
        let seed = WalReplayConfig {
            relational_index_mode: RelationalIndexMode::Shadow,
            ..WalReplayConfig::default()
        };
        let path = seed_row_root("metadata-only-live-commit", seed);
        let replay = WalReplayConfig {
            residency_mode: StorageResidencyMode::OutOfCore,
            relational_index_mode: RelationalIndexMode::Authoritative,
            ..WalReplayConfig::default()
        };
        let mut catalog = Catalog::default();
        let mut store = GraphStore::open_with_durability_and_replay_config(
            &path,
            &mut catalog,
            DurabilityPolicy::default(),
            replay,
        )
        .unwrap();
        assert!(store.relational_state.canonical_row_metadata_only());

        store
            .commit_relational_transaction(
                &mut catalog,
                RelationalTransaction {
                    writes: vec![RelationalWrite::Insert {
                        table: "documents".to_string(),
                        rows: vec![row(2, "two")],
                        mode: RelationalInsertMode::Error,
                    }],
                },
            )
            .unwrap();
        store
            .commit_relational_transaction(
                &mut catalog,
                RelationalTransaction {
                    writes: vec![RelationalWrite::UpdateWhere {
                        table: "documents".to_string(),
                        assignments: vec![
                            RelationalUpdateAssignment {
                                column: "id".to_string(),
                                value: RelationalUpdateValue::Value(RelationalValue::BigInt(3)),
                            },
                            RelationalUpdateAssignment {
                                column: "body".to_string(),
                                value: RelationalUpdateValue::Value(RelationalValue::Text(
                                    "updated".to_string(),
                                )),
                            },
                        ],
                        predicate: RelationalPredicate::Compare {
                            column: "id".to_string(),
                            op: RelationalComparisonOp::Eq,
                            value: RelationalValue::BigInt(1),
                        },
                    }],
                },
            )
            .unwrap();

        assert!(store.relational_state.canonical_row_metadata_only());
        assert!(!store.relational_state.materialized_rows_resident());
        assert_eq!(store.relational_state.materialized_row_count(), 0);
        assert_eq!(store.relational_state.row_count("documents"), 2);
        assert_eq!(store.commit_epoch, 3);
        let reader = store
            .open_relational_row_snapshot_reader()
            .unwrap()
            .unwrap();
        let mut hydration = RelationalHydrationBudget::default();
        let (projected, report) = reader
            .point_projected(
                "documents",
                &key(3),
                &[0, 1],
                RelationalRowPageSnapshotReadLimits::default(),
                &mut hydration,
                &RuntimeTaskContext::default(),
            )
            .unwrap();
        assert_eq!(
            projected.unwrap().fields[1].value,
            RelationalValue::Text("updated".to_string())
        );
        let (old_primary_key, _) = reader
            .point_projected(
                "documents",
                &key(1),
                &[0, 1],
                RelationalRowPageSnapshotReadLimits::default(),
                &mut hydration,
                &RuntimeTaskContext::default(),
            )
            .unwrap();
        assert!(old_primary_key.is_none());
        assert_eq!(report.identity.visible_commit_epoch, 3);
        assert!(matches!(
            store.relational_row_page_recovery_status(),
            RelationalRowPageRecoveryStatus::LiveCurrent {
                visible_commit_epoch: 3,
                ..
            }
        ));

        drop(store);
        let mut reopened_catalog = Catalog::default();
        let mut reopened = GraphStore::open_with_durability_and_replay_config(
            &path,
            &mut reopened_catalog,
            DurabilityPolicy::default(),
            replay,
        )
        .unwrap();
        assert!(reopened.relational_state.canonical_row_metadata_only());
        assert!(!reopened.relational_state.materialized_rows_resident());
        assert_eq!(reopened.relational_state.row_count("documents"), 2);
        assert!(matches!(
            reopened.relational_row_page_recovery_status(),
            RelationalRowPageRecoveryStatus::WalRecovered {
                recovered_commit_epoch: 3,
                ..
            }
        ));
        reopened
            .commit_relational_transaction(
                &mut reopened_catalog,
                RelationalTransaction {
                    writes: vec![RelationalWrite::Insert {
                        table: "documents".to_string(),
                        rows: vec![row(4, "after-reopen")],
                        mode: RelationalInsertMode::Error,
                    }],
                },
            )
            .unwrap();
        assert_eq!(reopened.commit_epoch, 4);
        assert_eq!(reopened.relational_state.row_count("documents"), 3);
        assert!(matches!(
            reopened.relational_row_page_recovery_status(),
            RelationalRowPageRecoveryStatus::LiveCurrent {
                visible_commit_epoch: 4,
                ..
            }
        ));
        drop(reopened);
        std::fs::remove_dir_all(path).unwrap();
    }

    #[test]
    fn metadata_only_monotonic_append_matches_fallback_semantics() {
        let seed = WalReplayConfig {
            relational_index_mode: RelationalIndexMode::Shadow,
            ..WalReplayConfig::default()
        };
        let path = seed_row_root("metadata-only-monotonic-append", seed);
        let replay = WalReplayConfig {
            residency_mode: StorageResidencyMode::OutOfCore,
            relational_index_mode: RelationalIndexMode::Authoritative,
            ..WalReplayConfig::default()
        };
        let mut catalog = Catalog::default();
        let mut store = GraphStore::open_with_durability_and_replay_config(
            &path,
            &mut catalog,
            DurabilityPolicy::default(),
            replay,
        )
        .unwrap();
        store.set_relational_monotonic_append_fast_path_enabled(true);

        store
            .commit_relational_transaction(
                &mut catalog,
                RelationalTransaction {
                    writes: vec![RelationalWrite::Insert {
                        table: "documents".to_string(),
                        rows: vec![row(2, "two"), row(3, "three")],
                        mode: RelationalInsertMode::Error,
                    }],
                },
            )
            .expect("commit monotonic append batch");
        store
            .commit_relational_transaction(
                &mut catalog,
                RelationalTransaction {
                    writes: vec![RelationalWrite::Insert {
                        table: "documents".to_string(),
                        rows: vec![row(5, "five"), row(4, "four")],
                        mode: RelationalInsertMode::Error,
                    }],
                },
            )
            .expect("out-of-order batch uses point fallback");
        assert_eq!(store.relational_state.row_count("documents"), 5);

        let commit_epoch = store.commit_epoch;
        let next_lsn = store.durable.as_ref().unwrap().next_lsn;
        let duplicate = store
            .commit_relational_transaction(
                &mut catalog,
                RelationalTransaction {
                    writes: vec![RelationalWrite::Insert {
                        table: "documents".to_string(),
                        rows: vec![row(4, "duplicate"), row(6, "six")],
                        mode: RelationalInsertMode::Error,
                    }],
                },
            )
            .expect_err("range proof falls back when a partition successor exists");
        assert!(duplicate.to_string().contains("duplicate primary key"));
        assert_eq!(store.commit_epoch, commit_epoch);
        assert_eq!(store.durable.as_ref().unwrap().next_lsn, next_lsn);
        assert_eq!(store.relational_state.row_count("documents"), 5);
        let metrics = store.storage_residency_report().relational_rows;
        assert_eq!(metrics.monotonic_append_attempts, 2);
        assert_eq!(metrics.monotonic_append_hits, 1);
        assert_eq!(metrics.monotonic_append_fallbacks, 1);
        assert_eq!(metrics.monotonic_append_proven_absent_primary_keys, 2);

        drop(store);
        std::fs::remove_dir_all(path).unwrap();
    }

    #[test]
    fn metadata_only_monotonic_append_is_default_off_and_reduces_hydration_when_enabled() {
        let seed = WalReplayConfig {
            relational_index_mode: RelationalIndexMode::Shadow,
            ..WalReplayConfig::default()
        };
        let path = unique_test_dir("metadata-only-monotonic-append-reads");
        let event_schema = RelationalTableSchema {
            materialized_view: None,
            name: "events".to_string(),
            columns: vec![
                RelationalColumnSchema {
                    name: "stream".to_string(),
                    scalar_type: RelationalScalarType::Text,
                    nullable: false,
                    default: None,
                },
                RelationalColumnSchema {
                    name: "sequence".to_string(),
                    scalar_type: RelationalScalarType::BigInt,
                    nullable: false,
                    default: None,
                },
                RelationalColumnSchema {
                    name: "payload".to_string(),
                    scalar_type: RelationalScalarType::Text,
                    nullable: false,
                    default: None,
                },
            ],
            primary_key: vec!["stream".to_string(), "sequence".to_string()],
            unique_constraints: Vec::new(),
            foreign_keys: Vec::new(),
            indexes: Vec::new(),
        };
        let event = |stream: &str, sequence: i64| {
            RelationalRow::new(vec![
                RelationalValue::Text(stream.to_string()),
                RelationalValue::BigInt(sequence),
                RelationalValue::Text("x".repeat(128)),
            ])
        };
        let mut seed_catalog = Catalog::default();
        let mut seed_store = GraphStore::open_with_durability_and_replay_config(
            &path,
            &mut seed_catalog,
            DurabilityPolicy::default(),
            seed,
        )
        .unwrap();
        let seed_rows = (0..512)
            .flat_map(|sequence| [event("a", sequence), event("c", sequence)])
            .collect::<Vec<_>>();
        seed_store
            .commit_relational_transaction(
                &mut seed_catalog,
                RelationalTransaction {
                    writes: vec![
                        RelationalWrite::CreateTable(event_schema),
                        RelationalWrite::Insert {
                            table: "events".to_string(),
                            rows: seed_rows,
                            mode: RelationalInsertMode::Error,
                        },
                    ],
                },
            )
            .unwrap();
        seed_store.checkpoint(&seed_catalog).unwrap();
        drop(seed_store);
        let replay = WalReplayConfig {
            residency_mode: StorageResidencyMode::OutOfCore,
            relational_index_mode: RelationalIndexMode::Authoritative,
            ..WalReplayConfig::default()
        };
        let mut catalog = Catalog::default();
        let mut store = GraphStore::open_with_durability_and_replay_config(
            &path,
            &mut catalog,
            DurabilityPolicy::default(),
            replay,
        )
        .unwrap();
        let ascending = (0..64)
            .map(|sequence| event("b", sequence))
            .collect::<Vec<_>>();
        let mut descending = ascending.clone();
        descending.reverse();
        let transaction = |rows| RelationalTransaction {
            writes: vec![RelationalWrite::Insert {
                table: "events".to_string(),
                rows,
                mode: RelationalInsertMode::Error,
            }],
        };
        let index_limits = store.relational_index_live_capture_limits().unwrap();
        let row_limits = store.relational_row_live_capture_limits().unwrap();
        let disabled = {
            let constraint_index = store
                .authoritative_relational_constraint_index()
                .unwrap()
                .unwrap();
            let (_, report, _) = store
                .hydrate_sparse_relational_workspace_with_report(
                    &store.relational_state,
                    store
                        .open_relational_row_snapshot_reader()
                        .unwrap()
                        .unwrap(),
                    &transaction(ascending.clone()),
                    index_limits,
                    row_limits,
                    &constraint_index,
                )
                .expect("hydrate default-off append batch");
            report
        };
        assert_eq!(disabled.monotonic_append_attempts, 0);
        assert_eq!(disabled.point_reads, 64, "disabled report: {disabled:?}");

        store.set_relational_monotonic_append_fast_path_enabled(true);
        let constraint_index = store
            .authoritative_relational_constraint_index()
            .unwrap()
            .unwrap();
        let (_, fast, _) = store
            .hydrate_sparse_relational_workspace_with_report(
                &store.relational_state,
                store
                    .open_relational_row_snapshot_reader()
                    .unwrap()
                    .unwrap(),
                &transaction(ascending),
                index_limits,
                row_limits,
                &constraint_index,
            )
            .expect("hydrate monotonic append batch");
        let (_, fallback, _) = store
            .hydrate_sparse_relational_workspace_with_report(
                &store.relational_state,
                store
                    .open_relational_row_snapshot_reader()
                    .unwrap()
                    .unwrap(),
                &transaction(descending),
                index_limits,
                row_limits,
                &constraint_index,
            )
            .expect("hydrate point fallback batch");

        assert_eq!(fast.monotonic_append_hits, 1, "fast report: {fast:?}");
        assert_eq!(fast.monotonic_append_fallbacks, 0, "fast report: {fast:?}");
        assert_eq!(fast.point_reads, 0, "fast report: {fast:?}");
        assert_eq!(fast.range_reads, 0, "fast report: {fast:?}");
        assert_eq!(fallback.monotonic_append_attempts, 0);
        assert_eq!(fallback.point_reads, 64, "fallback report: {fallback:?}");
        // The b-gap falls inside a v2 page that also holds partition c, so the
        // proof reads that one page and the hydration report charges it.
        assert_eq!(fast.pages_read, 1, "fast report: {fast:?}");
        assert_eq!(fast.rows_decoded, 1, "fast report: {fast:?}");
        assert!(fast.bytes_read > 0, "fast report: {fast:?}");
        let probe_bytes = fast.bytes_read;
        // Format v2 packs rows by bytes, so the appended keys fall inside the
        // page that also holds the next partition. Each fallback point read
        // must read that page to prove absence (v1's 256-row pages happened
        // to end at the partition gap, so descriptor bounds sufficed).
        assert_eq!(fallback.pages_read, 64, "fallback report: {fallback:?}");
        assert!(fallback.bytes_read > 0, "fallback report: {fallback:?}");

        // The proof reads under the hydration's remaining budget, and a
        // serving-cache hit is charged like a file read.
        let hydrate_append = |row_limits| {
            store.hydrate_sparse_relational_workspace_with_report(
                &store.relational_state,
                store
                    .open_relational_row_snapshot_reader()
                    .unwrap()
                    .unwrap(),
                &transaction(
                    (0..64)
                        .map(|sequence| event("b", sequence))
                        .collect::<Vec<_>>(),
                ),
                index_limits,
                row_limits,
                &constraint_index,
            )
        };
        let (_, cached, _) = hydrate_append(row_limits).expect("hydrate cached append batch");
        assert_eq!(cached.monotonic_append_hits, 1, "cached report: {cached:?}");
        assert_eq!(cached.pages_read, 1, "cached report: {cached:?}");
        assert_eq!(cached.bytes_read, probe_bytes, "cached report: {cached:?}");
        let short = RelationalRowChangeCaptureLimits {
            max_bytes: NonZeroUsize::new(probe_bytes - 1).unwrap(),
            ..row_limits
        };
        let Err(error) = hydrate_append(short) else {
            panic!("a byte budget below the straddling page rejects the proof");
        };
        assert!(error.to_string().contains("byte limit"), "{error}");

        drop(store);
        std::fs::remove_dir_all(path).unwrap();
    }

    #[test]
    fn metadata_only_live_hydration_budget_rejects_before_wal() {
        let seed = WalReplayConfig {
            relational_index_mode: RelationalIndexMode::Shadow,
            ..WalReplayConfig::default()
        };
        let path = seed_row_root("metadata-only-live-budget", seed);
        let replay = WalReplayConfig {
            residency_mode: StorageResidencyMode::OutOfCore,
            relational_index_mode: RelationalIndexMode::Authoritative,
            ..WalReplayConfig::default()
        };
        let mut catalog = Catalog::default();
        let mut store = GraphStore::open_with_durability_and_replay_config(
            &path,
            &mut catalog,
            DurabilityPolicy::default(),
            replay,
        )
        .unwrap();
        assert!(store.relational_state.canonical_row_metadata_only());
        store.relational_row_pages.live_limits.max_entries = NonZeroUsize::new(1).unwrap();
        let commit_epoch = store.commit_epoch;
        let next_lsn = store.durable.as_ref().unwrap().next_lsn;
        let view_identity = store
            .relational_row_pages
            .read_view
            .as_ref()
            .unwrap()
            .identity();

        let error = store
            .commit_relational_transaction(
                &mut catalog,
                RelationalTransaction {
                    writes: vec![RelationalWrite::Insert {
                        table: "documents".to_string(),
                        rows: vec![row(2, "two"), row(3, "three")],
                        mode: RelationalInsertMode::Error,
                    }],
                },
            )
            .unwrap_err();

        assert!(error.to_string().contains("workspace"));
        assert_eq!(store.commit_epoch, commit_epoch);
        assert_eq!(store.durable.as_ref().unwrap().next_lsn, next_lsn);
        assert_eq!(
            store
                .relational_row_pages
                .read_view
                .as_ref()
                .unwrap()
                .identity(),
            view_identity
        );
        assert_eq!(store.relational_state.row_count("documents"), 1);
        assert!(store.relational_state.canonical_row_metadata_only());

        drop(store);
        std::fs::remove_dir_all(path).unwrap();
    }

    #[test]
    fn metadata_only_writable_upsert_hydrates_authoritative_unique_postings() {
        let path = unique_test_dir("metadata-only-live-upsert");
        let seed = WalReplayConfig {
            relational_index_mode: RelationalIndexMode::Shadow,
            ..WalReplayConfig::default()
        };
        let mut catalog = Catalog::default();
        let mut store = GraphStore::open_with_durability_and_replay_config(
            &path,
            &mut catalog,
            DurabilityPolicy::default(),
            seed,
        )
        .unwrap();
        store
            .commit_relational_transaction(
                &mut catalog,
                RelationalTransaction {
                    writes: vec![
                        RelationalWrite::CreateTable(upsert_schema()),
                        RelationalWrite::Insert {
                            table: "accounts".to_string(),
                            rows: vec![upsert_row(1, "alice", "old")],
                            mode: RelationalInsertMode::Error,
                        },
                    ],
                },
            )
            .unwrap();
        store.checkpoint(&catalog).unwrap();
        drop(store);

        let replay = WalReplayConfig {
            residency_mode: StorageResidencyMode::OutOfCore,
            relational_index_mode: RelationalIndexMode::Authoritative,
            ..WalReplayConfig::default()
        };
        let mut catalog = Catalog::default();
        let mut store = GraphStore::open_with_durability_and_replay_config(
            &path,
            &mut catalog,
            DurabilityPolicy::default(),
            replay,
        )
        .unwrap();
        assert!(store.relational_state.canonical_row_metadata_only());

        store
            .commit_relational_transaction(
                &mut catalog,
                RelationalTransaction {
                    writes: vec![RelationalWrite::Upsert {
                        table: "accounts".to_string(),
                        rows: vec![upsert_row(2, "alice", "new")],
                        conflict_columns: vec!["handle".to_string()],
                        action: RelationalConflictAction::Update(vec![
                            RelationalUpsertAssignment {
                                column: "payload".to_string(),
                                value: RelationalUpsertValue::ExcludedColumn("payload".to_string()),
                            },
                        ]),
                    }],
                },
            )
            .unwrap();

        assert!(store.relational_state.canonical_row_metadata_only());
        assert_eq!(store.relational_state.row_count("accounts"), 1);
        let reader = store
            .open_relational_row_snapshot_reader()
            .unwrap()
            .unwrap();
        let mut hydration = RelationalHydrationBudget::default();
        let (updated, _) = reader
            .point_projected(
                "accounts",
                &key(1),
                &[0, 1, 2],
                RelationalRowPageSnapshotReadLimits::default(),
                &mut hydration,
                &RuntimeTaskContext::default(),
            )
            .unwrap();
        assert_eq!(
            updated.unwrap().fields[2].value,
            RelationalValue::Text("new".to_string())
        );
        let (insert_key, _) = reader
            .point_projected(
                "accounts",
                &key(2),
                &[0, 1, 2],
                RelationalRowPageSnapshotReadLimits::default(),
                &mut hydration,
                &RuntimeTaskContext::default(),
            )
            .unwrap();
        assert!(insert_key.is_none());

        drop(store);
        std::fs::remove_dir_all(path).unwrap();
    }

    #[test]
    fn read_only_open_reuses_an_exact_published_row_delta() {
        let replay = WalReplayConfig {
            relational_index_mode: RelationalIndexMode::Shadow,
            ..WalReplayConfig::default()
        };
        let path = seed_row_root_with_wal_insert("read-only-row-delta", replay);

        let mut writable_catalog = Catalog::default();
        let writable = GraphStore::open_with_durability_and_replay_config(
            &path,
            &mut writable_catalog,
            DurabilityPolicy::default(),
            replay,
        )
        .unwrap();
        let recovery_status = writable.relational_row_page_recovery_status();
        assert!(
            matches!(
                recovery_status,
                RelationalRowPageRecoveryStatus::WalRecovered {
                    recovered_commit_epoch: 2,
                    peak_dirty_bytes: Some(_),
                    ..
                }
            ),
            "unexpected recovery status: {recovery_status:?}"
        );
        drop(writable);

        let mut read_only_catalog = Catalog::default();
        let read_only = GraphStore::open_read_only_with_durability_and_replay_config(
            &path,
            &mut read_only_catalog,
            DurabilityPolicy::default(),
            WalReplayConfig {
                recovery_mode: crate::config::RecoveryMode::Strict,
                residency_mode: StorageResidencyMode::OutOfCore,
                relational_index_mode: RelationalIndexMode::Shadow,
                ..WalReplayConfig::default()
            },
        )
        .unwrap();
        assert!(read_only.relational_state.materialized_rows_resident());
        assert!(!read_only.relational_state.canonical_row_metadata_only());
        assert!(matches!(
            read_only.relational_row_page_recovery_status(),
            RelationalRowPageRecoveryStatus::WalRecovered {
                recovered_commit_epoch: 2,
                delta_entries: 1,
                peak_dirty_bytes: None,
                ..
            }
        ));
        let view = read_only.relational_row_pages.read_view.as_ref().unwrap();
        assert_eq!(
            view.recovery_delta().unwrap().manifest().tables()[0].row_count,
            2
        );
        assert!(matches!(
            view.overlay_value("documents", &key(2)).unwrap(),
            Some(hawdb_storage::relational::RelationalRowPageRecoveredValue::Present(value))
                if value == row(2, "two")
        ));

        std::fs::remove_dir_all(path).unwrap();
    }

    #[test]
    fn read_only_authoritative_wal_reuse_stays_metadata_only() {
        let replay = WalReplayConfig {
            relational_index_mode: RelationalIndexMode::Shadow,
            ..WalReplayConfig::default()
        };
        let path = seed_row_root_with_wal_insert("read-only-sparse-wal", replay);

        let mut writable_catalog = Catalog::default();
        let writable = GraphStore::open_with_durability_and_replay_config(
            &path,
            &mut writable_catalog,
            DurabilityPolicy::default(),
            replay,
        )
        .unwrap();
        assert!(matches!(
            writable.relational_row_page_recovery_status(),
            RelationalRowPageRecoveryStatus::WalRecovered {
                recovered_commit_epoch: 2,
                ..
            }
        ));
        assert!(matches!(
            writable.relational_index_shadow_recovery_status(),
            crate::store::RelationalIndexShadowRecoveryStatus::WalRecovered {
                recovered_commit_epoch: 2,
                ..
            }
        ));
        drop(writable);

        let mut read_only_catalog = Catalog::default();
        let read_only = GraphStore::open_read_only_with_durability_and_replay_config(
            &path,
            &mut read_only_catalog,
            DurabilityPolicy::default(),
            WalReplayConfig {
                recovery_mode: crate::config::RecoveryMode::Strict,
                residency_mode: StorageResidencyMode::OutOfCore,
                relational_index_mode: RelationalIndexMode::Authoritative,
                ..WalReplayConfig::default()
            },
        )
        .unwrap();

        assert!(!read_only.relational_state.materialized_rows_resident());
        assert!(read_only.relational_state.canonical_row_metadata_only());
        assert_eq!(read_only.relational_state.materialized_row_count(), 0);
        assert_eq!(read_only.relational_state.total_row_count(), 2);
        assert_eq!(read_only.relational_state.row_count("documents"), 2);
        assert!(matches!(
            read_only.relational_row_page_recovery_status(),
            RelationalRowPageRecoveryStatus::WalRecovered {
                recovered_commit_epoch: 2,
                delta_entries: 1,
                peak_dirty_bytes: None,
                ..
            }
        ));
        assert!(matches!(
            read_only.relational_index_shadow_recovery_status(),
            crate::store::RelationalIndexShadowRecoveryStatus::WalRecovered {
                recovered_commit_epoch: 2,
                delta_entries: 1,
                peak_dirty_bytes: 0,
                ..
            }
        ));
        let residency = read_only.storage_residency_report();
        assert!(residency.relational_rows.serving);
        assert_eq!(residency.relational_rows.materialized_row_bytes, 0);
        assert_eq!(residency.relational_rows.logical_row_count, 2);
        assert!(residency.relational_indexes.serving);
        assert_eq!(residency.relational_indexes.recovery_delta_entries, 1);

        let reader = read_only
            .open_relational_row_snapshot_reader()
            .unwrap()
            .expect("source-exact row recovery reader");
        let mut hydration = RelationalHydrationBudget::default();
        let (projected, _) = reader
            .point_projected(
                "documents",
                &key(2),
                &[1],
                RelationalRowPageSnapshotReadLimits::default(),
                &mut hydration,
                &RuntimeTaskContext::default(),
            )
            .unwrap();
        assert_eq!(
            projected.unwrap().fields[0].value,
            RelationalValue::Text("two".to_string())
        );

        drop(reader);
        drop(read_only);
        std::fs::remove_file(path.join(RELATIONAL_INDEX_RECOVERY_MANIFEST_FILE)).unwrap();
        let mut missing_index_catalog = Catalog::default();
        let error = match GraphStore::open_read_only_with_durability_and_replay_config(
            &path,
            &mut missing_index_catalog,
            DurabilityPolicy::default(),
            WalReplayConfig {
                recovery_mode: crate::config::RecoveryMode::Strict,
                residency_mode: StorageResidencyMode::OutOfCore,
                relational_index_mode: RelationalIndexMode::Authoritative,
                ..WalReplayConfig::default()
            },
        ) {
            Ok(_) => panic!("missing source-exact index recovery artifact must fail closed"),
            Err(error) => error,
        };
        assert!(error
            .to_string()
            .contains("authoritative relational index view is unavailable"));

        std::fs::remove_dir_all(path).unwrap();
    }

    #[test]
    fn read_only_out_of_core_authoritative_open_detaches_checkpoint_rows() {
        let path = unique_test_dir("read-only-detached-rows");
        let mut catalog = Catalog::default();
        let mut store = GraphStore::open_with_durability_and_replay_config(
            &path,
            &mut catalog,
            DurabilityPolicy::default(),
            WalReplayConfig {
                relational_index_mode: RelationalIndexMode::Shadow,
                ..WalReplayConfig::default()
            },
        )
        .unwrap();
        store
            .commit_relational_transaction(
                &mut catalog,
                RelationalTransaction {
                    writes: vec![
                        RelationalWrite::CreateTable(schema()),
                        RelationalWrite::Insert {
                            table: "documents".to_string(),
                            rows: vec![row(1, "one"), row(2, "two")],
                            mode: RelationalInsertMode::Error,
                        },
                    ],
                },
            )
            .unwrap();
        store.checkpoint(&catalog).unwrap();
        drop(store);

        let mut catalog = Catalog::default();
        let read_only = GraphStore::open_read_only_with_durability_and_replay_config(
            &path,
            &mut catalog,
            DurabilityPolicy::default(),
            WalReplayConfig {
                recovery_mode: crate::config::RecoveryMode::Strict,
                residency_mode: StorageResidencyMode::OutOfCore,
                relational_index_mode: RelationalIndexMode::Authoritative,
                ..WalReplayConfig::default()
            },
        )
        .unwrap();

        assert!(!read_only.relational_state.materialized_rows_resident());
        assert!(read_only.relational_state.canonical_row_metadata_only());
        assert_eq!(read_only.relational_state.materialized_row_count(), 0);
        assert_eq!(
            read_only
                .relational_state
                .estimated_materialized_row_bytes(),
            0
        );
        assert_eq!(read_only.relational_state.row_count("documents"), 2);
        assert_eq!(read_only.relational_state.total_row_count(), 2);
        let residency = read_only.storage_residency_report().relational_rows;
        assert!(residency.serving);
        assert!(!residency.materialized_rows_resident);
        assert!(residency.checkpoint_state_metadata_only);
        assert_eq!(residency.materialized_row_count, 0);
        assert_eq!(residency.materialized_row_bytes, 0);
        assert_eq!(residency.logical_row_count, 2);

        let reader = read_only
            .open_relational_row_snapshot_reader()
            .unwrap()
            .expect("canonical row reader");
        let mut hydration = RelationalHydrationBudget::default();
        let (projected, _) = reader
            .point_projected(
                "documents",
                &key(2),
                &[1],
                RelationalRowPageSnapshotReadLimits::default(),
                &mut hydration,
                &RuntimeTaskContext::default(),
            )
            .unwrap();
        assert_eq!(
            projected.unwrap().fields[0].value,
            RelationalValue::Text("two".to_string())
        );

        let mutation_error = read_only
            .relational_state
            .stage_transaction(
                RelationalTransaction {
                    writes: vec![RelationalWrite::Insert {
                        table: "documents".to_string(),
                        rows: vec![row(3, "three")],
                        mode: RelationalInsertMode::Error,
                    }],
                },
                RelationalMutationLimits::default(),
                RelationalOverflowConfig::default(),
            )
            .unwrap_err();
        assert!(mutation_error
            .to_string()
            .contains("requires materialized relational rows"));
        let qualification_error = read_only
            .qualify_relational_index_read_view(
                crate::store::RelationalIndexViewQualificationOptions::default(),
            )
            .unwrap_err();
        assert!(qualification_error
            .to_string()
            .contains("requires materialized relational rows"));

        std::fs::remove_dir_all(path).unwrap();
    }

    #[test]
    fn canonical_checkpoint_rewrites_only_dirty_relational_pages() {
        let path = unique_test_dir("canonical-dirty-pages");
        let _row_cap = LegacyRowCap::new(&path);
        let replay = WalReplayConfig::default();
        let mut catalog = Catalog::default();
        let mut store = GraphStore::open_with_durability_and_replay_config(
            &path,
            &mut catalog,
            DurabilityPolicy::default(),
            replay,
        )
        .unwrap();
        store
            .commit_relational_transaction(
                &mut catalog,
                RelationalTransaction {
                    writes: vec![
                        RelationalWrite::CreateTable(schema()),
                        RelationalWrite::Insert {
                            table: "documents".to_string(),
                            rows: (0..300).map(|id| row(id, &format!("body-{id}"))).collect(),
                            mode: RelationalInsertMode::Error,
                        },
                    ],
                },
            )
            .unwrap();
        store.checkpoint(&catalog).unwrap();
        let first = RelationalRowPageRootReader::open_generation(
            &path,
            1,
            RelationalRowPagePublicationConfig::default(),
        )
        .unwrap();
        assert_eq!(first.manifest().dirty_page_count, 2);
        assert_eq!(first.manifest().root_page_count, 2);

        store
            .commit_relational_transaction(
                &mut catalog,
                RelationalTransaction {
                    writes: vec![RelationalWrite::Insert {
                        table: "documents".to_string(),
                        rows: vec![row(1, "replacement")],
                        mode: RelationalInsertMode::Replace,
                    }],
                },
            )
            .unwrap();
        store.checkpoint(&catalog).unwrap();
        let second = RelationalRowPageRootReader::open_generation(
            &path,
            2,
            RelationalRowPagePublicationConfig::default(),
        )
        .unwrap();
        assert_eq!(second.manifest().dirty_page_count, 1);
        assert_eq!(second.manifest().root_page_count, 2);
        assert_eq!(physical_generations(&second), vec![2, 1]);
        let descriptor = second
            .find_table_page_descriptor("documents", &key(1))
            .unwrap()
            .unwrap();
        let page = second.read_page(&descriptor).unwrap();
        assert_eq!(
            page.rows
                .iter()
                .find(|entry| entry.primary_key == key(1))
                .map(|entry| &entry.row),
            Some(&row(1, "replacement"))
        );
        let mismatch = store
            .plan_relational_row_page_checkpoint(
                Some(first),
                3,
                2,
                RelationalRowPagePublicationConfig::default(),
                &crate::background::CheckpointWorkContext::default(),
            )
            .err()
            .expect("a stale row root must not trigger a silent rebuild");
        assert!(mismatch.to_string().contains("does not match base"));

        store
            .create_node(&mut catalog, "CheckpointMarker", BTreeMap::new())
            .unwrap();
        store.checkpoint(&catalog).unwrap();
        let third = RelationalRowPageRootReader::open_generation(
            &path,
            3,
            RelationalRowPagePublicationConfig::default(),
        )
        .unwrap();
        assert_eq!(third.manifest().dirty_page_count, 0);
        assert_eq!(third.manifest().root_page_count, 2);
        assert_eq!(physical_generations(&third), vec![2, 1]);

        std::fs::remove_dir_all(path).unwrap();
    }

    /// The row checkpoint capture and planner charge their working memory to
    /// the checkpoint's runtime reservation before they grow (#2065). A
    /// reservation smaller than the capture refuses it as a typed memory
    /// budget refusal (never `Storage`), recorded on a classified context as
    /// the deferred memory denial the automatic owner waits on and retries;
    /// once memory is available the same plan succeeds and releases it all.
    #[test]
    fn checkpoint_capture_and_planner_charge_the_memory_reservation() {
        use crate::background::checkpoint_charge_tests::BudgetController;
        use std::sync::atomic::Ordering;
        let path = unique_test_dir("capture-memory-admission");
        let _row_cap = LegacyRowCap::new(&path);
        let mut catalog = Catalog::default();
        let mut store = GraphStore::open_with_durability_and_replay_config(
            &path,
            &mut catalog,
            DurabilityPolicy::default(),
            WalReplayConfig::default(),
        )
        .unwrap();
        let insert = |store: &mut GraphStore, catalog: &mut Catalog, ids: std::ops::Range<i64>| {
            store
                .commit_relational_transaction(
                    catalog,
                    RelationalTransaction {
                        writes: vec![RelationalWrite::Insert {
                            table: "documents".to_string(),
                            rows: ids.map(|id| row(id, &format!("body-{id}"))).collect(),
                            mode: RelationalInsertMode::Error,
                        }],
                    },
                )
                .unwrap();
        };
        store
            .commit_relational_transaction(
                &mut catalog,
                RelationalTransaction {
                    writes: vec![RelationalWrite::CreateTable(schema())],
                },
            )
            .unwrap();
        insert(&mut store, &mut catalog, 0..300);
        store.checkpoint(&catalog).unwrap();
        insert(&mut store, &mut catalog, 300..2_300);
        let base = || {
            Some(
                RelationalRowPageRootReader::open_generation(
                    &path,
                    1,
                    RelationalRowPagePublicationConfig::default(),
                )
                .unwrap(),
            )
        };
        let epoch = store.commit_epoch();
        let config = RelationalRowPagePublicationConfig::default();

        let tight = BudgetController::new(16 * 1024);
        let work = tight.work();
        let refused = work.classify(|work| {
            store
                .plan_relational_row_page_checkpoint(base(), 2, epoch, config, work)
                .map(|_| ())
        });
        let Err(crate::background::CheckpointOperationError::Work(
            crate::background::CheckpointWorkError::Memory(
                hawdb_core::RuntimeMemoryError::AdmissionDenied {
                    retryable: true, ..
                },
            ),
        )) = refused
        else {
            panic!("expected a deferred memory denial: {refused:?}");
        };
        let error = store
            .plan_relational_row_page_checkpoint(base(), 2, epoch, config, &work)
            .err()
            .unwrap();
        let crate::error::HawDBError::ResourceBudgetExceeded(budget) = &error else {
            panic!("expected a typed memory budget refusal: {error:?}");
        };
        assert_eq!(budget.resource, hawdb_core::ResourceBudgetKind::MemoryBytes);
        assert_eq!(budget.owner, "relational row checkpoint capture");
        assert_eq!(budget.memory_class, Some("checkpoint_working_memory"));
        assert!(
            budget.requested > 0 && budget.budget <= 16 * 1024,
            "{budget:?}"
        );
        // The controller's denial is retryable (memory pressure within its
        // capacity), and the typed refusal keeps that decision (#2081).
        assert!(error.is_retryable());
        assert!(tight.denials.load(Ordering::SeqCst) >= 2);
        assert!(tight.peak.load(Ordering::SeqCst) <= 16 * 1024);
        assert_eq!(tight.live.load(Ordering::SeqCst), 0);
        assert!(!store.storage_handle_poisoned());

        // Memory frees: the same plan is admitted, charged and released.
        tight.budget.store(u64::MAX, Ordering::SeqCst);
        let plan = store
            .plan_relational_row_page_checkpoint(base(), 2, epoch, config, &work)
            .unwrap();
        assert_eq!(plan.deltas.len(), 1);
        let peak = tight.peak.load(Ordering::SeqCst);
        assert!(
            peak > 2_000 * 64,
            "the capture and change set are charged: {peak}"
        );
        assert_eq!(tight.live.load(Ordering::SeqCst), 0);
        drop(plan);
        // The planner charges its change set on its own reservation too.
        let planner_only = BudgetController::new(u64::MAX);
        let changes = (0..2_000)
            .map(|id| hawdb_storage::relational::RelationalRowChange {
                table: "documents".to_string(),
                primary_key: key(id),
                row: Some(row(id, "body")),
            })
            .collect::<Vec<_>>();
        let reader = base().unwrap();
        let schema_digest = reader.manifest().tables[0].schema_digest;
        let planner = |work: &crate::background::CheckpointWorkContext| {
            RelationalRowPageMutationPlanner::new(Some(&reader), 2, epoch, config)
                .unwrap()
                .with_change_memory(work)
        };
        planner(&planner_only.work())
            .plan_table("documents", schema_digest, 2, changes.clone())
            .unwrap();
        let planner_peak = planner_only.peak.load(Ordering::SeqCst);
        assert!(planner_peak > 2_000 * 32, "{planner_peak}");
        let refusing = BudgetController::new(planner_peak / 2);
        assert!(matches!(
            planner(&refusing.work()).plan_table("documents", schema_digest, 2, changes),
            Err(RelationalRowPageMutationError::Memory(_))
        ));
        assert_eq!(refusing.live.load(Ordering::SeqCst), 0);
        store.checkpoint(&catalog).unwrap();
        drop(store);
        std::fs::remove_dir_all(path).unwrap();
    }

    #[test]
    fn recovered_wal_rows_checkpoint_as_incremental_cow_pages() {
        let replay = WalReplayConfig::default();
        let path = seed_row_root_with_wal_insert("recovered-dirty-pages", replay);
        let mut catalog = Catalog::default();
        let mut store = GraphStore::open_with_durability_and_replay_config(
            &path,
            &mut catalog,
            DurabilityPolicy::default(),
            replay,
        )
        .unwrap();
        assert!(matches!(
            store.relational_row_page_recovery_status(),
            RelationalRowPageRecoveryStatus::WalRecovered {
                base_generation: 1,
                recovered_commit_epoch: 2,
                ..
            }
        ));

        store.checkpoint(&catalog).unwrap();
        let root = RelationalRowPageRootReader::open_generation(
            &path,
            2,
            RelationalRowPagePublicationConfig::default(),
        )
        .unwrap();
        assert_eq!(root.manifest().dirty_page_count, 1);
        assert_eq!(root.manifest().root_page_count, 1);
        assert_eq!(physical_generations(&root), vec![2]);
        assert_eq!(
            store.relational_state.row("documents", &key(2)),
            Some(&row(2, "two"))
        );

        drop(store);
        let mut reopened_catalog = Catalog::default();
        let reopened = GraphStore::open_with_durability_and_replay_config(
            &path,
            &mut reopened_catalog,
            DurabilityPolicy::default(),
            replay,
        )
        .unwrap();
        assert_eq!(
            reopened.relational_state.row("documents", &key(2)),
            Some(&row(2, "two"))
        );

        std::fs::remove_dir_all(path).unwrap();
    }

    #[test]
    fn schema_change_rebuilds_the_complete_relational_row_root() {
        let path = unique_test_dir("schema-rebuild");
        let _row_cap = LegacyRowCap::new(&path);
        let replay = WalReplayConfig::default();
        let mut catalog = Catalog::default();
        let mut store = GraphStore::open_with_durability_and_replay_config(
            &path,
            &mut catalog,
            DurabilityPolicy::default(),
            replay,
        )
        .unwrap();
        store
            .commit_relational_transaction(
                &mut catalog,
                RelationalTransaction {
                    writes: vec![
                        RelationalWrite::CreateTable(schema()),
                        RelationalWrite::Insert {
                            table: "documents".to_string(),
                            rows: (0..300).map(|id| row(id, &format!("body-{id}"))).collect(),
                            mode: RelationalInsertMode::Error,
                        },
                    ],
                },
            )
            .unwrap();
        store.checkpoint(&catalog).unwrap();
        store
            .commit_relational_transaction(
                &mut catalog,
                RelationalTransaction {
                    writes: vec![RelationalWrite::AddColumn {
                        table: "documents".to_string(),
                        column: RelationalColumnSchema {
                            name: "archived".to_string(),
                            scalar_type: RelationalScalarType::Boolean,
                            nullable: false,
                            default: Some(RelationalColumnDefault::Literal(
                                RelationalValue::Boolean(false),
                            )),
                        },
                    }],
                },
            )
            .unwrap();
        assert!(store.relational_row_pages.read_view.is_none());

        store.checkpoint(&catalog).unwrap();
        let rebuilt = RelationalRowPageRootReader::open_generation(
            &path,
            2,
            RelationalRowPagePublicationConfig::default(),
        )
        .unwrap();
        assert_eq!(rebuilt.manifest().dirty_page_count, 2);
        assert_eq!(rebuilt.manifest().root_page_count, 2);
        assert_eq!(physical_generations(&rebuilt), vec![2, 2]);

        std::fs::remove_dir_all(path).unwrap();
    }

    /// `(logical page id, physical generation)` of every page of `table`.
    fn table_pages(reader: &RelationalRowPageRootReader, table: &str) -> Vec<(u64, u64)> {
        let mut pages = Vec::new();
        reader
            .visit_table_pages(table, |descriptor| {
                pages.push((
                    descriptor.logical_page_id.get(),
                    descriptor.physical_generation,
                ));
                Ok(())
            })
            .unwrap();
        pages
    }

    fn bound_row_root(store: &GraphStore, path: &std::path::Path) -> RelationalRowPageRootReader {
        let generation = store
            .storage_residency_report()
            .relational_rows
            .base_generation
            .unwrap();
        RelationalRowPageRootReader::open_generation(
            path,
            generation,
            RelationalRowPagePublicationConfig::default(),
        )
        .unwrap()
    }

    fn bodies(store: &GraphStore, table: &str) -> Vec<i64> {
        store
            .relational_state()
            .rows(table)
            .map(|(_, row)| match &row.values()[0] {
                RelationalValue::BigInt(id) => *id,
                value => panic!("unexpected id {value:?}"),
            })
            .collect()
    }

    /// A schema change rewrites only the tables whose schema or row encoding
    /// changed (#1593). Other tables keep every page, including their
    /// physical generation; a rewritten table continues its page allocator.
    #[test]
    fn schema_change_rewrites_only_the_changed_tables() {
        let path = unique_test_dir("schema-per-table");
        let _row_cap = LegacyRowCap::new(&path);
        let mut catalog = Catalog::default();
        let mut store = GraphStore::open_with_durability_and_replay_config(
            &path,
            &mut catalog,
            DurabilityPolicy::default(),
            WalReplayConfig::default(),
        )
        .unwrap();
        let tables = ["documents", "messages", "notes"];
        let mut writes = Vec::new();
        for table in tables {
            writes.push(RelationalWrite::CreateTable(named_schema(table)));
            writes.push(RelationalWrite::Insert {
                table: table.to_string(),
                rows: (0..300)
                    .map(|id| row(id, &format!("{table}-{id}")))
                    .collect(),
                mode: RelationalInsertMode::Error,
            });
        }
        store
            .commit_relational_transaction(&mut catalog, RelationalTransaction { writes })
            .unwrap();
        store.checkpoint(&catalog).unwrap();
        let first = bound_row_root(&store, &path);
        let first_pages = tables.map(|table| table_pages(&first, table));
        assert!(first_pages.iter().all(|pages| pages.len() == 2));

        // CREATE TABLE plus a row change to another table in the same commit
        // writes only that table's leaf and an empty new table.
        store
            .commit_relational_transaction(
                &mut catalog,
                RelationalTransaction {
                    writes: vec![
                        RelationalWrite::CreateTable(named_schema("fresh")),
                        RelationalWrite::Insert {
                            table: "messages".to_string(),
                            rows: vec![row(1_000, "late")],
                            mode: RelationalInsertMode::Error,
                        },
                    ],
                },
            )
            .unwrap();
        assert!(store.relational_row_schema_checkpoint_required());
        store.checkpoint(&catalog).unwrap();
        assert!(!store.relational_row_schema_checkpoint_required());
        let second = bound_row_root(&store, &path);
        assert_eq!(second.manifest().dirty_page_count, 1);
        assert_eq!(table_pages(&second, "documents"), first_pages[0]);
        assert_eq!(table_pages(&second, "notes"), first_pages[2]);
        assert_ne!(table_pages(&second, "messages"), first_pages[1]);
        assert!(table_pages(&second, "fresh").is_empty());
        assert_eq!(second.table_root("fresh").unwrap().row_count, 0);
        // Root artifacts of older generations are reclaimed by later
        // checkpoints; keep what later steps compare against.
        let second_messages = table_pages(&second, "messages");
        let documents_allocator = second.table_root("documents").unwrap().next_page_id.get();
        drop(second);

        // An uncheckpointed insert, then ALTER TABLE: the altered table is
        // rewritten whole, including the insert, with page ids above its
        // previous allocator; the others are untouched.
        store
            .commit_relational_transaction(
                &mut catalog,
                RelationalTransaction {
                    writes: vec![RelationalWrite::Insert {
                        table: "documents".to_string(),
                        rows: vec![row(2_000, "before-alter")],
                        mode: RelationalInsertMode::Error,
                    }],
                },
            )
            .unwrap();
        store
            .commit_relational_transaction(
                &mut catalog,
                RelationalTransaction {
                    writes: vec![RelationalWrite::AddColumn {
                        table: "documents".to_string(),
                        column: RelationalColumnSchema {
                            name: "archived".to_string(),
                            scalar_type: RelationalScalarType::Boolean,
                            nullable: false,
                            default: Some(RelationalColumnDefault::Literal(
                                RelationalValue::Boolean(false),
                            )),
                        },
                    }],
                },
            )
            .unwrap();
        store.checkpoint(&catalog).unwrap();
        let third = bound_row_root(&store, &path);
        let generation = third.manifest().generation;
        let documents = table_pages(&third, "documents");
        assert_eq!(third.manifest().dirty_page_count, documents.len() as u64);
        assert!(documents
            .iter()
            .all(|(id, physical)| *id >= documents_allocator && *physical == generation));
        assert_eq!(third.table_root("documents").unwrap().row_count, 301);
        assert_eq!(third.table_root("documents").unwrap().column_count.get(), 3);
        assert_eq!(table_pages(&third, "messages"), second_messages);
        assert_eq!(table_pages(&third, "notes"), first_pages[2]);
        drop(third);

        // CREATE INDEX changes the schema digest every page header carries,
        // so it rewrites that table only.
        store
            .commit_relational_transaction(
                &mut catalog,
                RelationalTransaction {
                    writes: vec![RelationalWrite::CreateIndex {
                        table: "notes".to_string(),
                        index: hawdb_storage::relational::RelationalIndexSchema {
                            name: "notes_body".to_string(),
                            columns: vec!["body".to_string()],
                            included_columns: Vec::new(),
                            unique: false,
                            predicate: None,
                        },
                    }],
                },
            )
            .unwrap();
        store.checkpoint(&catalog).unwrap();
        let fourth = bound_row_root(&store, &path);
        let notes = table_pages(&fourth, "notes");
        assert_eq!(fourth.manifest().dirty_page_count, notes.len() as u64);
        assert!(notes.iter().all(|(id, _)| *id >= 3));
        assert_eq!(table_pages(&fourth, "documents"), documents);
        assert_eq!(table_pages(&fourth, "messages"), second_messages);
        drop(store);

        // Reopen recovers every table from the rewritten root.
        let mut catalog = Catalog::default();
        let store = GraphStore::open_with_durability_and_replay_config(
            &path,
            &mut catalog,
            DurabilityPolicy::default(),
            WalReplayConfig::default(),
        )
        .unwrap();
        assert_eq!(bodies(&store, "documents").len(), 301);
        assert!(bodies(&store, "documents").contains(&2_000));
        assert_eq!(bodies(&store, "messages").len(), 301);
        assert_eq!(bodies(&store, "notes").len(), 300);
        assert!(bodies(&store, "fresh").is_empty());
        assert_eq!(
            store
                .relational_state()
                .table_schema("documents")
                .unwrap()
                .columns
                .len(),
            3
        );
        assert_eq!(
            store
                .relational_state()
                .table_schema("notes")
                .unwrap()
                .indexes
                .len(),
            1
        );
        drop(store);
        std::fs::remove_dir_all(path).unwrap();
    }

    #[test]
    fn empty_table_schema_checkpoint_waits_and_stays_incremental_across_commits() {
        let path = unique_test_dir("schema-waits");
        let _row_cap = LegacyRowCap::new(&path);
        let mut catalog = Catalog::default();
        let mut store = GraphStore::open_with_durability_and_replay_config(
            &path,
            &mut catalog,
            DurabilityPolicy::default(),
            WalReplayConfig::default(),
        )
        .unwrap();
        let commit = |store: &mut GraphStore, catalog: &mut Catalog, writes| {
            store
                .commit_relational_transaction(catalog, RelationalTransaction { writes })
                .unwrap();
        };
        let mut writes = Vec::new();
        for table in ["documents", "messages", "notes"] {
            writes.push(RelationalWrite::CreateTable(named_schema(table)));
            writes.push(RelationalWrite::Insert {
                table: table.to_string(),
                rows: (0..300)
                    .map(|id| row(id, &format!("{table}-{id}")))
                    .collect(),
                mode: RelationalInsertMode::Error,
            });
        }
        commit(&mut store, &mut catalog, writes);
        store.checkpoint(&catalog).unwrap();
        let first = bound_row_root(&store, &path);
        let documents = table_pages(&first, "documents");
        let notes = table_pages(&first, "notes");
        let messages = table_pages(&first, "messages");
        drop(first);
        let index = |table: &str| RelationalWrite::CreateIndex {
            table: table.to_string(),
            index: hawdb_storage::relational::RelationalIndexSchema {
                name: format!("{table}_body"),
                columns: vec!["body".to_string()],
                included_columns: Vec::new(),
                unique: false,
                predicate: None,
            },
        };
        let insert = |table: &str, id: i64| RelationalWrite::Insert {
            table: table.to_string(),
            rows: vec![row(id, &format!("{table}-{id}"))],
            mode: RelationalInsertMode::Error,
        };

        // A new empty table, with an index and a row change to another table
        // in the same commit, leaves the checkpoint waiting (#1942).
        commit(
            &mut store,
            &mut catalog,
            vec![
                RelationalWrite::CreateTable(named_schema("fresh")),
                index("fresh"),
                insert("messages", 1_000),
            ],
        );
        assert!(store.relational_row_schema_checkpoint_required());
        assert!(store.relational_row_schema_checkpoint_can_wait());
        // Later commits advance the waiting rewrite: another table's change,
        // a non-relational commit, a second empty table and an index on it.
        commit(&mut store, &mut catalog, vec![insert("messages", 1_001)]);
        store
            .create_node(&mut catalog, "Graph", std::collections::BTreeMap::new())
            .unwrap();
        commit(
            &mut store,
            &mut catalog,
            vec![RelationalWrite::CreateTable(named_schema("later"))],
        );
        commit(
            &mut store,
            &mut catalog,
            vec![index("later"), insert("messages", 1_002)],
        );
        assert!(store.relational_row_schema_checkpoint_can_wait());
        // A row in a pending table ends the wait: the overlay cannot bound it.
        commit(&mut store, &mut catalog, vec![insert("fresh", 1)]);
        assert!(store.relational_row_schema_checkpoint_required());
        assert!(!store.relational_row_schema_checkpoint_can_wait());

        // The checkpoint publishes every deferred schema, keeps the untouched
        // tables' pages and holds every insert made while it waited.
        store.checkpoint(&catalog).unwrap();
        assert!(!store.relational_row_schema_checkpoint_required());
        assert!(!store.relational_row_schema_checkpoint_can_wait());
        let second = bound_row_root(&store, &path);
        assert_eq!(table_pages(&second, "documents"), documents);
        assert_eq!(table_pages(&second, "notes"), notes);
        assert_ne!(table_pages(&second, "messages"), messages);
        assert_eq!(second.table_root("messages").unwrap().row_count, 303);
        assert_eq!(second.table_root("fresh").unwrap().row_count, 1);
        assert_eq!(second.table_root("later").unwrap().row_count, 0);
        drop(second);

        // An index on a non-empty table does not wait.
        commit(&mut store, &mut catalog, vec![index("notes")]);
        assert!(store.relational_row_schema_checkpoint_required());
        assert!(!store.relational_row_schema_checkpoint_can_wait());
        store.checkpoint(&catalog).unwrap();

        // A whole-snapshot replacement drops a waiting rewrite.
        commit(
            &mut store,
            &mut catalog,
            vec![RelationalWrite::CreateTable(named_schema("replaced"))],
        );
        assert!(store.relational_row_schema_checkpoint_can_wait());
        store.invalidate_relational_row_page_recovery(store.commit_epoch, "test replacement");
        assert!(store.relational_row_schema_checkpoint_required());
        assert!(!store.relational_row_schema_checkpoint_can_wait());
        store.checkpoint(&catalog).unwrap();
        drop(store);

        let mut catalog = Catalog::default();
        let store = GraphStore::open_with_durability_and_replay_config(
            &path,
            &mut catalog,
            DurabilityPolicy::default(),
            WalReplayConfig::default(),
        )
        .unwrap();
        assert_eq!(bodies(&store, "documents").len(), 300);
        let messages = bodies(&store, "messages");
        assert_eq!(messages.len(), 303);
        assert!([1_000, 1_001, 1_002].iter().all(|id| messages.contains(id)));
        assert_eq!(bodies(&store, "fresh"), vec![1]);
        assert!(bodies(&store, "later").is_empty());
        for (table, indexes) in [("fresh", 1), ("later", 1), ("notes", 1)] {
            assert_eq!(
                store
                    .relational_state()
                    .table_schema(table)
                    .unwrap()
                    .indexes
                    .len(),
                indexes,
                "{table}"
            );
        }
        drop(store);
        std::fs::remove_dir_all(path).unwrap();
    }

    #[test]
    fn checkpoint_planning_enforces_one_global_dirty_page_budget() {
        let path = unique_test_dir("global-dirty-budget");
        let replay = WalReplayConfig::default();
        let mut catalog = Catalog::default();
        let mut store = GraphStore::open_with_durability_and_replay_config(
            &path,
            &mut catalog,
            DurabilityPolicy::default(),
            replay,
        )
        .unwrap();
        store
            .commit_relational_transaction(
                &mut catalog,
                RelationalTransaction {
                    writes: vec![
                        RelationalWrite::CreateTable(named_schema("documents")),
                        RelationalWrite::CreateTable(named_schema("messages")),
                        RelationalWrite::Insert {
                            table: "documents".to_string(),
                            rows: vec![row(1, "document")],
                            mode: RelationalInsertMode::Error,
                        },
                        RelationalWrite::Insert {
                            table: "messages".to_string(),
                            rows: vec![row(1, "message")],
                            mode: RelationalInsertMode::Error,
                        },
                    ],
                },
            )
            .unwrap();
        store.checkpoint(&catalog).unwrap();
        let base = RelationalRowPageRootReader::open_generation(
            &path,
            1,
            RelationalRowPagePublicationConfig::default(),
        )
        .unwrap();
        store
            .commit_relational_transaction(
                &mut catalog,
                RelationalTransaction {
                    writes: vec![
                        RelationalWrite::Insert {
                            table: "documents".to_string(),
                            rows: vec![row(1, "new-document")],
                            mode: RelationalInsertMode::Replace,
                        },
                        RelationalWrite::Insert {
                            table: "messages".to_string(),
                            rows: vec![row(1, "new-message")],
                            mode: RelationalInsertMode::Replace,
                        },
                    ],
                },
            )
            .unwrap();
        let mut config = RelationalRowPagePublicationConfig::default();
        config.max_dirty_pages = NonZeroUsize::new(1).unwrap();
        config.max_dirty_bytes =
            NonZeroU64::new(config.page_limits.max_page_bytes.get() as u64).unwrap();
        let error = store
            .plan_relational_row_page_checkpoint(
                Some(base),
                2,
                2,
                config,
                &crate::background::CheckpointWorkContext::default(),
            )
            .err()
            .expect("two changed tables must exceed one global dirty page");
        assert!(error
            .to_string()
            .contains("exhausted its 1 dirty-page limit"));

        std::fs::remove_dir_all(path).unwrap();
    }

    #[test]
    fn unbound_row_candidate_does_not_replace_canonical_recovery() {
        let path = unique_test_dir("stale");
        let replay = WalReplayConfig::default();
        let mut catalog = Catalog::default();
        let mut store = GraphStore::open_with_durability_and_replay_config(
            &path,
            &mut catalog,
            DurabilityPolicy::default(),
            replay,
        )
        .unwrap();
        store
            .commit_relational_transaction(
                &mut catalog,
                RelationalTransaction {
                    writes: vec![RelationalWrite::CreateTable(schema())],
                },
            )
            .unwrap();
        store.checkpoint(&catalog).unwrap();
        store
            .commit_relational_transaction(
                &mut catalog,
                RelationalTransaction {
                    writes: vec![RelationalWrite::Insert {
                        table: "documents".to_string(),
                        rows: vec![row(1, "one")],
                        mode: RelationalInsertMode::Error,
                    }],
                },
            )
            .unwrap();
        store.checkpoint(&catalog).unwrap();
        RelationalRowPagePublisher::new(RelationalRowPagePublicationConfig::default())
            .persist_generation(
                hawdb_storage::relational::RelationalRowPageGenerationRequest {
                    directory: &path,
                    generation: 3,
                    source_commit_epoch: 2,
                    base: None,
                    expected_previous_generation: Some(2),
                    overflow_root: None,
                },
                Vec::new(),
            )
            .unwrap();
        drop(store);

        let mut reopened_catalog = Catalog::default();
        let reopened = GraphStore::open_with_durability_and_replay_config(
            &path,
            &mut reopened_catalog,
            DurabilityPolicy::default(),
            replay,
        )
        .unwrap();
        assert!(matches!(
            reopened.relational_row_page_recovery_status(),
            RelationalRowPageRecoveryStatus::CheckpointReady {
                generation: 2,
                source_commit_epoch: 2,
                root_pages: 1,
            }
        ));
        assert_eq!(reopened.relational_state.row_count("documents"), 1);
        assert!(reopened.relational_row_pages.read_view.is_some());

        std::fs::remove_dir_all(path).unwrap();
    }

    #[test]
    fn corrupt_bound_row_root_fails_database_open() {
        let path = unique_test_dir("corrupt");
        let replay = WalReplayConfig::default();
        let mut catalog = Catalog::default();
        let mut store = GraphStore::open_with_durability_and_replay_config(
            &path,
            &mut catalog,
            DurabilityPolicy::default(),
            replay,
        )
        .unwrap();
        store
            .commit_relational_transaction(
                &mut catalog,
                RelationalTransaction {
                    writes: vec![
                        RelationalWrite::CreateTable(schema()),
                        RelationalWrite::Insert {
                            table: "documents".to_string(),
                            rows: vec![row(1, "one")],
                            mode: RelationalInsertMode::Error,
                        },
                    ],
                },
            )
            .unwrap();
        store.checkpoint(&catalog).unwrap();
        drop(store);

        let manifest = path.join(relational_row_page_manifest_generation_file(1));
        let mut encoded = std::fs::read(&manifest).unwrap();
        *encoded.last_mut().unwrap() ^= 1;
        std::fs::write(manifest, encoded).unwrap();

        let mut reopened_catalog = Catalog::default();
        let error = GraphStore::open_with_durability_and_replay_config(
            &path,
            &mut reopened_catalog,
            DurabilityPolicy::default(),
            replay,
        )
        .unwrap_err();
        assert!(error
            .to_string()
            .contains("row-page generation manifest does not match its canonical binding"));

        std::fs::remove_dir_all(path).unwrap();
    }

    #[test]
    fn reclaim_preserves_overflow_extents_referenced_by_retained_roots() {
        let path = unique_test_dir("overflow-reclaim-closure");
        let backup = unique_test_dir("overflow-backup-closure");
        let restored = unique_test_dir("overflow-restore-closure");
        let replay = WalReplayConfig::default();
        let body = "x".repeat(8 * 1024);
        let mut catalog = Catalog::default();
        let mut store = GraphStore::open_with_durability_and_replay_config(
            &path,
            &mut catalog,
            DurabilityPolicy::default(),
            replay,
        )
        .unwrap();
        store
            .commit_relational_transaction(
                &mut catalog,
                RelationalTransaction {
                    writes: vec![
                        RelationalWrite::CreateTable(schema()),
                        RelationalWrite::Insert {
                            table: "documents".to_string(),
                            rows: vec![row(1, &body)],
                            mode: RelationalInsertMode::Error,
                        },
                    ],
                },
            )
            .unwrap();
        store.checkpoint(&catalog).unwrap();
        for generation in 2..=3 {
            store
                .create_node(
                    &mut catalog,
                    "CheckpointMarker",
                    BTreeMap::from([("generation".to_string(), crate::Value::Int(generation))]),
                )
                .unwrap();
            store.checkpoint(&catalog).unwrap();
        }

        assert!(!path
            .join(relational_overflow_manifest_generation_file(1))
            .exists());
        assert!(path.join(relational_overflow_extent_file(1)).exists());
        let overflow = store
            .durable
            .as_ref()
            .unwrap()
            .open_bound_relational_overflow()
            .unwrap();
        let mut reference = None;
        overflow
            .visit_descriptors(|descriptor| {
                assert_eq!(descriptor.physical_generation, 1);
                reference = Some(descriptor.reference);
                Ok(())
            })
            .unwrap();
        let hydrated = overflow
            .hydrate(
                &reference.expect("overflow descriptor"),
                &mut RelationalHydrationBudget::default(),
                None,
            )
            .unwrap();
        assert_eq!(hydrated, RelationalValue::Text(body));
        store.backup_to(&catalog, &backup).unwrap();
        assert!(backup.join(relational_overflow_extent_file(1)).exists());
        assert!(backup.join(relational_overflow_extent_file(4)).exists());
        let extent = path.join(relational_overflow_extent_file(1));
        let mut corrupted = std::fs::read(&extent).unwrap();
        *corrupted.last_mut().expect("non-empty overflow extent") ^= 1;
        std::fs::write(extent, corrupted).unwrap();
        let scrub_error = store.scrub_storage().unwrap_err();
        assert!(scrub_error.to_string().contains("checksum mismatch"));
        drop(store);

        crate::store::restore_storage_backup(&backup, &restored).unwrap();
        let mut reopened_catalog = Catalog::default();
        let reopened = GraphStore::open_with_durability_and_replay_config(
            &restored,
            &mut reopened_catalog,
            DurabilityPolicy::default(),
            replay,
        )
        .unwrap();
        assert_eq!(reopened.relational_state.row_count("documents"), 1);

        std::fs::remove_dir_all(path).unwrap();
        std::fs::remove_dir_all(backup).unwrap();
        drop(reopened);
        std::fs::remove_dir_all(restored).unwrap();
    }

    #[test]
    fn sparse_recovery_hydration_admits_returned_metadata_and_preserves_source_on_denial() {
        use crate::background::{
            CheckpointDecodeContext, CheckpointOperationError, CheckpointWorkContext,
            CheckpointWorkError,
        };
        use crate::relational::RelationalReplayAccess;
        use hawdb_qos::{
            IoConcurrencyBudget, RuntimeGovernor, RuntimeGovernorConfig, RuntimeWorkRequest,
        };
        let path = seed_row_root(
            "hydration-metadata-admission",
            WalReplayConfig {
                relational_index_mode: RelationalIndexMode::Shadow,
                ..Default::default()
            },
        );
        let mut catalog = Catalog::default();
        let mut store = GraphStore::open_with_durability_and_replay_config(
            &path,
            &mut catalog,
            DurabilityPolicy::default(),
            WalReplayConfig {
                residency_mode: StorageResidencyMode::OutOfCore,
                relational_index_mode: RelationalIndexMode::Authoritative,
                ..Default::default()
            },
        )
        .unwrap();
        store.mount_relational_row_pages_for_recovery().unwrap();
        let access =
            RelationalReplayAccessSet::from_decoded_entries(vec![RelationalReplayAccess {
                table: "documents".into(),
                primary_key: key(1),
            }])
            .unwrap();
        let identity = store.checkpoint_source_identity();
        for (bytes, succeeds) in [(64, false), (16 * 1024 * 1024, true)] {
            let governor = RuntimeGovernor::detect(
                RuntimeGovernorConfig {
                    memory_budget_bytes: Some(bytes),
                    ..RuntimeGovernorConfig::shared_host()
                },
                IoConcurrencyBudget::new(2, 1),
            );
            governor.pin_resources();
            let permit = governor
                .try_admit(RuntimeWorkRequest::background_maintenance(bytes).with_io_wave_slots(1))
                .unwrap();
            let work =
                CheckpointWorkContext::new(permit.bind_task_context(RuntimeTaskContext::default()));
            let observer = crate::test_allocator::AllocationObservation::start();
            let result = work.classify(|scoped| {
                let context = CheckpointDecodeContext {
                    work: scoped.clone(),
                    memory: Default::default(),
                };
                let rows = store.hydrate_sparse_relational_recovery_access_with_work_context(
                    &access,
                    RelationalRowChangeCaptureLimits::default(),
                    Some(&context),
                )?;
                Ok::<_, RelationalError>((rows, context.memory.into_inner()))
            });
            let large_allocations = observer.finish();
            if succeeds {
                let (rows, memory) = result.unwrap();
                assert_eq!(rows.len(), 1);
                assert_eq!(rows[0].table, "documents");
                assert_eq!(rows[0].primary_key, key(1));
                assert_eq!(rows[0].row.as_ref(), Some(&row(1, "one")));
                drop(rows);
                drop(memory);
            } else {
                assert!(
                    matches!(
                        result,
                        Err(CheckpointOperationError::Work(CheckpointWorkError::Memory(
                            _
                        )))
                    ),
                    "{result:?}"
                );
                assert_eq!(large_allocations, 0);
            }
            assert_eq!(store.checkpoint_source_identity(), identity);
            drop(work);
            drop(permit);
            assert_eq!(governor.snapshot().admitted_memory_bytes, 0);
        }
        drop(store);
        std::fs::remove_dir_all(path).unwrap();
    }

    #[test]
    fn controlled_sparse_replay_retains_metadata_leases_until_store_drop() {
        use crate::background::CheckpointWorkContext;
        use crate::relational::RelationalReplayAccess;
        use hawdb_qos::{
            IoConcurrencyBudget, RuntimeGovernor, RuntimeGovernorConfig, RuntimeWorkRequest,
        };
        let path = seed_row_root(
            "controlled-sparse-retained-metadata",
            WalReplayConfig {
                relational_index_mode: RelationalIndexMode::Shadow,
                ..Default::default()
            },
        );
        let mut catalog = Catalog::default();
        let mut store = GraphStore::open_with_durability_and_replay_config(
            &path,
            &mut catalog,
            DurabilityPolicy::default(),
            WalReplayConfig {
                residency_mode: StorageResidencyMode::OutOfCore,
                relational_index_mode: RelationalIndexMode::Authoritative,
                ..Default::default()
            },
        )
        .unwrap();
        store.mount_relational_row_pages_for_recovery().unwrap();
        store.mount_relational_index_shadow_for_recovery();
        let governor = RuntimeGovernor::detect(
            RuntimeGovernorConfig {
                memory_budget_bytes: Some(16 * 1024 * 1024),
                ..RuntimeGovernorConfig::shared_host()
            },
            IoConcurrencyBudget::new(2, 1),
        );
        governor.pin_resources();
        let permit = governor
            .try_admit(
                RuntimeWorkRequest::background_maintenance(16 * 1024 * 1024).with_io_wave_slots(1),
            )
            .unwrap();
        let work =
            CheckpointWorkContext::new(permit.bind_task_context(RuntimeTaskContext::default()));
        let access = || {
            RelationalReplayAccessSet::from_decoded_entries(vec![RelationalReplayAccess {
                table: "documents".into(),
                primary_key: key(2),
            }])
            .unwrap()
        };
        let epoch = store.commit_epoch() + 1;
        store
            .stage_recovered_relational_transaction(
                RelationalTransaction {
                    writes: vec![RelationalWrite::Insert {
                        table: "documents".into(),
                        rows: vec![row(2, "two")],
                        mode: RelationalInsertMode::Error,
                    }],
                },
                Some(access()),
                epoch,
                Some(&work),
            )
            .unwrap();
        assert_eq!(store.relational_state.row_count("documents"), 2);
        store
            .stage_recovered_relational_transaction(
                RelationalTransaction {
                    writes: vec![RelationalWrite::DeleteByPrimaryKey {
                        table: "documents".into(),
                        keys: vec![key(2)],
                    }],
                },
                Some(access()),
                epoch + 1,
                Some(&work),
            )
            .unwrap();
        assert_eq!(store.relational_state.row_count("documents"), 1);
        assert!(matches!(
            store
                .relational_row_pages
                .recovery_builder
                .as_ref()
                .unwrap()
                .lookup_staged("documents", &key(2))
                .unwrap()
                .0,
            Some(RelationalRowPageRecoveredValue::Deleted)
        ));
        let available = || match work.task_context().reserve_working_memory(16 * 1024 * 1024) {
            Err(hawdb_core::RuntimeMemoryError::ReservationExceeded {
                available_bytes, ..
            }) => available_bytes,
            other => panic!("probe must expose available working memory: {other:?}"),
        };
        assert!(
            available() < 16 * 1024 * 1024,
            "retained metadata must remain charged after preparation returns"
        );
        drop(store);
        assert_eq!(
            available(),
            16 * 1024 * 1024,
            "store drop releases every retained metadata lease"
        );
        drop(work);
        drop(permit);
        assert_eq!(governor.snapshot().admitted_memory_bytes, 0);
        std::fs::remove_dir_all(path).unwrap();
    }

    #[test]
    fn sparse_recovery_key_clone_denies_large_backing_before_copy() {
        use crate::background::{
            CheckpointDecodeContext, CheckpointOperationError, CheckpointWorkContext,
            CheckpointWorkError,
        };
        use hawdb_qos::{
            IoConcurrencyBudget, RuntimeGovernor, RuntimeGovernorConfig, RuntimeWorkRequest,
        };
        let source =
            crate::relational::RelationalKey(vec![RelationalValue::Text("x".repeat(128 * 1024))]);
        let governor = RuntimeGovernor::detect(
            RuntimeGovernorConfig {
                memory_budget_bytes: Some(4096),
                ..RuntimeGovernorConfig::shared_host()
            },
            IoConcurrencyBudget::new(2, 1),
        );
        governor.pin_resources();
        let permit = governor
            .try_admit(RuntimeWorkRequest::background_maintenance(4096))
            .unwrap();
        let work =
            CheckpointWorkContext::new(permit.bind_task_context(RuntimeTaskContext::default()));
        let observer = crate::test_allocator::AllocationObservation::start();
        let result = work.classify(|scoped| {
            let context = CheckpointDecodeContext {
                work: scoped.clone(),
                memory: Default::default(),
            };
            let key = clone_sparse_recovery_key_with_work_context(&source, &context)?;
            Ok::<_, RelationalError>((key, context.memory.into_inner()))
        });
        assert_eq!(observer.finish(), 0);
        assert!(
            matches!(
                result,
                Err(CheckpointOperationError::Work(CheckpointWorkError::Memory(
                    _
                )))
            ),
            "{result:?}"
        );
        drop(work);
        drop(permit);
        assert_eq!(governor.snapshot().admitted_memory_bytes, 0);
    }

    #[test]
    fn recovered_relational_installation_returns_record_flush_admission_failure() {
        use crate::background::{
            CheckpointOperationError, CheckpointWorkContext, CheckpointWorkError,
        };
        use hawdb_qos::{
            IoConcurrencyBudget, RuntimeGovernor, RuntimeGovernorConfig, RuntimeTaskContext,
            RuntimeWorkRequest,
        };
        let replay = WalReplayConfig::default();
        let path = seed_row_root("installation-flush-admission", replay);
        let mut catalog = Catalog::default();
        let mut store = GraphStore::open_with_durability_and_replay_config(
            &path,
            &mut catalog,
            DurabilityPolicy::default(),
            replay,
        )
        .unwrap();
        store.relational_row_pages.delta_config.max_dirty_entries = NonZeroUsize::MIN;
        store.mount_relational_row_pages_for_recovery().unwrap();
        let transaction = |id| RelationalTransaction {
            writes: vec![RelationalWrite::Insert {
                table: "documents".into(),
                rows: vec![row(id, "inserted")],
                mode: RelationalInsertMode::Error,
            }],
        };
        let first_epoch = store.commit_epoch() + 1;
        store
            .stage_recovered_relational_transaction(transaction(2), None, first_epoch, None)
            .unwrap();
        let governor = RuntimeGovernor::detect(
            RuntimeGovernorConfig {
                memory_budget_bytes: Some(64),
                ..RuntimeGovernorConfig::shared_host()
            },
            IoConcurrencyBudget::new(2, 1),
        );
        governor.pin_resources();
        let permit = governor
            .try_admit(RuntimeWorkRequest::background_maintenance(64))
            .unwrap();
        let work =
            CheckpointWorkContext::new(permit.bind_task_context(RuntimeTaskContext::default()));
        // Controlled preparation must fail atomically before installation on
        // this quota. Verify that boundary before targeting the flush itself.
        let denied = work.classify(|scoped| {
            store.stage_recovered_relational_transaction(
                transaction(3),
                None,
                first_epoch + 1,
                Some(scoped),
            )
        });
        assert!(matches!(
            denied,
            Err(CheckpointOperationError::Work(CheckpointWorkError::Memory(
                _
            )))
        ));
        assert_eq!(store.relational_state.row_count("documents"), 2);
        assert!(store.relational_row_pages.recovery_builder.is_some());
        // Prepare outside the constrained installation scope so the same
        // 64-byte quota reaches the record flush rather than staging metadata.
        let prepared = store
            .prepare_recovered_relational_transaction(transaction(3), None)
            .unwrap();
        let result = work.classify(|scoped| {
            store.install_recovered_relational_transaction(prepared, first_epoch + 1, Some(scoped))
        });
        assert!(
            matches!(
                result,
                Err(CheckpointOperationError::Work(CheckpointWorkError::Memory(
                    _
                )))
            ),
            "{result:?}"
        );
        // Installation has begun. The caller must discard this private runtime,
        // rather than treating its missing row delta as a successful replay.
        assert_eq!(store.relational_state.row_count("documents"), 3);
        assert!(store.relational_row_pages.recovery_builder.is_none());
        drop(store);
        drop(work);
        drop(permit);
        assert_eq!(governor.snapshot().admitted_memory_bytes, 0);
        std::fs::remove_dir_all(path).unwrap();
    }

    fn seed_row_root(name: &str, replay: WalReplayConfig) -> std::path::PathBuf {
        let path = unique_test_dir(name);
        let mut catalog = Catalog::default();
        let mut store = GraphStore::open_with_durability_and_replay_config(
            &path,
            &mut catalog,
            DurabilityPolicy::default(),
            replay,
        )
        .unwrap();
        store
            .commit_relational_transaction(
                &mut catalog,
                RelationalTransaction {
                    writes: vec![
                        RelationalWrite::CreateTable(schema()),
                        RelationalWrite::Insert {
                            table: "documents".to_string(),
                            rows: vec![row(1, "one")],
                            mode: RelationalInsertMode::Error,
                        },
                    ],
                },
            )
            .unwrap();
        store.checkpoint(&catalog).unwrap();
        drop(store);
        path
    }

    fn seed_row_root_with_wal_insert(name: &str, replay: WalReplayConfig) -> std::path::PathBuf {
        let path = seed_row_root(name, replay);
        let mut catalog = Catalog::default();
        let mut store = GraphStore::open_with_durability_and_replay_config(
            &path,
            &mut catalog,
            DurabilityPolicy::default(),
            replay,
        )
        .unwrap();
        store
            .commit_relational_transaction(
                &mut catalog,
                RelationalTransaction {
                    writes: vec![RelationalWrite::Insert {
                        table: "documents".to_string(),
                        rows: vec![row(2, "two")],
                        mode: RelationalInsertMode::Error,
                    }],
                },
            )
            .unwrap();
        drop(store);
        path
    }

    fn physical_generations(reader: &RelationalRowPageRootReader) -> Vec<u64> {
        let mut generations = Vec::new();
        reader
            .visit_table_pages("documents", |descriptor| {
                generations.push(descriptor.physical_generation);
                Ok(())
            })
            .unwrap();
        generations
    }

    fn schema() -> RelationalTableSchema {
        named_schema("documents")
    }

    fn named_schema(name: &str) -> RelationalTableSchema {
        RelationalTableSchema {
            materialized_view: None,
            name: name.to_string(),
            columns: vec![
                RelationalColumnSchema {
                    name: "id".to_string(),
                    scalar_type: RelationalScalarType::BigInt,
                    nullable: false,
                    default: None,
                },
                RelationalColumnSchema {
                    name: "body".to_string(),
                    scalar_type: RelationalScalarType::Text,
                    nullable: false,
                    default: None,
                },
            ],
            primary_key: vec!["id".to_string()],
            unique_constraints: Vec::new(),
            foreign_keys: Vec::new(),
            indexes: Vec::new(),
        }
    }

    fn upsert_schema() -> RelationalTableSchema {
        RelationalTableSchema {
            materialized_view: None,
            name: "accounts".to_string(),
            columns: vec![
                RelationalColumnSchema {
                    name: "id".to_string(),
                    scalar_type: RelationalScalarType::BigInt,
                    nullable: false,
                    default: None,
                },
                RelationalColumnSchema {
                    name: "handle".to_string(),
                    scalar_type: RelationalScalarType::Text,
                    nullable: false,
                    default: None,
                },
                RelationalColumnSchema {
                    name: "payload".to_string(),
                    scalar_type: RelationalScalarType::Text,
                    nullable: false,
                    default: None,
                },
            ],
            primary_key: vec!["id".to_string()],
            unique_constraints: vec![vec!["handle".to_string()]],
            foreign_keys: Vec::new(),
            indexes: Vec::new(),
        }
    }

    fn row(id: i64, body: &str) -> RelationalRow {
        RelationalRow::new(vec![
            RelationalValue::BigInt(id),
            RelationalValue::Text(body.to_string()),
        ])
    }

    fn upsert_row(id: i64, handle: &str, payload: &str) -> RelationalRow {
        RelationalRow::new(vec![
            RelationalValue::BigInt(id),
            RelationalValue::Text(handle.to_string()),
            RelationalValue::Text(payload.to_string()),
        ])
    }

    fn key(id: i64) -> RelationalKey {
        RelationalKey(vec![RelationalValue::BigInt(id)])
    }

    /// Keeps the 256-row page split these layout tests were written for
    /// (no byte target below the page limit): format v2 otherwise packs
    /// their narrow rows by size.
    struct LegacyRowCap(std::path::PathBuf);

    impl LegacyRowCap {
        fn new(path: &std::path::Path) -> Self {
            let mut config = RelationalRowPagePublicationConfig::default();
            config.page_limits.max_rows = NonZeroUsize::new(256).unwrap();
            config.target_page_bytes = config.page_limits.max_page_bytes;
            super::set_relational_row_publication_config_override_for_test(path, Some(config));
            Self(path.to_path_buf())
        }
    }

    impl Drop for LegacyRowCap {
        fn drop(&mut self) {
            super::set_relational_row_publication_config_override_for_test(&self.0, None);
        }
    }

    fn unique_test_dir(label: &str) -> std::path::PathBuf {
        let nonce = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        std::env::temp_dir().join(format!(
            "hawdb-store-relational-row-recovery-{label}-{}-{nonce}",
            std::process::id()
        ))
    }

    /// The governor decides a checkpoint row refusal's retryability (#2081):
    /// within its capacity (and under pressure) a retry can pass; above it,
    /// or against a static reservation ceiling, it never can.
    #[test]
    fn checkpoint_memory_refusal_carries_the_governor_retryability() {
        use crate::background::CheckpointWorkError;
        use hawdb_core::RuntimeMemoryError;
        for (error, retryable) in [
            (
                RuntimeMemoryError::AdmissionDenied {
                    requested_bytes: 8,
                    available_bytes: 4,
                    retryable: true,
                },
                true,
            ),
            (
                RuntimeMemoryError::AdmissionDenied {
                    requested_bytes: 8,
                    available_bytes: 4,
                    retryable: false,
                },
                false,
            ),
            (
                RuntimeMemoryError::ReservationExceeded {
                    requested_bytes: 8,
                    available_bytes: 4,
                },
                false,
            ),
            (RuntimeMemoryError::Pressure, true),
        ] {
            let refusal = super::checkpoint_memory_refusal(
                &CheckpointWorkError::Memory(error),
                "relational row checkpoint capture",
            );
            assert_eq!(refusal.code(), "resource_budget_exceeded", "{error:?}");
            assert_eq!(refusal.is_retryable(), retryable, "{error:?}");
        }
    }
}
