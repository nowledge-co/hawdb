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

//! Relational index-page publication and generation-pinned read views.
//!
//! `Shadow` and `DemandPaged` keep the files derived, so canonical checkpoint
//! success does not depend on them. The explicit `Authoritative` mode promotes
//! the complete generation binding and its recovery/live view into a required
//! open, constraint, and SQL dependency. Every mode uses the same immutable,
//! generation/epoch-fenced reader.

#[path = "relational_index_shadow/authoritative.rs"]
mod authoritative;
#[path = "relational_index_shadow/constraint_qualification.rs"]
mod constraint_qualification;
#[path = "relational_index_shadow/transaction.rs"]
mod transaction;

pub use constraint_qualification::{
    RelationalConstraintQualificationProbeReport, RelationalConstraintQualificationReport,
    RelationalConstraintQualificationUse, RELATIONAL_CONSTRAINT_QUALIFICATION_PROTOCOL,
};
pub use hawdb_storage::relational::{
    RelationalIndexShadowCheckpointReport, RelationalIndexShadowCheckpointStatus,
    RelationalIndexShadowRecoveryStatus,
};
use hawdb_storage::relational_index_view::{
    map_index_row_snapshot_error, CanonicalRelationalIndexRowSource,
};
#[doc(hidden)]
pub use hawdb_storage::relational_index_view::{
    RelationalIndexProbeStatistics, RelationalIndexReadView, RelationalTransactionIndexView,
};
pub use hawdb_storage::relational_index_view::{
    RelationalIndexReadViewBackendReport, RelationalIndexReadViewReport,
};

use super::{GraphStore, HawDBError};
use hawdb_integrity::IntegrityHasher;
#[cfg(test)]
use hawdb_storage::{
    config::RelationalIndexMode, relational::relational_index_shadow_artifact_file,
};
use hawdb_storage::{
    config::StorageResidencyMode,
    relational::{
        relational_index_shadow_manifest_generation_file, RelationalCheckpointIndexLoad,
        RelationalIndexChangeCapture, RelationalIndexChangeCaptureLimits, RelationalIndexRangeScan,
        RelationalIndexReadLimits, RelationalIndexRecoveryBuilder, RelationalIndexRecoveryConfig,
        RelationalIndexRecoveryReader, RelationalIndexRecoveryReport, RelationalIndexRole,
        RelationalIndexShadowBuildReport, RelationalIndexShadowConfig, RelationalIndexShadowError,
        RelationalIndexShadowReader, RelationalIndexShadowWriter, RelationalKey,
        RelationalOverflowPublicationConfig, RelationalOverflowRootReader, RelationalRecoveryFence,
        RelationalRecoverySourceIdentity, RelationalReplayAccessSet, RelationalRowChangeCapture,
        RelationalRowPagePublicationConfig, RelationalRowPageReadView, RelationalRowPageRootReader,
        RelationalRowPageSnapshotReader, RelationalScalarType, RelationalSparseRecoveryStage,
        RelationalState, RelationalTableSchema, RelationalTransaction, RelationalValue,
        RELATIONAL_PRIMARY_INDEX_NAME,
    },
};
use std::{collections::BTreeSet, sync::Arc};

/// A recovered transaction whose schema, rows, and delta captures have been
/// validated without changing the store. Dropping it leaves recovery unchanged.
pub(super) struct PreparedRelationalRecoveryTransaction {
    next: RelationalState,
    index_capture: Option<RelationalIndexChangeCapture>,
    row_capture: Option<RelationalRowChangeCapture>,
    memory: crate::background::CheckpointAllocationOwner,
}

// Sparse hydration is scratch for the captures, not resident canonical data.
// Drop any unconsumed capture before releasing its hydration inventory.
struct RecoveredRelationalCaptures {
    index: Option<RelationalIndexChangeCapture>,
    row: Option<RelationalRowChangeCapture>,
    _hydration: crate::background::CheckpointAllocationOwner,
}

pub use hawdb_storage::relational_index_view::{
    RelationalIndexQualificationProbe, RelationalIndexQualificationProbeKind,
    RelationalIndexQualificationProbeReport, RelationalIndexViewQualificationOptions,
    RelationalIndexViewQualificationReport, RELATIONAL_INDEX_VIEW_QUALIFICATION_PROTOCOL,
};

fn qualification_probe_error(
    ordinal: usize,
    table: &str,
    index: &str,
    error: RelationalIndexShadowError,
) -> HawDBError {
    let context = format!(
        "relational index qualification probe {ordinal} on {table}.{index} failed: {error}"
    );
    match error {
        RelationalIndexShadowError::UnsupportedFormat(error) => {
            HawDBError::UnsupportedStorageFormat(error)
        }
        RelationalIndexShadowError::FileDescriptors(error) => HawDBError::FileDescriptors(error),
        RelationalIndexShadowError::Stopped(reason) => HawDBError::RuntimeTaskStopped(reason),
        RelationalIndexShadowError::Corrupt(_) => HawDBError::StorageIntegrity(context),
        RelationalIndexShadowError::Admission(_)
        | RelationalIndexShadowError::Durability(_)
        | RelationalIndexShadowError::MissingIndex { .. }
        | RelationalIndexShadowError::StaleGeneration { .. } => HawDBError::Storage(context),
    }
}

fn hash_bounded_bytes(hasher: &mut IntegrityHasher, bytes: &[u8]) {
    hasher.update(&(bytes.len() as u64).to_le_bytes());
    hasher.update(bytes);
}

fn relational_index_key(
    schema: &RelationalTableSchema,
    values: &[RelationalValue],
    columns: &[String],
) -> RelationalKey {
    RelationalKey(
        columns
            .iter()
            .map(|column| {
                let position = schema
                    .column_position(column)
                    .expect("validated relational index column");
                values[position].clone()
            })
            .collect(),
    )
}

fn push_qualification_probe(
    probes: &mut Vec<RelationalIndexQualificationProbe>,
    unique: &mut BTreeSet<RelationalIndexQualificationProbe>,
    probe: RelationalIndexQualificationProbe,
    max_probes: usize,
) -> bool {
    if unique.contains(&probe) {
        return true;
    }
    if probes.len() >= max_probes {
        return false;
    }
    unique.insert(probe.clone());
    probes.push(probe);
    true
}

fn relational_keys_digest(keys: &[RelationalKey]) -> String {
    let mut hasher = IntegrityHasher::new();
    hasher.update(b"hawdb-relational-index-qualification-keys-v1\0");
    hasher.update(&(keys.len() as u64).to_le_bytes());
    for key in keys {
        hasher.update(&(key.0.len() as u64).to_le_bytes());
        for value in &key.0 {
            hash_relational_value(&mut hasher, value);
        }
    }
    hasher.finish().sha256.to_string()
}

fn hash_relational_value(hasher: &mut IntegrityHasher, value: &RelationalValue) {
    match value {
        RelationalValue::Null => hasher.update(&[0]),
        RelationalValue::Boolean(value) => hasher.update(&[1, u8::from(*value)]),
        RelationalValue::Decimal(value) => {
            hasher.update(&[9]);
            hasher.update(&value.to_ordered_bytes());
        }
        RelationalValue::BigInt(value) => {
            hasher.update(&[2]);
            hasher.update(&value.to_le_bytes());
        }
        RelationalValue::DoublePrecision(value) => {
            hasher.update(&[3]);
            hasher.update(&value.to_bits().to_le_bytes());
        }
        RelationalValue::Text(value) => {
            hasher.update(&[4]);
            hash_bounded_bytes(hasher, value.as_bytes());
        }
        RelationalValue::Bytea(value) => {
            hasher.update(&[5]);
            hash_bounded_bytes(hasher, value);
        }
        RelationalValue::Vector(value) => {
            hasher.update(&[8]);
            hash_bounded_bytes(hasher, value.encoded());
        }
        RelationalValue::Uuid(value) => {
            hasher.update(&[7]);
            hasher.update(value.as_bytes());
        }
        RelationalValue::Timestamp(value) => {
            hasher.update(&[10]);
            if let Ok(encoded) = hawdb_core::sql_timestamp::encode_micros(value.get()) {
                hasher.update(encoded.as_bytes());
            } else {
                // Invalid inputs remain distinguishable; publication validates the domain.
                hasher.update(&value.get().to_le_bytes());
            }
        }
        RelationalValue::TimestampTz(value) => {
            hasher.update(&[11]);
            if let Ok(encoded) = hawdb_core::sql_timestamp::encode_micros(value.get()) {
                hasher.update(encoded.as_bytes());
            } else {
                // Invalid inputs remain distinguishable; publication validates the domain.
                hasher.update(&value.get().to_le_bytes());
            }
        }
        RelationalValue::Overflow(reference) => {
            hasher.update(&[6, relational_scalar_type_tag(reference.scalar_type)]);
            hash_bounded_bytes(hasher, reference.digest.as_bytes());
            hasher.update(&reference.compressed_bytes.to_le_bytes());
            hasher.update(&reference.uncompressed_bytes.to_le_bytes());
        }
    }
}

const fn relational_scalar_type_tag(scalar_type: RelationalScalarType) -> u8 {
    match scalar_type {
        RelationalScalarType::Boolean => 0,
        RelationalScalarType::BigInt => 1,
        RelationalScalarType::DoublePrecision => 2,
        RelationalScalarType::Text => 3,
        RelationalScalarType::Bytea => 4,
        RelationalScalarType::Uuid => 5,
        RelationalScalarType::Vector(_) => 6,
        RelationalScalarType::Decimal(_) => 7,
        RelationalScalarType::Timestamp(_) => 8,
        RelationalScalarType::TimestampTz(_) => 9,
    }
}

#[derive(Debug)]
pub(super) struct PreparedRelationalIndexCandidate {
    pub(super) candidate: Option<RelationalIndexShadowBuildReport>,
    pub(super) report: RelationalIndexShadowCheckpointReport,
}

pub(super) use hawdb_storage::relational::{
    RelationalIndexLiveUnavailable, RelationalIndexShadowState,
};
impl GraphStore {
    pub(super) fn relational_checkpoint_index_load(&self) -> RelationalCheckpointIndexLoad {
        if self
            .relational_index_shadow
            .mode
            .requires_authoritative_indexes()
        {
            RelationalCheckpointIndexLoad::OmitMaterializedPostings
        } else {
            RelationalCheckpointIndexLoad::MaterializedPostings
        }
    }

    pub(super) fn prepare_relational_index_candidate(
        &self,
        generation: u64,
        source_commit_epoch: u64,
        work: Option<&crate::background::CheckpointWorkContext>,
    ) -> Option<PreparedRelationalIndexCandidate> {
        if !self
            .relational_index_shadow
            .mode
            .publishes_persistent_indexes()
        {
            return None;
        }
        let result = self.durable.as_ref().map_or_else(
            || {
                Err(RelationalIndexShadowError::Durability(
                    "relational index checkpoint requires a durable store".to_string(),
                ))
            },
            |durable| {
                let mut writer =
                    RelationalIndexShadowWriter::new(RelationalIndexShadowConfig::default());
                if let Some(work) = work {
                    writer = writer.with_work_context(work);
                }
                if self.relational_state.canonical_row_metadata_only() {
                    let overflow = Arc::new(
                        RelationalOverflowRootReader::open_generation(
                            durable.root_path(),
                            generation,
                            RelationalOverflowPublicationConfig::default(),
                        )
                        .map_err(|error| RelationalIndexShadowError::Corrupt(error.to_string()))?,
                    );
                    let rows = Arc::new(
                        RelationalRowPageRootReader::open_generation(
                            durable.root_path(),
                            generation,
                            RelationalRowPagePublicationConfig::default(),
                        )
                        .map_err(|error| RelationalIndexShadowError::Corrupt(error.to_string()))?,
                    );
                    let reader = RelationalRowPageSnapshotReader::new(
                        Arc::new(RelationalRowPageReadView::from_base(rows)),
                        overflow,
                        None,
                        Arc::clone(&durable.segment_cache),
                        durable.store_id(),
                    )
                    .map_err(map_index_row_snapshot_error)?;
                    let source =
                        CanonicalRelationalIndexRowSource::new(reader, &self.relational_state);
                    writer.publish_generation_from_source(
                        durable.root_path(),
                        &self.relational_state,
                        &source,
                        generation,
                        source_commit_epoch,
                    )
                } else {
                    writer.publish_generation(
                        durable.root_path(),
                        &self.relational_state,
                        generation,
                        source_commit_epoch,
                    )
                }
            },
        );
        Some(match result {
            Ok(candidate) => PreparedRelationalIndexCandidate {
                report: RelationalIndexShadowCheckpointReport::published(candidate.clone()),
                candidate: Some(candidate),
            },
            Err(error) => PreparedRelationalIndexCandidate {
                candidate: None,
                report: RelationalIndexShadowCheckpointReport::failed(
                    generation,
                    source_commit_epoch,
                    error.to_string(),
                ),
            },
        })
    }

    pub(super) fn install_prepared_relational_index_candidate(
        &mut self,
        prepared: Option<PreparedRelationalIndexCandidate>,
    ) {
        let Some(prepared) = prepared else {
            return;
        };
        let Some(report) = prepared.candidate else {
            self.relational_index_shadow.generation_artifacts = None;
            self.relational_index_shadow.recovery_builder = None;
            self.relational_index_shadow.recovery_report = None;
            self.relational_index_shadow.read_view = None;
            self.relational_index_shadow.recovery_status =
                RelationalIndexShadowRecoveryStatus::CandidateUnavailable {
                    generation: prepared.report.generation,
                    source_commit_epoch: prepared.report.source_commit_epoch,
                    reason: prepared.report.error.clone().unwrap_or_else(|| {
                        "relational index candidate was not published".to_string()
                    }),
                };
            self.relational_index_shadow.checkpoint_report = Some(prepared.report);
            return;
        };
        self.relational_index_shadow.generation_artifacts = Some(report.generation_artifacts);
        self.relational_index_shadow.expected_previous_generation = Some(report.generation);
        self.relational_index_shadow.recovery_builder = None;
        self.relational_index_shadow.recovery_report = None;
        match self.open_base_relational_index_read_view() {
            Ok(view) => {
                self.relational_index_shadow.read_view = Some(view);
                self.relational_index_shadow.recovery_status =
                    RelationalIndexShadowRecoveryStatus::CheckpointReady {
                        generation: report.generation,
                        source_commit_epoch: report.source_commit_epoch,
                        index_roots: report.index_roots,
                        page_count: report.pages_written,
                    };
                self.relational_index_shadow.checkpoint_report =
                    Some(RelationalIndexShadowCheckpointReport::published(report));
            }
            Err(error) => {
                self.relational_index_shadow.read_view = None;
                self.relational_index_shadow.recovery_status =
                    RelationalIndexShadowRecoveryStatus::InvalidWritable {
                        error: format!(
                            "published relational index candidate could not be pinned: {error}"
                        ),
                    };
                self.relational_index_shadow.checkpoint_report =
                    Some(RelationalIndexShadowCheckpointReport::failed(
                        report.generation,
                        report.source_commit_epoch,
                        error.to_string(),
                    ));
            }
        }
    }

    fn open_base_relational_index_read_view(
        &self,
    ) -> Result<Arc<RelationalIndexReadView>, hawdb_storage::relational::RelationalIndexShadowError>
    {
        let durable = self.durable.as_ref().ok_or_else(|| {
            hawdb_storage::relational::RelationalIndexShadowError::Admission(
                "relational index read view requires a durable store".to_string(),
            )
        })?;
        let generation_artifacts =
            durable
                .relational_index_generation_artifacts
                .ok_or_else(|| {
                    RelationalIndexShadowError::Admission(
                        "canonical manifest does not bind a relational index generation"
                            .to_string(),
                    )
                })?;
        if Some(generation_artifacts) != self.relational_index_shadow.generation_artifacts {
            return Err(RelationalIndexShadowError::Corrupt(
                "relational index read selection does not match the canonical manifest binding"
                    .to_string(),
            ));
        }
        let reader = RelationalIndexShadowReader::open_bound_generation_with_cache(
            durable.root_path(),
            generation_artifacts,
            RelationalIndexShadowConfig::default(),
            Arc::clone(&durable.segment_cache),
            durable.store_id(),
        )?;
        reader.validate_required_roots(&self.relational_state)?;
        Ok(Arc::new(RelationalIndexReadView::from_base(reader)))
    }

    fn open_recovered_relational_index_read_view(
        &self,
        recovered_commit_epoch: u64,
        expected_recovery_source: RelationalRecoverySourceIdentity,
    ) -> Result<Arc<RelationalIndexReadView>, hawdb_storage::relational::RelationalIndexShadowError>
    {
        self.open_recovered_relational_index_view_inner(
            recovered_commit_epoch,
            expected_recovery_source,
            None,
            None,
        )
    }

    fn open_recovered_relational_index_view_inner(
        &self,
        recovered_commit_epoch: u64,
        expected_recovery_source: RelationalRecoverySourceIdentity,
        private_manifest: Option<&std::path::Path>,
        work: Option<&crate::background::CheckpointWorkContext>,
    ) -> Result<Arc<RelationalIndexReadView>, RelationalIndexShadowError> {
        let durable = self.durable.as_ref().ok_or_else(|| {
            hawdb_storage::relational::RelationalIndexShadowError::Admission(
                "relational index read view requires a durable store".to_string(),
            )
        })?;
        let generation_artifacts = self
            .relational_index_shadow
            .generation_artifacts
            .ok_or_else(|| {
                RelationalIndexShadowError::Admission(
                    "canonical manifest does not bind a relational index generation".to_string(),
                )
            })?;
        let recovery_config = self.relational_index_recovery_config();
        let fence = RelationalRecoveryFence::new(recovered_commit_epoch, expected_recovery_source);
        let reader = if let Some(path) = private_manifest {
            let pinned = self
                .relational_index_shadow
                .read_view
                .as_ref()
                .and_then(|view| view.try_pinned_base())
                .filter(|base| base.matches_generation_binding(generation_artifacts));
            let base = match pinned {
                Some(base) => base,
                None => Arc::new(
                    RelationalIndexShadowReader::open_bound_generation_with_work_context(
                        durable.root_path(),
                        generation_artifacts,
                        RelationalIndexShadowConfig::default(),
                        Some(Arc::clone(&durable.segment_cache)),
                        durable.store_id(),
                        work.unwrap_or(&crate::background::CheckpointWorkContext::default()),
                    )?,
                ),
            };
            RelationalIndexRecoveryReader::open_private_prefix_with_pinned_base(
                path,
                base,
                fence,
                recovery_config,
                Arc::clone(&durable.segment_cache),
                durable.store_id(),
                work.unwrap_or(&crate::background::CheckpointWorkContext::default()),
            )?
        } else {
            RelationalIndexRecoveryReader::open_bound_generation_with_cache(
                durable.root_path(),
                generation_artifacts,
                fence,
                RelationalIndexShadowConfig::default(),
                recovery_config,
                Arc::clone(&durable.segment_cache),
                durable.store_id(),
            )?
        };
        reader.validate_required_roots(&self.relational_state)?;
        Ok(Arc::new(RelationalIndexReadView::from_recovered(reader)))
    }

    pub(super) fn finish_private_relational_index_recovery(
        &mut self,
        recovery_source: Option<RelationalRecoverySourceIdentity>,
        work: &crate::background::CheckpointWorkContext,
    ) -> super::Result<Option<crate::relational::PreparedRelationalRecoverySelector>> {
        let Some(builder) = self.relational_index_shadow.recovery_builder.as_mut() else {
            return Ok(None);
        };
        if self.commit_epoch == builder.base_commit_epoch() {
            return Ok(None);
        }
        let recovery_source = recovery_source.ok_or_else(|| {
            HawDBError::StorageIntegrity("private index recovery source is missing".into())
        })?;
        let report = builder
            .seal_private_with_recovery_source(self.commit_epoch, recovery_source, work)
            .map_err(|error| {
                HawDBError::or_stop(&error, || {
                    HawDBError::Storage(format!("private index recovery: {error}"))
                })
            })?;
        let root = self
            .durable
            .as_ref()
            .expect("index recovery requires durability")
            .root_path();
        let immutable = root.join(crate::relational::relational_index_recovery_prefix_file(
            report.base_generation,
            report.delta_generation,
            report.recovered_commit_epoch,
        ));
        let view = self
            .open_recovered_relational_index_view_inner(
                report.recovered_commit_epoch,
                recovery_source,
                Some(&immutable),
                Some(work),
            )
            .map_err(|error| {
                HawDBError::or_stop(&error, || {
                    HawDBError::Storage(format!("pin private index recovery: {error}"))
                })
            })?;
        let selector = crate::relational::PreparedRelationalRecoverySelector::prepare(
            &immutable,
            root.join(crate::relational::RELATIONAL_INDEX_RECOVERY_MANIFEST_FILE),
        )
        .map_err(|error| {
            HawDBError::or_stop(&error, || {
                HawDBError::Storage(format!("prepare private index selector: {error}"))
            })
        })?
        .with_generation_alias(
            immutable.clone(),
            root.join(
                crate::relational::relational_index_recovery_manifest_generation_file(
                    report.base_generation,
                    report.delta_generation,
                ),
            ),
        );
        self.relational_index_shadow.read_view = Some(view);
        self.relational_index_shadow.recovery_status =
            RelationalIndexShadowRecoveryStatus::WalRecovered {
                base_generation: report.base_generation,
                base_commit_epoch: report.base_commit_epoch,
                recovered_commit_epoch: report.recovered_commit_epoch,
                delta_pages: report.delta_pages,
                delta_entries: report.delta_entries,
                peak_dirty_bytes: report.peak_dirty_bytes,
            };
        self.relational_index_shadow.recovery_report = Some(report);
        Ok(Some(selector))
    }

    pub(super) fn relational_index_recovery_config(&self) -> RelationalIndexRecoveryConfig {
        let mut config = RelationalIndexRecoveryConfig::default();
        let live = self.relational_index_shadow.live_limits;
        config.max_dirty_entries = config.max_dirty_entries.max(live.max_entries);
        config.max_dirty_bytes = config.max_dirty_bytes.max(live.max_bytes);
        config
    }

    pub(super) fn relational_index_live_capture_limits(
        &self,
    ) -> Option<RelationalIndexChangeCaptureLimits> {
        self.relational_index_shadow
            .current_read_view(self.commit_epoch)
            .map(|_| self.relational_index_shadow.live_limits)
    }

    pub(super) fn stage_relational_index_live_publication(
        &self,
        next_epoch: u64,
        capture: Option<RelationalIndexChangeCapture>,
    ) -> Option<Result<Arc<RelationalIndexReadView>, RelationalIndexLiveUnavailable>> {
        self.relational_index_shadow
            .stage_live_publication(self.commit_epoch, next_epoch, capture)
    }

    pub(super) fn publish_relational_index_live_view(
        &mut self,
        publication: Option<Result<Arc<RelationalIndexReadView>, RelationalIndexLiveUnavailable>>,
    ) {
        match publication {
            None => {}
            Some(Ok(view)) => {
                let identity = view.identity();
                self.relational_index_shadow.recovery_status =
                    RelationalIndexShadowRecoveryStatus::LiveCurrent {
                        base_generation: identity.base_generation,
                        delta_generation: identity.delta_generation,
                        base_commit_epoch: identity.base_commit_epoch,
                        visible_commit_epoch: identity.visible_commit_epoch,
                        live_batches: view.live_batch_count(),
                        live_entries: view.live_entry_count(),
                        live_bytes: view.live_encoded_bytes(),
                    };
                self.relational_index_shadow.read_view = Some(view);
            }
            Some(Err(unavailable)) => {
                self.relational_index_shadow.read_view = None;
                self.relational_index_shadow.recovery_status =
                    RelationalIndexShadowRecoveryStatus::LiveUnavailable {
                        base_generation: unavailable.identity.base_generation,
                        base_commit_epoch: unavailable.identity.base_commit_epoch,
                        last_visible_commit_epoch: unavailable.identity.visible_commit_epoch,
                        failed_commit_epoch: unavailable.failed_commit_epoch,
                        reason: unavailable.reason,
                    };
            }
        }
    }

    pub(super) fn uses_sparse_read_only_relational_recovery(&self) -> bool {
        self.durable
            .as_ref()
            .is_some_and(|durable| !durable.recovery_artifact_writes_allowed)
            && self.residency_mode == StorageResidencyMode::OutOfCore
            && self
                .relational_index_shadow
                .mode
                .requires_authoritative_indexes()
            && self.relational_state.canonical_row_metadata_only()
    }

    /// Completes one already-durable non-relational commit.
    ///
    /// Callers invoke this only after applying the canonical graph or catalog
    /// mutation. Relational index contents do not change, but their immutable
    /// read view must advance to the same global commit epoch so a later
    /// snapshot cannot combine graph state with a stale relational identity.
    /// It advances the graph change epoch only if the commit's WAL record
    /// changes the graph, exactly as replay of that record does.
    pub(super) fn finish_non_relational_commit(&mut self) {
        let next_commit_epoch = self.commit_epoch + 1;
        let index_publication =
            self.stage_relational_index_live_publication(next_commit_epoch, None);
        let row_publication = self.stage_relational_row_live_publication(next_commit_epoch, None);
        self.commit_epoch = next_commit_epoch;
        if std::mem::take(&mut self.pending_commit_changes_graph) {
            self.graph_change_commit_epoch = next_commit_epoch;
        }
        if std::mem::take(&mut self.pending_commit_changes_graph_data) {
            self.graph_data_change_commit_epoch = next_commit_epoch;
        }
        if std::mem::take(&mut self.pending_commit_changes_property_projection) {
            self.property_projection_change_commit_epoch = next_commit_epoch;
        }
        if std::mem::take(&mut self.pending_commit_changes_adjacency) {
            self.adjacency_change_commit_epoch = next_commit_epoch;
        }
        self.version_index.apply_database_barrier(next_commit_epoch);
        self.publish_relational_index_live_view(index_publication);
        self.publish_relational_row_live_view(row_publication);
    }

    pub(super) fn mount_relational_index_shadow_for_recovery(&mut self) {
        if !self
            .relational_index_shadow
            .mode
            .publishes_persistent_indexes()
        {
            return;
        }
        let Some(durable) = self.durable.as_ref() else {
            return;
        };
        let root = durable.root_path().to_path_buf();
        let checkpoint_generation = durable.checkpoint_epoch;
        let checkpoint_commit_epoch = durable.checkpoint_commit_epoch;
        let read_only = !durable.recovery_artifact_writes_allowed;
        let Some(binding) = durable.relational_index_generation_artifacts else {
            self.relational_index_shadow.generation_artifacts = None;
            if checkpoint_generation == 0
                && self.commit_epoch == 0
                && self.relational_state.is_empty()
            {
                self.relational_index_shadow.read_view =
                    Some(Arc::new(RelationalIndexReadView::empty()));
                self.relational_index_shadow.recovery_status =
                    RelationalIndexShadowRecoveryStatus::CheckpointReady {
                        generation: 0,
                        source_commit_epoch: 0,
                        index_roots: 0,
                        page_count: 0,
                    };
            } else {
                self.relational_index_shadow.recovery_status =
                    RelationalIndexShadowRecoveryStatus::Missing;
            }
            return;
        };
        self.relational_index_shadow.generation_artifacts = Some(binding);
        let manifest_path = root.join(relational_index_shadow_manifest_generation_file(
            binding.generation,
        ));
        if !manifest_path.exists() {
            self.reject_invalid_generation_aligned_index(
                read_only,
                "canonical manifest selects a missing relational index generation manifest"
                    .to_string(),
            );
            return;
        }
        match self.open_base_relational_index_read_view() {
            Ok(view) => {
                let manifest = view.base_manifest();
                self.relational_index_shadow.expected_previous_generation =
                    Some(manifest.generation);
                self.relational_index_shadow.read_view = Some(Arc::clone(&view));
                if manifest.generation == checkpoint_generation
                    && manifest.source_commit_epoch == checkpoint_commit_epoch
                {
                    let recovery_config = self.relational_index_recovery_config();
                    let recovery_builder = (!read_only).then(|| {
                        RelationalIndexRecoveryBuilder::new(
                            &root,
                            manifest.generation,
                            manifest.source_commit_epoch,
                            recovery_config,
                        )
                    });
                    match recovery_builder {
                        Some(Ok(builder)) => {
                            self.relational_index_shadow.recovery_builder = Some(builder);
                        }
                        Some(Err(error)) => {
                            self.relational_index_shadow.recovery_status =
                                RelationalIndexShadowRecoveryStatus::RecoveryUnavailable {
                                    base_generation: manifest.generation,
                                    base_commit_epoch: manifest.source_commit_epoch,
                                    recovered_commit_epoch: self.commit_epoch,
                                    reason: error.to_string(),
                                };
                            return;
                        }
                        None => {}
                    }
                    self.relational_index_shadow.recovery_status =
                        RelationalIndexShadowRecoveryStatus::CheckpointReady {
                            generation: manifest.generation,
                            source_commit_epoch: manifest.source_commit_epoch,
                            index_roots: manifest.roots.len(),
                            page_count: manifest.page_count,
                        };
                } else if manifest.generation <= checkpoint_generation
                    && manifest.source_commit_epoch <= checkpoint_commit_epoch
                {
                    self.relational_index_shadow.read_view = None;
                    self.relational_index_shadow.recovery_status =
                        RelationalIndexShadowRecoveryStatus::Stale {
                            generation: manifest.generation,
                            source_commit_epoch: manifest.source_commit_epoch,
                            checkpoint_generation,
                            checkpoint_commit_epoch,
                        };
                } else {
                    self.relational_index_shadow.read_view = None;
                    let error = format!(
                        "index generation/epoch {}/{} is ahead of checkpoint {checkpoint_generation}/{checkpoint_commit_epoch}",
                        manifest.generation, manifest.source_commit_epoch
                    );
                    self.reject_invalid_generation_aligned_index(read_only, error);
                }
            }
            Err(error) => {
                self.reject_invalid_generation_aligned_index(read_only, error.to_string());
            }
        }
    }

    fn reject_invalid_generation_aligned_index(&mut self, read_only: bool, error: String) {
        self.relational_index_shadow.expected_previous_generation = None;
        self.relational_index_shadow.recovery_builder = None;
        self.relational_index_shadow.read_view = None;
        self.relational_index_shadow.recovery_status = if read_only {
            RelationalIndexShadowRecoveryStatus::InvalidReadOnly { error }
        } else {
            RelationalIndexShadowRecoveryStatus::InvalidWritable { error }
        };
    }

    pub fn relational_index_shadow_checkpoint_report(
        &self,
    ) -> Option<&RelationalIndexShadowCheckpointReport> {
        self.relational_index_shadow.checkpoint_report.as_ref()
    }

    pub fn relational_index_shadow_recovery_status(&self) -> &RelationalIndexShadowRecoveryStatus {
        &self.relational_index_shadow.recovery_status
    }

    pub fn relational_index_recovery_report(&self) -> Option<&RelationalIndexRecoveryReport> {
        self.relational_index_shadow.recovery_report.as_ref()
    }

    #[doc(hidden)]
    pub fn relational_index_probe_statistics(
        &self,
        table: &str,
        index: &str,
        prefix_len: usize,
    ) -> Option<RelationalIndexProbeStatistics> {
        self.relational_index_shadow
            .current_read_view(self.commit_epoch)?
            .fresh_probe_statistics(table, index, prefix_len)
    }

    #[doc(hidden)]
    pub fn relational_index_exact_posting_count(
        &self,
        table: &str,
        index: &str,
        key: &RelationalKey,
        limits: RelationalIndexReadLimits,
    ) -> Option<std::result::Result<(u64, RelationalIndexReadViewReport), RelationalIndexShadowError>>
    {
        match self
            .relational_index_shadow
            .current_read_view(self.commit_epoch)
        {
            Some(view) => view.count_exact_postings(table, index, key, limits),
            None => self
                .relational_index_shadow
                .selected_read_failure()
                .map(Err),
        }
    }

    #[doc(hidden)]
    pub fn relational_index_exact_posting_count_with_context(
        &self,
        table: &str,
        index: &str,
        key: &RelationalKey,
        limits: RelationalIndexReadLimits,
        context: &hawdb_storage::relational_index_view::RelationalIndexReadContext,
    ) -> Option<std::result::Result<(u64, RelationalIndexReadViewReport), RelationalIndexShadowError>>
    {
        match self
            .relational_index_shadow
            .current_read_view(self.commit_epoch)
        {
            Some(view) => context.count_exact_postings(
                hawdb_storage::relational_index_view::RelationalIndexReadTarget::View(view),
                table,
                index,
                key,
                limits,
            ),
            None => self
                .relational_index_shadow
                .selected_read_failure()
                .map(Err),
        }
    }

    #[cfg(test)]
    pub(crate) fn visit_relational_index_read_view_prefix(
        &self,
        table: &str,
        index: &str,
        prefix: &RelationalKey,
        limits: RelationalIndexReadLimits,
        visit: impl FnMut(&RelationalKey) -> bool,
    ) -> Option<std::result::Result<RelationalIndexReadViewReport, RelationalIndexShadowError>>
    {
        match self
            .relational_index_shadow
            .current_read_view(self.commit_epoch)
        {
            Some(view) => Some(view.visit_prefix_postings(table, index, prefix, limits, visit)),
            None => self
                .relational_index_shadow
                .selected_read_failure()
                .map(Err),
        }
    }

    #[doc(hidden)]
    pub fn visit_relational_index_read_view_prefix_entries(
        &self,
        table: &str,
        index: &str,
        prefix: &RelationalKey,
        limits: RelationalIndexReadLimits,
        visit: impl FnMut(&RelationalKey, &RelationalKey) -> bool,
    ) -> Option<std::result::Result<RelationalIndexReadViewReport, RelationalIndexShadowError>>
    {
        match self
            .relational_index_shadow
            .current_read_view(self.commit_epoch)
        {
            Some(view) => Some(view.visit_prefix_entries(table, index, prefix, limits, visit)),
            None => self
                .relational_index_shadow
                .selected_read_failure()
                .map(Err),
        }
    }

    #[doc(hidden)]
    pub fn visit_relational_index_read_view_prefix_entries_many(
        &self,
        table: &str,
        index: &str,
        prefixes: &[RelationalKey],
        limits: RelationalIndexReadLimits,
        visit: impl FnMut(&RelationalKey, &RelationalKey) -> bool,
    ) -> Option<std::result::Result<RelationalIndexReadViewReport, RelationalIndexShadowError>>
    {
        match self
            .relational_index_shadow
            .current_read_view(self.commit_epoch)
        {
            Some(view) => {
                Some(view.visit_prefix_entries_many(table, index, prefixes, limits, visit))
            }
            None => self
                .relational_index_shadow
                .selected_read_failure()
                .map(Err),
        }
    }

    #[doc(hidden)]
    pub fn visit_relational_index_read_view_range_entries(
        &self,
        table: &str,
        index: &str,
        scan: &RelationalIndexRangeScan,
        limits: RelationalIndexReadLimits,
        visit: impl FnMut(&RelationalKey, &RelationalKey) -> bool,
    ) -> Option<std::result::Result<RelationalIndexReadViewReport, RelationalIndexShadowError>>
    {
        match self
            .relational_index_shadow
            .current_read_view(self.commit_epoch)
        {
            Some(view) => Some(view.visit_range_entries(table, index, scan, limits, visit)),
            None => self
                .relational_index_shadow
                .selected_read_failure()
                .map(Err),
        }
    }

    #[doc(hidden)]
    pub fn visit_relational_index_read_view_prefix_entries_with_context(
        &self,
        table: &str,
        index: &str,
        prefix: &RelationalKey,
        limits: RelationalIndexReadLimits,
        visit: impl FnMut(&RelationalKey, &RelationalKey) -> bool,
        context: &hawdb_storage::relational_index_view::RelationalIndexReadContext,
    ) -> Option<std::result::Result<RelationalIndexReadViewReport, RelationalIndexShadowError>>
    {
        match self
            .relational_index_shadow
            .current_read_view(self.commit_epoch)
        {
            Some(view) => Some(context.visit_prefix_entries(
                hawdb_storage::relational_index_view::RelationalIndexReadTarget::View(view),
                table,
                index,
                prefix,
                limits,
                visit,
            )),
            None => self
                .relational_index_shadow
                .selected_read_failure()
                .map(Err),
        }
    }

    #[doc(hidden)]
    pub fn visit_relational_index_read_view_prefix_entries_many_with_context(
        &self,
        table: &str,
        index: &str,
        prefixes: &[RelationalKey],
        limits: RelationalIndexReadLimits,
        visit: impl FnMut(&RelationalKey, &RelationalKey) -> bool,
        context: &hawdb_storage::relational_index_view::RelationalIndexReadContext,
    ) -> Option<std::result::Result<RelationalIndexReadViewReport, RelationalIndexShadowError>>
    {
        match self
            .relational_index_shadow
            .current_read_view(self.commit_epoch)
        {
            Some(view) => Some(context.visit_prefix_entries_many(
                hawdb_storage::relational_index_view::RelationalIndexReadTarget::View(view),
                table,
                index,
                prefixes,
                limits,
                visit,
            )),
            None => self
                .relational_index_shadow
                .selected_read_failure()
                .map(Err),
        }
    }

    #[doc(hidden)]
    pub fn visit_relational_index_read_view_range_entries_with_context(
        &self,
        table: &str,
        index: &str,
        scan: &RelationalIndexRangeScan,
        limits: RelationalIndexReadLimits,
        visit: impl FnMut(&RelationalKey, &RelationalKey) -> bool,
        context: &hawdb_storage::relational_index_view::RelationalIndexReadContext,
    ) -> Option<std::result::Result<RelationalIndexReadViewReport, RelationalIndexShadowError>>
    {
        match self
            .relational_index_shadow
            .current_read_view(self.commit_epoch)
        {
            Some(view) => Some(context.visit_range_entries(
                hawdb_storage::relational_index_view::RelationalIndexReadTarget::View(view),
                table,
                index,
                scan,
                limits,
                visit,
            )),
            None => self
                .relational_index_shadow
                .selected_read_failure()
                .map(Err),
        }
    }

    /// Differentially checks the pinned demand-paged relational index view
    /// against the current materialized oracle without changing SQL routing.
    pub fn qualify_relational_index_read_view(
        &self,
        options: RelationalIndexViewQualificationOptions,
    ) -> crate::Result<RelationalIndexViewQualificationReport> {
        self.relational_state
            .require_materialized_rows("relational index differential qualification")
            .map_err(HawDBError::from_storage_error)?;
        let view = self
            .relational_index_shadow
            .current_read_view(self.commit_epoch)
            .ok_or_else(|| {
                HawDBError::Storage(format!(
                    "relational index read view is unavailable at commit epoch {}",
                    self.commit_epoch
                ))
            })?;
        let tables_discovered = self.relational_state.table_schemas().count();
        let indexes_discovered = self
            .relational_state
            .table_schemas()
            .map(RelationalTableSchema::required_index_definition_count)
            .sum();
        let mut probes = Vec::new();
        let mut unique_probes = BTreeSet::new();
        let mut truncated = tables_discovered > options.max_tables.get();
        let tables_sampled = tables_discovered.min(options.max_tables.get());
        let mut rows_sampled = 0usize;
        'tables: for schema in self
            .relational_state
            .table_schemas()
            .take(options.max_tables.get())
        {
            let definitions = schema.required_index_definitions();
            for (primary_key, row) in self
                .relational_state
                .rows(&schema.name)
                .take(options.max_rows_per_table.get())
            {
                rows_sampled = rows_sampled.checked_add(1).ok_or_else(|| {
                    HawDBError::Storage(
                        "relational index qualification row sample counter overflow".to_string(),
                    )
                })?;
                for definition in &definitions {
                    let key = if definition.role == RelationalIndexRole::Primary {
                        primary_key.clone()
                    } else {
                        relational_index_key(schema, row.values(), &definition.columns)
                    };
                    if !push_qualification_probe(
                        &mut probes,
                        &mut unique_probes,
                        RelationalIndexQualificationProbe {
                            table: schema.name.clone(),
                            index: definition.name.clone(),
                            kind: RelationalIndexQualificationProbeKind::Exact,
                            key: key.clone(),
                        },
                        options.max_probes.get(),
                    ) {
                        truncated = true;
                        break 'tables;
                    }
                    if definition.role != RelationalIndexRole::Primary
                        && definition.columns.len() > 1
                    {
                        for prefix_len in 1..definition.columns.len() {
                            if !push_qualification_probe(
                                &mut probes,
                                &mut unique_probes,
                                RelationalIndexQualificationProbe {
                                    table: schema.name.clone(),
                                    index: definition.name.clone(),
                                    kind: RelationalIndexQualificationProbeKind::LeadingPrefix,
                                    key: RelationalKey(key.0[..prefix_len].to_vec()),
                                },
                                options.max_probes.get(),
                            ) {
                                truncated = true;
                                break 'tables;
                            }
                        }
                    }
                }
            }
        }
        let indexes_probed = probes
            .iter()
            .map(|probe| (probe.table.as_str(), probe.index.as_str()))
            .collect::<BTreeSet<_>>()
            .len();
        let mut probe_reports = Vec::with_capacity(probes.len());
        let mut mismatches = 0usize;
        for (ordinal, probe) in probes.into_iter().enumerate() {
            let mut candidate = Vec::new();
            let read = match probe.kind {
                // Exact is exact in the declared logical key space. Covering
                // indexes append INCLUDE payload to the physical leaf key, so
                // the complete logical key is a physical prefix.
                RelationalIndexQualificationProbeKind::Exact => view.visit_prefix_postings(
                    &probe.table,
                    &probe.index,
                    &probe.key,
                    options.read_limits,
                    |primary_key| {
                        candidate.push(primary_key.clone());
                        true
                    },
                ),
                RelationalIndexQualificationProbeKind::LeadingPrefix => view.visit_prefix_postings(
                    &probe.table,
                    &probe.index,
                    &probe.key,
                    options.read_limits,
                    |primary_key| {
                        candidate.push(primary_key.clone());
                        true
                    },
                ),
            }
            .map_err(|error| {
                qualification_probe_error(ordinal, &probe.table, &probe.index, error)
            })?;
            candidate.sort();
            candidate.dedup();
            let oracle = self.relational_index_oracle_rows(&probe, options.read_limits)?;
            let matched = candidate == oracle;
            mismatches += usize::from(!matched);
            probe_reports.push(RelationalIndexQualificationProbeReport {
                ordinal,
                table: probe.table,
                index: probe.index,
                kind: probe.kind,
                candidate_rows: candidate.len(),
                oracle_rows: oracle.len(),
                candidate_digest: relational_keys_digest(&candidate),
                oracle_digest: relational_keys_digest(&oracle),
                matched,
                read,
            });
        }
        let identity = view.identity();
        let ready = mismatches == 0 && !truncated && indexes_probed == indexes_discovered;
        Ok(RelationalIndexViewQualificationReport {
            protocol: RELATIONAL_INDEX_VIEW_QUALIFICATION_PROTOCOL,
            base_generation: identity.base_generation,
            delta_generation: identity.delta_generation,
            base_commit_epoch: identity.base_commit_epoch,
            visible_commit_epoch: identity.visible_commit_epoch,
            root_set_digest: identity.root_set_digest.to_string(),
            tables_discovered,
            tables_sampled,
            rows_sampled,
            indexes_discovered,
            indexes_probed,
            probes: probe_reports,
            mismatches,
            truncated,
            ready,
        })
    }

    fn relational_index_oracle_rows(
        &self,
        probe: &RelationalIndexQualificationProbe,
        limits: RelationalIndexReadLimits,
    ) -> crate::Result<Vec<RelationalKey>> {
        let mut rows = if probe.index == RELATIONAL_PRIMARY_INDEX_NAME {
            self.relational_state
                .row(&probe.table, &probe.key)
                .map(|_| vec![probe.key.clone()])
                .unwrap_or_default()
        } else {
            match probe.kind {
                RelationalIndexQualificationProbeKind::Exact => self
                    .relational_state
                    .index_prefix_lookup(
                        &probe.table,
                        &probe.index,
                        &probe.key,
                        limits.max_rows.get().saturating_add(1),
                    )
                    .ok_or_else(|| {
                        HawDBError::Storage(format!(
                            "relational index qualification oracle is missing {}.{}",
                            probe.table, probe.index
                        ))
                    })?
                    .into_iter()
                    .cloned()
                    .collect(),
                RelationalIndexQualificationProbeKind::LeadingPrefix => self
                    .relational_state
                    .index_prefix_lookup(
                        &probe.table,
                        &probe.index,
                        &probe.key,
                        limits.max_rows.get().saturating_add(1),
                    )
                    .ok_or_else(|| {
                        HawDBError::Storage(format!(
                            "relational index qualification oracle is missing {}.{}",
                            probe.table, probe.index
                        ))
                    })?
                    .into_iter()
                    .cloned()
                    .collect(),
            }
        };
        if rows.len() > limits.max_rows.get() {
            return Err(HawDBError::Storage(format!(
                "relational index qualification oracle exceeds row limit {}",
                limits.max_rows
            )));
        }
        rows.sort();
        rows.dedup();
        Ok(rows)
    }

    pub(super) fn stage_recovered_relational_transaction(
        &mut self,
        transaction: RelationalTransaction,
        replay_access: Option<RelationalReplayAccessSet>,
        expected_epoch: u64,
        work: Option<&crate::background::CheckpointWorkContext>,
    ) -> Result<(), hawdb_storage::relational::RelationalError> {
        let prepared = match work {
            Some(work) => self.prepare_recovered_relational_transaction_with_work_context(
                transaction,
                replay_access,
                Some(work),
            )?,
            None => self.prepare_recovered_relational_transaction(transaction, replay_access)?,
        };
        self.install_recovered_relational_transaction(prepared, expected_epoch, work)
    }

    pub(super) fn prepare_recovered_relational_transaction(
        &self,
        transaction: RelationalTransaction,
        replay_access: Option<RelationalReplayAccessSet>,
    ) -> Result<PreparedRelationalRecoveryTransaction, hawdb_storage::relational::RelationalError>
    {
        self.prepare_recovered_relational_transaction_with_work_context(
            transaction,
            replay_access,
            None,
        )
    }

    fn prepare_recovered_relational_transaction_with_work_context(
        &self,
        transaction: RelationalTransaction,
        replay_access: Option<RelationalReplayAccessSet>,
        work: Option<&crate::background::CheckpointWorkContext>,
    ) -> Result<PreparedRelationalRecoveryTransaction, hawdb_storage::relational::RelationalError>
    {
        let mutation_limits = crate::relational::RelationalMutationLimits::for_recovery();
        let allocations = work.map(|work| crate::background::CheckpointDecodeContext {
            work: work.clone(),
            memory: Default::default(),
        });
        let authoritative = self
            .relational_index_shadow
            .mode
            .requires_authoritative_indexes();
        let index_limits = self
            .relational_index_shadow
            .recovery_builder
            .as_ref()
            .map(RelationalIndexRecoveryBuilder::capture_limits);
        if authoritative && index_limits.is_none() {
            return Err(hawdb_storage::relational::RelationalError::Corruption(
                "authoritative relational index recovery requires a bound base generation and writable recovery-delta builder"
                    .to_string(),
            ));
        }
        let row_limits = self.relational_row_recovery_capture_limits();
        let (next, index_capture, row_capture) =
            if let Some(context) = allocations.as_ref()
                && !authoritative
            {
                self.relational_state
                    .stage_materialized_recovery_with_allocations(
                        crate::relational::RelationalMaterializedRecoveryStage {
                            transaction,
                            mutation_limits,
                            overflow_config: self.relational_overflow_config,
                            index_capture_limits: index_limits,
                            row_capture_limits: row_limits,
                        },
                        context,
                    )?
            } else {
                match (index_limits, row_limits) {
                    (Some(index_limits), Some(row_limits)) if authoritative => {
                        let replay_access = replay_access.as_ref().ok_or_else(|| {
                            hawdb_storage::relational::RelationalError::Corruption(
                        "authoritative relational WAL is missing its exact replay access set"
                            .to_string(),
                    )
                        })?;
                        let (next, index_capture, row_capture) =
                            if self.relational_state.canonical_row_metadata_only() {
                                let hydrated_access = match allocations.as_ref() {
                        Some(context) => self
                            .hydrate_sparse_relational_recovery_access_with_work_context(
                                replay_access,
                                row_limits,
                                Some(context),
                            )?,
                        None => self
                            .hydrate_sparse_relational_recovery_access(replay_access, row_limits)?,
                    };
                                self.relational_state
                        .stage_sparse_transaction_for_authoritative_recovery_with_allocations(
                            RelationalSparseRecoveryStage {
                                transaction,
                                hydrated_access,
                                mutation_limits,
                                overflow_config: self.relational_overflow_config,
                                index_capture_limits: index_limits,
                                row_capture_limits: row_limits,
                                expected_replay_access: replay_access,
                            },
                            allocations.as_ref(),
                        )?
                            } else {
                                self.relational_state
                        .stage_resident_transaction_for_authoritative_recovery_with_allocations(
                            crate::relational::RelationalResidentRecoveryStage {
                                transaction,
                                mutation_limits,
                                overflow_config: self.relational_overflow_config,
                                index_capture_limits: index_limits,
                                row_capture_limits: row_limits,
                                expected_replay_access: replay_access,
                            },
                            allocations.as_ref(),
                        )?
                            };
                        (next, Some(index_capture), Some(row_capture))
                    }
                    (Some(index_limits), Some(row_limits)) => {
                        let (next, index_capture, row_capture) = self
                            .relational_state
                            .stage_transaction_with_index_and_row_changes(
                                transaction,
                                mutation_limits,
                                self.relational_overflow_config,
                                index_limits,
                                row_limits,
                            )?;
                        (next, Some(index_capture), Some(row_capture))
                    }
                    (Some(index_limits), None) if authoritative => {
                        let (next, capture) = self
                            .relational_state
                            .stage_legacy_transaction_for_authoritative_recovery_with_allocations(
                                transaction,
                                mutation_limits,
                                self.relational_overflow_config,
                                index_limits,
                                allocations.as_ref(),
                            )?;
                        (next, Some(capture), None)
                    }
                    (Some(index_limits), None) => {
                        let (next, capture) =
                            self.relational_state.stage_transaction_with_index_changes(
                                transaction,
                                mutation_limits,
                                self.relational_overflow_config,
                                index_limits,
                            )?;
                        (next, Some(capture), None)
                    }
                    (None, Some(row_limits)) => {
                        let (next, capture) =
                            self.relational_state.stage_transaction_with_row_changes(
                                transaction,
                                mutation_limits,
                                self.relational_overflow_config,
                                row_limits,
                            )?;
                        (next, None, Some(capture))
                    }
                    (None, None) => (
                        self.relational_state.stage_transaction(
                            transaction,
                            mutation_limits,
                            self.relational_overflow_config,
                        )?,
                        None,
                        None,
                    ),
                }
            };
        Ok(PreparedRelationalRecoveryTransaction {
            next,
            index_capture,
            row_capture,
            memory: allocations
                .map_or_else(Default::default, |context| context.memory.into_inner()),
        })
    }

    pub(super) fn install_recovered_relational_transaction(
        &mut self,
        prepared: PreparedRelationalRecoveryTransaction,
        expected_epoch: u64,
        work: Option<&crate::background::CheckpointWorkContext>,
    ) -> Result<(), hawdb_storage::relational::RelationalError> {
        // Staged schemas, row/index pages and overflow buffers carry their own
        // shared inventory. This owner covers temporary change sets and capture
        // payloads only; retain it until both captures have been encoded.
        let PreparedRelationalRecoveryTransaction {
            next,
            index_capture,
            row_capture,
            memory,
        } = prepared;
        let mut captures = RecoveredRelationalCaptures {
            index: index_capture,
            row: row_capture,
            _hydration: memory,
        };
        self.relational_state = next;
        if let Some(capture) = captures.index.take()
            && let Some(mut builder) = self.relational_index_shadow.recovery_builder.take()
        {
            let result = match work {
                Some(work) => work.classify(|scoped| {
                    builder.record_with_work_context(expected_epoch, capture, scoped)
                }),
                None => builder
                    .record(expected_epoch, capture)
                    .map_err(crate::background::CheckpointOperationError::Operation),
            };
            match result {
                Ok(()) => self.relational_index_shadow.recovery_builder = Some(builder),
                Err(crate::background::CheckpointOperationError::Operation(error)) => {
                    self.mark_relational_index_recovery_unavailable(
                        expected_epoch,
                        error.to_string(),
                    );
                }
                Err(crate::background::CheckpointOperationError::Work(error)) => {
                    self.mark_relational_index_recovery_unavailable(
                        expected_epoch,
                        error.to_string(),
                    );
                    return Err(hawdb_storage::relational::RelationalError::from_work(error));
                }
            }
        }
        self.record_relational_row_recovery_capture_with_work_context(
            expected_epoch,
            captures.row.take(),
            work,
        )
    }

    pub(super) fn invalidate_relational_index_recovery(
        &mut self,
        recovered_commit_epoch: u64,
        reason: impl Into<String>,
    ) {
        self.mark_relational_index_recovery_unavailable(recovered_commit_epoch, reason.into());
    }

    pub(super) fn finish_relational_index_recovery(
        &mut self,
        recovery_source: Option<RelationalRecoverySourceIdentity>,
    ) {
        let Some(builder) = self.relational_index_shadow.recovery_builder.take() else {
            if let RelationalIndexShadowRecoveryStatus::CheckpointReady {
                generation,
                source_commit_epoch,
                ..
            } = self.relational_index_shadow.recovery_status
                && self.commit_epoch > source_commit_epoch
            {
                let Some(recovery_source) = recovery_source else {
                    self.mark_relational_index_recovery_unavailable(
                        self.commit_epoch,
                        "WAL recovery did not produce a relational recovery source identity"
                            .to_string(),
                    );
                    return;
                };
                match self
                    .open_recovered_relational_index_read_view(self.commit_epoch, recovery_source)
                {
                    Ok(view) => {
                        let residency = view.residency_report();
                        self.relational_index_shadow.read_view = Some(view);
                        self.relational_index_shadow.recovery_status =
                            RelationalIndexShadowRecoveryStatus::WalRecovered {
                                base_generation: generation,
                                base_commit_epoch: source_commit_epoch,
                                recovered_commit_epoch: self.commit_epoch,
                                delta_pages: residency.recovery_delta_pages,
                                delta_entries: residency.recovery_delta_entries,
                                peak_dirty_bytes: 0,
                            };
                    }
                    Err(error) => self.mark_relational_index_recovery_unavailable(
                        self.commit_epoch,
                        format!(
                            "read-only recovery requires an exact published index delta: {error}"
                        ),
                    ),
                }
            }
            return;
        };
        if self.commit_epoch == builder.base_commit_epoch() {
            return;
        }
        let Some(recovery_source) = recovery_source else {
            self.mark_relational_index_recovery_unavailable(
                self.commit_epoch,
                "WAL recovery did not produce a relational recovery source identity".to_string(),
            );
            return;
        };
        match builder.finish_with_recovery_source(self.commit_epoch, recovery_source) {
            Ok(report) => {
                match self.open_recovered_relational_index_read_view(
                    report.recovered_commit_epoch,
                    recovery_source,
                ) {
                    Ok(view) => {
                        self.relational_index_shadow.read_view = Some(view);
                        self.relational_index_shadow.recovery_status =
                            RelationalIndexShadowRecoveryStatus::WalRecovered {
                                base_generation: report.base_generation,
                                base_commit_epoch: report.base_commit_epoch,
                                recovered_commit_epoch: report.recovered_commit_epoch,
                                delta_pages: report.delta_pages,
                                delta_entries: report.delta_entries,
                                peak_dirty_bytes: report.peak_dirty_bytes,
                            };
                        self.relational_index_shadow.recovery_report = Some(report);
                    }
                    Err(error) => self.mark_relational_index_recovery_unavailable(
                        self.commit_epoch,
                        format!("recovered relational index view could not be pinned: {error}"),
                    ),
                }
            }
            Err(error) => {
                self.mark_relational_index_recovery_unavailable(
                    self.commit_epoch,
                    error.to_string(),
                );
            }
        }
    }

    fn mark_relational_index_recovery_unavailable(
        &mut self,
        recovered_commit_epoch: u64,
        reason: String,
    ) {
        let (base_generation, base_commit_epoch) =
            match &self.relational_index_shadow.recovery_status {
                RelationalIndexShadowRecoveryStatus::CheckpointReady {
                    generation,
                    source_commit_epoch,
                    ..
                } => (*generation, *source_commit_epoch),
                RelationalIndexShadowRecoveryStatus::WalRecovered {
                    base_generation,
                    base_commit_epoch,
                    ..
                }
                | RelationalIndexShadowRecoveryStatus::RecoveryUnavailable {
                    base_generation,
                    base_commit_epoch,
                    ..
                }
                | RelationalIndexShadowRecoveryStatus::LiveCurrent {
                    base_generation,
                    base_commit_epoch,
                    ..
                }
                | RelationalIndexShadowRecoveryStatus::LiveUnavailable {
                    base_generation,
                    base_commit_epoch,
                    ..
                } => (*base_generation, *base_commit_epoch),
                _ => return,
            };
        self.relational_index_shadow.recovery_builder = None;
        self.relational_index_shadow.recovery_report = None;
        self.relational_index_shadow.read_view = None;
        self.relational_index_shadow.recovery_status =
            RelationalIndexShadowRecoveryStatus::RecoveryUnavailable {
                base_generation,
                base_commit_epoch,
                recovered_commit_epoch,
                reason,
            };
    }
}

#[cfg(test)]
#[path = "relational_index_shadow/tests.rs"]
mod tests;
