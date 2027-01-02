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

//! Durable store ownership, open admission and shared checkpoint state.
//!
//! Private child modules own artifact I/O, backup, scrub, WAL, checkpoint
//! publication, manifest validation and physical-generation reclamation.

#[path = "durable/artifacts.rs"]
pub(in crate::store) mod artifacts;
#[path = "durable/backup.rs"]
mod backup;
#[path = "durable/checkpoint.rs"]
mod checkpoint;
#[path = "durable/checkpoint_tail.rs"]
mod checkpoint_tail;
pub use checkpoint_tail::CheckpointWalTail;
#[path = "durable/graph_bundle.rs"]
mod graph_bundle;
#[path = "durable/manifest.rs"]
mod manifest;
#[path = "durable/reclamation.rs"]
mod reclamation;
pub(super) use reclamation::GenerationReclamationCursor;
#[path = "durable/scrub.rs"]
mod scrub;
#[path = "durable/wal.rs"]
mod wal;

use artifacts::{admit_graph_manifest_binding, load_published_canonical_segments};
pub(super) use artifacts::{
    load_published_canonical_adjacency, load_published_property_projection,
};
pub(super) use manifest::DurableManifest;
pub(super) use wal::WalAppendFile;

use super::{
    derived_repair, doctor, has_storage_artifacts, source_scan, store_id_for_path,
    CheckpointStatisticsState, CANONICAL_MANIFEST_MAX_BYTES, MANIFEST_FILE, PROJECTED_GRAPHS_FILE,
    PROPERTY_PROJECTION_MANIFEST_MAX_BYTES, PROPERTY_SPILL_MANIFEST_MAX_BYTES,
    STABLE_ID_MAPPING_FILE, WAL_BINARY_FILE_HEADER_BYTES,
};
use crate::error::{HawDBError, Result};
use crate::file_io as fs;
use hawdb_integrity::Sha256Digest;
use hawdb_storage::{
    append_table::{AppendGenerationArtifacts, AppendGenerationReader},
    cache::{ManifestGeneration, SegmentCache, StoreId},
    canonical::CanonicalSegmentReader,
    canonical_adjacency::{CanonicalAdjacencyGenerationArtifacts, CanonicalAdjacencyReader},
    config::{CheckpointGenerationRetention, DurabilityPolicy, WalReplayConfig},
    durability::WalSyncGroupState,
    graph_descriptor_tree::GraphDescriptorTreeBuildConfig,
    ownership::DatabaseDirectoryLease,
    property_projection::PersistentPropertyProjectionReader,
    relational::{
        RelationalIndexGenerationArtifacts, RelationalOverflowGenerationArtifacts,
        RelationalRowPageGenerationArtifacts, RelationalState,
    },
    scan::FileSegmentRangeReader,
    stable_identity::{StableIdentityMappingError, StableIdentityMappingReader},
    telemetry::StorageTelemetrySink,
};
use std::path::{Path, PathBuf};
use std::sync::Arc;

const WAL_FREE_SPACE_PROBE_INTERVAL_BYTES: u64 = 64 * 1024 * 1024;

fn stable_identity_error(error: StableIdentityMappingError) -> HawDBError {
    HawDBError::from_storage_error(error)
}

#[derive(Debug, Clone)]
pub(super) struct DurableStore {
    pub(super) previous_graph_generation: Option<u64>,
    pub(super) previous_adjacency_generation: Option<u64>,
    pub(super) previous_property_projection_generation: Option<u64>,
    graph_artifact_generation: u64,
    pub(super) graph_artifact_source_commit_epoch: u64,
    property_projection_generation: Option<u64>,
    property_projection_source_commit_epoch: Option<u64>,
    pub(super) checkpoint_graph_catalog: Option<super::Catalog>,
    project_files: crate::file_descriptors::ProjectFileDescriptors,
    pub(super) _directory_lease: Arc<DatabaseDirectoryLease>,
    pub(super) branch_runtime: Option<super::immutable_root::BranchRuntimeBinding>,
    pub(super) allocation_project: Option<crate::branch_project::CapturedProject>,
    // UUID-leased branch admission may reconstruct derived row/index deltas
    // even for read-only queries. This never authorizes WAL or head writes.
    pub(super) recovery_artifact_writes_allowed: bool,
    pub(super) root_path: PathBuf,
    pub(super) checkpoint_path: PathBuf,
    manifest_path: PathBuf,
    projected_graphs_path: PathBuf,
    stable_id_mapping_path: PathBuf,
    pub(super) wal_path: PathBuf,
    pub(super) wal_append_file: Option<Arc<WalAppendFile>>,
    // Current captured generation only. Explicit checkpoint/rotation transitions
    // still use their legacy paths and clear this custody until native adoption.
    pub(super) wal_append_owner: Option<Arc<DatabaseDirectoryLease>>,
    #[cfg(test)]
    pub(super) wal_append_open_count: usize,
    pub(super) checkpoint_encoded_len: Option<u64>,
    checkpoint_encoded_checksum: Option<u64>,
    checkpoint_encoded_sha256: Option<Sha256Digest>,
    pub(super) relational_checkpoint_encoded_len: Option<u64>,
    pub(super) relational_checkpoint_encoded_checksum: Option<u64>,
    pub(super) relational_checkpoint_encoded_sha256: Option<Sha256Digest>,
    canonical_manifest_encoded_len: Option<u64>,
    canonical_manifest_encoded_checksum: Option<u64>,
    canonical_manifest_encoded_sha256: Option<Sha256Digest>,
    pub(super) checkpoint_block_manifest: Option<hawdb_storage::immutable_object::ObjectReference>,
    canonical_adjacency_generation_artifacts: Option<CanonicalAdjacencyGenerationArtifacts>,
    property_spill_manifest_encoded_len: Option<u64>,
    property_spill_manifest_encoded_checksum: Option<u64>,
    property_spill_manifest_encoded_sha256: Option<Sha256Digest>,
    property_projection_manifest_encoded_len: Option<u64>,
    property_projection_manifest_encoded_checksum: Option<u64>,
    property_projection_manifest_encoded_sha256: Option<Sha256Digest>,
    pub(super) relational_row_generation_artifacts: Option<RelationalRowPageGenerationArtifacts>,
    /// Cached in-memory flag for whether the bound row-page manifest is already
    /// chunked (`SKRPGM06`), avoiding background manifest reopens and transient
    /// FD usage on migrated stores.
    pub(super) relational_row_dir_chunked: Option<bool>,
    pub(super) relational_overflow_generation_artifacts:
        Option<RelationalOverflowGenerationArtifacts>,
    pub(super) relational_index_generation_artifacts: Option<RelationalIndexGenerationArtifacts>,
    pub(super) append_generation_artifacts: Option<AppendGenerationArtifacts>,
    pub(super) wal_generation: u64,
    pub(super) checkpoint_epoch: u64,
    pub(super) checkpoint_commit_epoch: u64,
    pub(super) oldest_reader_commit_epoch: Option<u64>,
    pub(super) safe_reclaim_commit_epoch: u64,
    pub(super) wal_replay_start_lsn: u64,
    pub(super) next_lsn: u64,
    pub(super) wal_bytes: u64,
    pub(super) synced_wal_bytes: u64,
    // Age of checkpoint debt, rather than time since the most recent write.
    // Reopening starts a fresh monotonic observation window; active writes
    // never move its beginning forward.
    pub(super) wal_uncheckpointed_since: Option<std::time::Instant>,
    pub(super) wal_tail_repair: Option<hawdb_storage::doctor::WalTailRepairReport>,
    pub(super) wal_payload_scratch: Vec<u8>,
    pub(super) wal_frame_scratch: Vec<u8>,
    wal_recovery_fence: Option<(PathBuf, Option<super::wal_fence::WalRecoveryFence>)>,
    /// Commit epoch recorded in binary WAL records (spec §3.4.3). Advisory:
    /// replay derives commit epochs from LSN order, exactly as before.
    pub(super) wal_commit_epoch: u64,
    pub(super) max_wal_bytes: Option<u64>,
    source_scan_commit_epoch: Option<u64>,
    source_scan_descriptor_checksum: Option<u64>,
    store_id: StoreId,
    pub(super) segment_cache: Arc<SegmentCache>,
    max_graph_manifest_open_bytes: u64,
    pub(super) canonical_segments: Option<CanonicalSegmentReader>,
    pub(super) canonical_adjacency: Option<CanonicalAdjacencyReader>,
    pub(super) persistent_property_projection: Option<PersistentPropertyProjectionReader>,
    /// Populated only when opened with `relational_only_v9_recovery` and a
    /// planned v9 graph checkpoint format error was tolerated.
    pub(super) skipped_v9_graph_format_error: Option<hawdb_core::StorageFormatError>,
    stable_id_mapping_reader: Option<Arc<StableIdentityMappingReader>>,
    pub(super) source_scan_reader: FileSegmentRangeReader,
    durability: DurabilityPolicy,
    pub(super) read_only: bool,
    checkpoint_generation_retention: CheckpointGenerationRetention,
    max_record_bytes: Option<usize>,
    max_batch_operations: Option<usize>,
    pub(super) telemetry: Option<Arc<dyn StorageTelemetrySink>>,
    pub(super) wal_sync_metrics: Option<Arc<hawdb_storage::telemetry::WalSyncMetrics>>,
    wal_sync_group: Option<WalSyncGroupState>,
    // Process-local knowledge, initialized only from the durable checkpoint.
    // Reading/replaying a WAL or choosing a synchronous future write policy
    // does not prove that the recovered WAL prefix has completed a barrier.
    known_durable_commit_epoch: u64,
    wal_namespace_known_durable: bool,
    // The selected frontend and off-gate retirement source observe the same
    // maintenance result. A checkpoint-source clone must not hide a failed
    // reclamation from admission, pressure reports, or the next retry.
    generation_reclamation_debt: Arc<std::sync::Mutex<GenerationReclamationDebt>>,
    /// Persistent property projection builds refused by a budget (#2019).
    pub(super) property_projection_budget_refusals: Arc<PropertyProjectionBudgetRefusals>,
    wal_free_space_probe: WalFreeSpaceProbeState,
    disk_capacity_policy:
        Arc<std::sync::RwLock<(Option<hawdb_storage::pressure::DiskCapacityPolicy>, u64)>>,
    #[cfg(any(test, feature = "test-support"))]
    pub(super) disk_capacity_sample_override: Option<Option<(u64, u64)>>,
    #[cfg(any(test, feature = "test-support"))]
    pub(super) destination_capacity_sample_override: Option<Option<(u64, u64)>>,
    #[cfg(test)]
    pub(super) backup_capacity_sample_override: Option<Option<(u64, u64)>>,
    disk_capacity_monitor: Arc<hawdb_storage::pressure::disk_capacity::DiskCapacityMonitor>,
}

#[derive(Debug, Clone, Default)]
struct WalFreeSpaceProbeState {
    last_available_bytes: Option<u64>,
    wal_bytes_since_probe: u64,
    #[cfg(any(test, feature = "test-support"))]
    available_bytes_override: Option<u64>,
    #[cfg(test)]
    probe_count: u64,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(super) struct GenerationReclamationDebt {
    pub(super) retry_required: bool,
    pub(super) pending_file_count: usize,
    pub(super) pending_bytes: u64,
    /// The project immutable-object sweep that follows the same publication
    /// (#1736). Kept beside the generation receipt so every view of this
    /// admitted runtime observes one maintenance result.
    pub(super) objects: ObjectReclamationDebt,
}

/// Last observed state of the project immutable-object namespace.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(super) struct ObjectReclamationDebt {
    /// The last pass was deferred, failed, or left unreachable objects.
    pub(super) retry_required: bool,
    /// Unreachable objects the last completed pass left in place.
    pub(super) pending_objects: u64,
    pub(super) pending_bytes: u64,
    /// Namespace size after the last completed pass.
    pub(super) store_objects: u64,
    pub(super) store_bytes: u64,
    /// Unreachable objects the last pass retained and will not remove on its
    /// own: corrupt without quarantine evidence, or quarantined behind an
    /// archive it could not verify. Not part of `retry_required`.
    pub(super) skipped_objects: u64,
    pub(super) skipped_bytes: u64,
    pub(super) corrupt_object: Option<hawdb_storage::immutable_object::ObjectReference>,
    pub(super) quarantine_unverified: bool,
    /// The last pass found a live closure damaged (missing, truncated or
    /// undecodable reachable object). Integrity, not backlog.
    pub(super) damaged_live_root: Option<hawdb_storage::immutable_object::ObjectReference>,
}

pub(super) use hawdb_storage::checkpoint::CheckpointImage;

#[derive(Debug)]
pub(super) struct StagedDirectoryLease {
    slot: Arc<std::sync::Mutex<Option<PathBuf>>>,
    path: PathBuf,
}

impl StagedDirectoryLease {
    /// Runs atomic staging-directory creation while holding the custody slot
    /// mutex and publishes custody only after creation succeeds (#2274).
    ///
    /// Holding the slot mutex across `create()` prevents both races:
    /// - If a leaked same-generation `.checkpoint.<gen>.prepare` already
    ///   exists, `create()` fails and the slot stays `None` throughout, so a
    ///   scanner can never attribute that leaked directory to this owner.
    /// - If `create()` succeeds, any scanner sampling the slot after seeing
    ///   the new directory on disk blocks until `Some(reported)` is stored,
    ///   preventing unreported-creation false positives.
    pub(super) fn create_with<F, E>(
        slot: &Arc<std::sync::Mutex<Option<PathBuf>>>,
        create: F,
    ) -> std::result::Result<(PathBuf, Self), E>
    where
        F: FnOnce() -> std::result::Result<PathBuf, E>,
    {
        let mut guard = slot.lock().unwrap_or_else(|error| error.into_inner());
        let path = create()?;
        let reported = std::fs::canonicalize(&path).unwrap_or_else(|_| path.clone());
        *guard = Some(reported.clone());
        drop(guard);
        Ok((
            path,
            Self {
                slot: Arc::clone(slot),
                path: reported,
            },
        ))
    }
}

impl Drop for StagedDirectoryLease {
    fn drop(&mut self) {
        let mut guard = self.slot.lock().unwrap_or_else(|error| error.into_inner());
        if guard.as_ref() == Some(&self.path) {
            *guard = None;
        }
    }
}

#[derive(Debug)]
#[doc(hidden)]
pub struct PreparedCheckpoint {
    pub(super) reclamation_work: crate::background::CheckpointWorkContext,
    pub(super) _unpublished: Option<crate::branch_root_pins::UnpublishedRootGuard>,
    pub(super) checkpoint_graph_catalog: super::Catalog,
    pub(super) source_commit_epoch: u64,
    pub(super) source_checkpoint_epoch: u64,
    pub(super) source_next_lsn: u64,
    pub(super) source_wal_generation: u64,
    pub(super) source_wal_bytes: u64,
    pub(super) generation: u64,
    pub(super) checkpoint_out_of_core: bool,
    pub(super) projected_graph_artifacts:
        Option<crate::projection::artifact::CheckpointProjectedGraphRoot>,
    pub(super) publish_projected_graph_artifacts: bool,
    pub(super) source_scan_publication: Option<source_scan::SourceScanPublication>,
    pub(super) checkpoint_statistics: CheckpointStatisticsState,
    pub(super) checkpoint_relational_state: Option<RelationalState>,
    pub(super) checkpoint_append_reader: AppendGenerationReader,
    pub(super) relational_index_candidate:
        Option<super::relational_index_shadow::PreparedRelationalIndexCandidate>,
    pub(super) relational_overflow_compaction_report:
        Option<super::RelationalOverflowCompactionReport>,
    pub(super) relational_row_compaction_report: Option<super::RelationalRowPageCompactionReport>,
    pub(super) manifest_artifacts: CheckpointManifestArtifacts,
    pub(super) staging_path: PathBuf,
    pub(super) clear_row_dir_migrate: bool,
    pub(super) staged_migrated_dir_gen: Option<u64>,
    pub(super) relational_row_dir_chunked: Option<bool>,
    // Last: cleared only after publication or discard removes staging_path.
    pub(super) staging_lease: Option<StagedDirectoryLease>,
}

pub(super) use hawdb_storage::derived_repair::DerivedArtifactBuildConfig;

/// What a read-only branch admission supplies instead of a mounted runtime.
pub(super) struct ReadOnlyBranchMount {
    pub(super) manifest: DurableManifest,
    pub(super) branch_lease: Arc<DatabaseDirectoryLease>,
}

/// Persistent property projection builds a checkpoint refused because a
/// projection budget was exceeded. The checkpoint fails and its indexes stay
/// served by canonical scans; hosts see the count and the last reason (#2019).
#[derive(Debug, Default)]
pub(super) struct PropertyProjectionBudgetRefusals {
    count: std::sync::atomic::AtomicU64,
    last_reason: std::sync::Mutex<Option<String>>,
    /// Builds still to refuse as if over the definition budget (tests only).
    #[cfg(any(test, feature = "test-support", debug_assertions))]
    forced: std::sync::atomic::AtomicU64,
}

impl PropertyProjectionBudgetRefusals {
    /// Records `error` if it is a budget refusal.
    pub(super) fn record(
        &self,
        error: &hawdb_storage::property_projection::PersistentPropertyProjectionError,
    ) {
        use hawdb_storage::property_projection::PersistentPropertyProjectionError as Error;
        if matches!(
            error,
            Error::MemoryBudgetExceeded { .. }
                | Error::SpillBudgetExceeded { .. }
                | Error::SpillRunBudgetExceeded { .. }
                | Error::GeneratedEntryBudgetExceeded { .. }
                | Error::DefinitionCountBudgetExceeded { .. }
                | Error::DefinitionBytesBudgetExceeded { .. }
        ) {
            self.count
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            *self
                .last_reason
                .lock()
                .unwrap_or_else(|error| error.into_inner()) = Some(error.to_string());
        }
    }

    /// Takes one forced refusal armed by
    /// `GraphStore::force_property_projection_budget_refusals`.
    #[cfg(any(test, feature = "test-support", debug_assertions))]
    pub(super) fn take_forced(
        &self,
    ) -> Option<hawdb_storage::property_projection::PersistentPropertyProjectionError> {
        use std::sync::atomic::Ordering;
        self.forced
            .try_update(Ordering::AcqRel, Ordering::Acquire, |left| left.checked_sub(1))
            .ok()
            .map(|_| {
                hawdb_storage::property_projection::PersistentPropertyProjectionError::DefinitionCountBudgetExceeded {
                    required_definitions: 1,
                    max_definitions: 0,
                }
            })
    }

    #[cfg(any(test, feature = "test-support", debug_assertions))]
    pub(super) fn force(&self, builds: u64) {
        self.forced
            .store(builds, std::sync::atomic::Ordering::Release);
    }

    pub(super) fn snapshot(&self) -> (u64, Option<String>) {
        (
            self.count.load(std::sync::atomic::Ordering::Relaxed),
            self.last_reason
                .lock()
                .unwrap_or_else(|error| error.into_inner())
                .clone(),
        )
    }
}

#[derive(Debug, Clone)]
struct DurableStoreOpenOptions {
    read_only: bool,
    initialize_if_empty: bool,
    load_rebuildable_artifacts: bool,
    segment_cache_capacity_bytes: u64,
    max_graph_manifest_open_bytes: u64,
    max_wal_bytes: Option<u64>,
    max_record_bytes: Option<usize>,
    max_batch_operations: Option<usize>,
    checkpoint_generation_retention: CheckpointGenerationRetention,
    automatic_tail_repair: Option<WalReplayConfig>,
    disk_capacity_policy: Option<hawdb_storage::pressure::DiskCapacityPolicy>,
    /// Immutable object namespace for a branch-backed store. Ordinary stores
    /// derive it from `artifact_path`; branch materialization keeps objects in
    /// a sibling directory instead.
    immutable_object_root: Option<PathBuf>,
    relational_only_v9_recovery: bool,
    derived_repair: bool,
}

pub(super) use hawdb_storage::artifact_binding::{
    DurableArtifactMetadata, GraphManifestOpenBudget,
};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct CanonicalAdjacencyCheckpointArtifacts {
    pub(super) generation: CanonicalAdjacencyGenerationArtifacts,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct CheckpointManifestArtifacts {
    pub(super) graph_generation: u64,
    pub(super) graph_source_commit_epoch: u64,
    pub(super) property_projection_generation: u64,
    pub(super) property_projection_source_commit_epoch: u64,
    pub(super) checkpoint: DurableArtifactMetadata,
    pub(super) relational_checkpoint: Option<DurableArtifactMetadata>,
    pub(super) canonical_manifest: DurableArtifactMetadata,
    pub(super) checkpoint_block_manifest: Option<hawdb_storage::immutable_object::ObjectReference>,
    pub(super) canonical_adjacency: CanonicalAdjacencyCheckpointArtifacts,
    pub(super) property_spill_manifest: DurableArtifactMetadata,
    pub(super) property_projection_manifest: DurableArtifactMetadata,
    pub(super) relational_row: RelationalRowPageGenerationArtifacts,
    pub(super) relational_overflow: RelationalOverflowGenerationArtifacts,
    pub(super) relational_index: Option<RelationalIndexGenerationArtifacts>,
    pub(super) append: AppendGenerationArtifacts,
}

#[derive(Debug, Clone, Copy)]
pub(super) struct CheckpointReplayBoundary {
    pub(super) start_lsn: u64,
    pub(super) next_lsn: u64,
    pub(super) commit_epoch: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum DurableOpenMode {
    CreateIfMissing,
    ExistingOnly,
}

impl DurableStore {
    pub(super) fn max_wal_record_bytes(&self) -> Option<usize> {
        self.max_record_bytes
    }

    pub(super) fn project_file_descriptors(
        &self,
    ) -> &crate::file_descriptors::ProjectFileDescriptors {
        &self.project_files
    }

    pub(super) fn reserve_project_bootstrap_identity(
        &self,
        proposed: crate::branch_project::ProjectSelector,
    ) -> Result<crate::branch_project::ProjectSelector> {
        if self.read_only {
            return Err(HawDBError::ReadOnly {
                operation: "reserve_branch_project_identity",
            });
        }
        if self.branch_runtime.is_some() {
            return Err(HawDBError::Storage(
                "project bootstrap requires the writable legacy directory lease".into(),
            ));
        }
        // This DurableStore owns the original directory lease. Keep it alive
        // while choosing identities for metadata adoption; no source copy or
        // second branch runtime is needed.
        crate::branch_project::reserve_bootstrap_identity_captured(
            &self.project_files,
            self._directory_lease.captured_directory(),
            proposed,
        )
    }

    pub(super) fn verify_consumer_allocation_domain(
        &self,
        selector: crate::branch_project::ProjectSelector,
    ) -> Result<()> {
        crate::consumer_allocation::bootstrap(
            self._directory_lease.captured_directory(),
            &self.project_files.io_context(),
            selector,
            false,
        )
        .map(|_| ())
    }

    pub(super) fn file_descriptor_context(&self) -> crate::file_descriptors::FileOpenContext {
        self.project_files.io_context()
    }

    pub(super) fn spill_io_context(&self) -> crate::file_descriptors::SpillIoContext {
        self.project_files.spill_io_context()
    }

    pub(super) fn file_descriptor_metrics(&self) -> crate::file_descriptors::FileDescriptorMetrics {
        self.project_files.metrics()
    }
    pub(super) fn open(
        path: &Path,
        durability: DurabilityPolicy,
        replay_config: WalReplayConfig,
    ) -> Result<Self> {
        if replay_config.max_graph_manifest_open_bytes == 0 {
            return Err(HawDBError::Storage(
                "max_graph_manifest_open_bytes must be non-zero".to_string(),
            ));
        }
        fs::create_dir_all(path)?;
        Self::open_existing(
            path,
            durability,
            DurableStoreOpenOptions {
                read_only: false,
                initialize_if_empty: true,
                load_rebuildable_artifacts: true,
                segment_cache_capacity_bytes: replay_config.segment_cache_capacity_bytes,
                max_graph_manifest_open_bytes: replay_config.max_graph_manifest_open_bytes,
                max_wal_bytes: replay_config.max_bytes,
                max_record_bytes: replay_config.max_record_bytes,
                max_batch_operations: replay_config.max_batch_operations,
                checkpoint_generation_retention: replay_config.checkpoint_generation_retention,
                disk_capacity_policy: replay_config.disk_capacity_policy,
                automatic_tail_repair: (replay_config.recovery_mode
                    == hawdb_storage::config::RecoveryMode::AutoRepairTornTail)
                    .then_some(replay_config),
                immutable_object_root: None,
                relational_only_v9_recovery: false,
                derived_repair: false,
            },
        )
    }

    pub(super) fn open_existing_only(
        path: &Path,
        durability: DurabilityPolicy,
        replay_config: WalReplayConfig,
    ) -> Result<Self> {
        Self::validate_read_only_path(path)?;
        Self::open_existing(
            path,
            durability,
            DurableStoreOpenOptions {
                read_only: true,
                initialize_if_empty: false,
                load_rebuildable_artifacts: !replay_config.relational_only_v9_recovery,
                disk_capacity_policy: None,
                automatic_tail_repair: None,
                segment_cache_capacity_bytes: replay_config.segment_cache_capacity_bytes,
                max_graph_manifest_open_bytes: replay_config.max_graph_manifest_open_bytes,
                max_wal_bytes: replay_config.max_bytes,
                max_record_bytes: replay_config.max_record_bytes,
                max_batch_operations: replay_config.max_batch_operations,
                checkpoint_generation_retention: CheckpointGenerationRetention::default(),
                immutable_object_root: None,
                relational_only_v9_recovery: replay_config.relational_only_v9_recovery,
                derived_repair: false,
            },
        )
    }

    pub(super) fn validate_read_only_path(path: &Path) -> Result<()> {
        if !path.exists() {
            return Err(HawDBError::Storage(format!(
                "read-only database path does not exist: {}",
                path.display()
            )));
        }
        if !path.is_dir() {
            return Err(HawDBError::Storage(format!(
                "read-only database path is not a directory: {}",
                path.display()
            )));
        }
        Ok(())
    }

    pub(super) fn open_for_derived_repair(
        path: &Path,
        durability: DurabilityPolicy,
        segment_cache_capacity_bytes: u64,
        max_graph_manifest_open_bytes: u64,
        max_wal_bytes: Option<u64>,
        max_record_bytes: Option<usize>,
        max_batch_operations: Option<usize>,
    ) -> Result<Self> {
        if !path.is_dir() {
            return Err(HawDBError::Storage(format!(
                "derived repair database path is not a directory: {}",
                path.display()
            )));
        }
        Self::open_existing(
            path,
            durability,
            DurableStoreOpenOptions {
                read_only: true,
                initialize_if_empty: false,
                load_rebuildable_artifacts: false,
                disk_capacity_policy: None,
                automatic_tail_repair: None,
                segment_cache_capacity_bytes,
                max_graph_manifest_open_bytes,
                max_wal_bytes,
                max_record_bytes,
                max_batch_operations,
                checkpoint_generation_retention: CheckpointGenerationRetention::default(),
                immutable_object_root: None,
                relational_only_v9_recovery: false,
                derived_repair: true,
            },
        )
    }

    fn open_existing(
        path: &Path,
        durability: DurabilityPolicy,
        options: DurableStoreOpenOptions,
    ) -> Result<Self> {
        Self::open_existing_with_artifacts(path, path, durability, options, None)
    }

    pub(super) fn open_branch_runtime(
        runtime_path: &Path,
        artifact_path: &Path,
        immutable_object_root: &Path,
        durability: DurabilityPolicy,
        replay_config: WalReplayConfig,
        read_only: bool,
        load_rebuildable_artifacts: bool,
    ) -> Result<Self> {
        let mut options =
            Self::branch_runtime_open_options(read_only, load_rebuildable_artifacts, replay_config);
        options.immutable_object_root = Some(immutable_object_root.to_path_buf());
        let mut store = Self::open_existing_with_artifacts(
            runtime_path,
            artifact_path,
            durability,
            options,
            None,
        )?;
        // Recovery may persist row-delta artifacts only for a writable owner;
        // a read-only admission keeps recovered state in memory (#2029).
        store.recovery_artifact_writes_allowed = !read_only;
        Ok(store)
    }

    /// Opens a read-only branch runtime without mounting it on disk (#2029).
    ///
    /// The sealed root's manifest is supplied from the immutable object store
    /// and the admission's branch lease excludes every other owner, so the
    /// disposable `runtime/` directory is neither recreated nor locked, and
    /// recovery never persists artifacts: replayed state stays in memory.
    pub(super) fn open_branch_runtime_read_only(
        runtime_path: &Path,
        artifact_path: &Path,
        immutable_object_root: &Path,
        durability: DurabilityPolicy,
        replay_config: WalReplayConfig,
        load_rebuildable_artifacts: bool,
        mount: ReadOnlyBranchMount,
    ) -> Result<Self> {
        let mut options =
            Self::branch_runtime_open_options(true, load_rebuildable_artifacts, replay_config);
        options.immutable_object_root = Some(immutable_object_root.to_path_buf());
        Self::open_existing_with_artifacts(
            runtime_path,
            artifact_path,
            durability,
            options,
            Some(mount),
        )
    }

    fn branch_runtime_open_options(
        read_only: bool,
        load_rebuildable_artifacts: bool,
        replay_config: WalReplayConfig,
    ) -> DurableStoreOpenOptions {
        DurableStoreOpenOptions {
            read_only,
            initialize_if_empty: false,
            load_rebuildable_artifacts,
            segment_cache_capacity_bytes: replay_config.segment_cache_capacity_bytes,
            max_graph_manifest_open_bytes: replay_config.max_graph_manifest_open_bytes,
            max_wal_bytes: replay_config.max_bytes,
            max_record_bytes: replay_config.max_record_bytes,
            max_batch_operations: replay_config.max_batch_operations,
            checkpoint_generation_retention: replay_config.checkpoint_generation_retention,
            disk_capacity_policy: replay_config.disk_capacity_policy,
            automatic_tail_repair: None,
            immutable_object_root: None,
            relational_only_v9_recovery: replay_config.relational_only_v9_recovery,
            derived_repair: false,
        }
    }

    fn open_existing_with_artifacts(
        path: &Path,
        artifact_path: &Path,
        durability: DurabilityPolicy,
        options: DurableStoreOpenOptions,
        read_only_mount: Option<ReadOnlyBranchMount>,
    ) -> Result<Self> {
        let DurableStoreOpenOptions {
            read_only,
            initialize_if_empty,
            load_rebuildable_artifacts,
            segment_cache_capacity_bytes,
            max_graph_manifest_open_bytes,
            max_wal_bytes,
            max_record_bytes,
            max_batch_operations,
            checkpoint_generation_retention,
            automatic_tail_repair,
            disk_capacity_policy,
            immutable_object_root,
            relational_only_v9_recovery,
            derived_repair,
        } = options;
        if relational_only_v9_recovery && !read_only {
            return Err(HawDBError::Semantic(
                "relational-only v9 recovery requires a read-only store".to_string(),
            ));
        }
        if max_graph_manifest_open_bytes == 0 {
            return Err(HawDBError::Storage(
                "max_graph_manifest_open_bytes must be non-zero".to_string(),
            ));
        }
        let project_files = crate::file_descriptors::ProjectFileDescriptors::registered(path)?;
        let manifest_path = path.join(MANIFEST_FILE);
        let (directory_lease, preloaded_manifest) = match read_only_mount {
            // An unmounted read-only runtime has no private files to inspect.
            Some(mount) => (mount.branch_lease, Some(mount.manifest)),
            None => {
                let lease = if relational_only_v9_recovery {
                    DatabaseDirectoryLease::acquire_read_only(path)
                } else if read_only && !derived_repair {
                    DatabaseDirectoryLease::acquire_read_only_requiring_lock(path)
                } else {
                    DatabaseDirectoryLease::acquire(path)
                }
                .map_err(HawDBError::from_storage_error)?;
                if load_rebuildable_artifacts {
                    derived_repair::reject_pending_derived_artifact_repair(path)?;
                }
                (Arc::new(lease), None)
            }
        };
        let wal_tail_repair = match automatic_tail_repair {
            Some(config) => doctor::resume_automatic_wal_tail_repair_locked(path, config)?,
            None if preloaded_manifest.is_some() => None,
            None => {
                doctor::reject_pending_wal_doctor_repair(path)?;
                None
            }
        };
        let manifest = if let Some(manifest) = preloaded_manifest {
            manifest
        } else if fs::try_exists(&manifest_path)? {
            DurableManifest::load(&manifest_path)?
        } else if has_storage_artifacts(path)? {
            return Err(HawDBError::Storage(
                "database has storage artifacts but no durable manifest".to_string(),
            ));
        } else if initialize_if_empty {
            let manifest = DurableManifest::initial_generation();
            manifest.write(&manifest_path)?;
            manifest
        } else {
            return Err(HawDBError::Storage(
                "read-only database directory has no durable manifest".to_string(),
            ));
        };
        manifest.validate()?;
        let checkpoint_path = manifest.checkpoint_path(artifact_path);
        let wal_path = manifest.wal_path(path);
        let wal_bytes = match fs::metadata(&wal_path) {
            Ok(metadata) => metadata.len(),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => 0,
            Err(error) => return Err(error.into()),
        };
        let segment_cache = Arc::new(SegmentCache::new(segment_cache_capacity_bytes));
        let store_id = store_id_for_path(artifact_path)?;
        let mut graph_manifest_budget = GraphManifestOpenBudget::new(max_graph_manifest_open_bytes);
        let mut skipped_v9_graph_format_error = None;
        let canonical_segments = match load_published_canonical_segments(
            artifact_path,
            immutable_object_root.as_deref(),
            manifest,
            Arc::clone(&segment_cache),
            store_id,
            &mut graph_manifest_budget,
            read_only,
        ) {
            Ok(_) if relational_only_v9_recovery => None,
            Ok(segments) => segments,
            Err(error) if relational_only_v9_recovery => {
                if let Some(format_error) =
                    artifacts::planned_v9_graph_checkpoint_format_error(&error)
                {
                    skipped_v9_graph_format_error = Some(format_error);
                    None
                } else {
                    return Err(error);
                }
            }
            Err(error) => return Err(error),
        };
        let canonical_adjacency = if relational_only_v9_recovery {
            match load_published_canonical_adjacency(
                artifact_path,
                manifest,
                Arc::clone(&segment_cache),
                store_id,
                &mut graph_manifest_budget,
            ) {
                Ok(_) => None,
                Err(error) => {
                    if let Some(format_error) =
                        artifacts::planned_v9_graph_checkpoint_format_error(&error)
                    {
                        skipped_v9_graph_format_error.get_or_insert(format_error);
                        None
                    } else {
                        return Err(error);
                    }
                }
            }
        } else {
            load_rebuildable_artifacts
                .then(|| {
                    load_published_canonical_adjacency(
                        artifact_path,
                        manifest,
                        Arc::clone(&segment_cache),
                        store_id,
                        &mut graph_manifest_budget,
                    )
                })
                .transpose()?
                .flatten()
        };
        let persistent_property_projection = (load_rebuildable_artifacts
            && !relational_only_v9_recovery)
            .then(|| {
                load_published_property_projection(
                    artifact_path,
                    manifest,
                    Arc::clone(&segment_cache),
                    store_id,
                    &mut graph_manifest_budget,
                )
            })
            .transpose()?
            .flatten();
        if let (Some(canonical), Some(adjacency)) = (&canonical_segments, &canonical_adjacency)
            && canonical.manifest().relationship_count != adjacency.relationship_count()
        {
            return Err(HawDBError::Storage(
                "canonical adjacency relationship count does not match canonical segments"
                    .to_string(),
            ));
        }
        let mut source_scan_reader = FileSegmentRangeReader::new().with_cache(
            Arc::clone(&segment_cache),
            store_id,
            ManifestGeneration(manifest.checkpoint_epoch),
        );
        source_scan_reader.register(
            source_scan::SOURCE_SCAN_ARTIFACT_ID,
            artifact_path.join(source_scan::SOURCE_SCAN_PAYLOAD_FILE),
        );
        Ok(Self {
            project_files,
            _directory_lease: directory_lease,
            branch_runtime: None,
            allocation_project: None,
            recovery_artifact_writes_allowed: !read_only,
            root_path: artifact_path.to_path_buf(),
            checkpoint_path,
            manifest_path,
            projected_graphs_path: artifact_path.join(PROJECTED_GRAPHS_FILE),
            stable_id_mapping_path: artifact_path.join(STABLE_ID_MAPPING_FILE),
            wal_path,
            wal_append_file: None,
            wal_append_owner: None,
            #[cfg(test)]
            wal_append_open_count: 0,
            checkpoint_encoded_len: manifest.checkpoint_encoded_len,
            checkpoint_encoded_checksum: manifest.checkpoint_encoded_checksum,
            checkpoint_encoded_sha256: manifest.checkpoint_encoded_sha256,
            relational_checkpoint_encoded_len: None,
            relational_checkpoint_encoded_checksum: None,
            relational_checkpoint_encoded_sha256: None,
            previous_graph_generation: None,
            previous_adjacency_generation: None,
            previous_property_projection_generation: None,
            graph_artifact_generation: manifest
                .graph_generation()
                .unwrap_or(manifest.checkpoint_epoch),
            graph_artifact_source_commit_epoch: manifest.graph_source_commit_epoch(),
            property_projection_generation: manifest.property_projection_generation(),
            property_projection_source_commit_epoch: manifest
                .property_projection_manifest_encoded_len
                .is_some()
                .then(|| manifest.property_projection_source_commit_epoch()),
            checkpoint_graph_catalog: None,
            canonical_manifest_encoded_len: manifest.canonical_manifest_encoded_len,
            canonical_manifest_encoded_checksum: manifest.canonical_manifest_encoded_checksum,
            canonical_manifest_encoded_sha256: manifest.canonical_manifest_encoded_sha256,
            checkpoint_block_manifest: manifest.checkpoint_block_manifest_reference(),
            canonical_adjacency_generation_artifacts: manifest
                .canonical_adjacency_generation_artifacts,
            property_spill_manifest_encoded_len: manifest.property_spill_manifest_encoded_len,
            property_spill_manifest_encoded_checksum: manifest
                .property_spill_manifest_encoded_checksum,
            property_spill_manifest_encoded_sha256: manifest.property_spill_manifest_encoded_sha256,
            property_projection_manifest_encoded_len: manifest
                .property_projection_manifest_encoded_len,
            property_projection_manifest_encoded_checksum: manifest
                .property_projection_manifest_encoded_checksum,
            property_projection_manifest_encoded_sha256: manifest
                .property_projection_manifest_encoded_sha256,
            relational_row_generation_artifacts: manifest.relational_row_generation_artifacts,
            relational_row_dir_chunked: None,
            relational_overflow_generation_artifacts: manifest
                .relational_overflow_generation_artifacts,
            relational_index_generation_artifacts: manifest.relational_index_generation_artifacts,
            append_generation_artifacts: manifest.append_generation_artifacts,
            wal_generation: manifest.wal_generation,
            checkpoint_epoch: manifest.checkpoint_epoch,
            checkpoint_commit_epoch: manifest.checkpoint_commit_epoch,
            oldest_reader_commit_epoch: manifest.oldest_reader_commit_epoch,
            safe_reclaim_commit_epoch: manifest.safe_reclaim_commit_epoch,
            wal_replay_start_lsn: manifest.wal_replay_start_lsn,
            next_lsn: manifest.next_lsn,
            wal_bytes,
            synced_wal_bytes: wal_bytes,
            wal_uncheckpointed_since: (wal_bytes > WAL_BINARY_FILE_HEADER_BYTES as u64)
                .then(std::time::Instant::now),
            wal_tail_repair,
            wal_payload_scratch: Vec::new(),
            wal_frame_scratch: Vec::new(),
            wal_recovery_fence: None,
            wal_commit_epoch: manifest.checkpoint_commit_epoch,
            max_wal_bytes,
            source_scan_commit_epoch: manifest.source_scan_commit_epoch,
            source_scan_descriptor_checksum: manifest.source_scan_descriptor_checksum,
            store_id,
            segment_cache,
            max_graph_manifest_open_bytes,
            canonical_segments,
            canonical_adjacency,
            persistent_property_projection,
            skipped_v9_graph_format_error,
            stable_id_mapping_reader: None,
            source_scan_reader,
            durability,
            read_only,
            checkpoint_generation_retention,
            max_record_bytes,
            max_batch_operations,
            telemetry: None,
            wal_sync_metrics: None,
            wal_sync_group: None,
            known_durable_commit_epoch: manifest.checkpoint_commit_epoch,
            wal_namespace_known_durable: false,
            generation_reclamation_debt: Arc::new(std::sync::Mutex::new(
                GenerationReclamationDebt::default(),
            )),
            property_projection_budget_refusals: Arc::default(),
            wal_free_space_probe: WalFreeSpaceProbeState::default(),
            disk_capacity_policy: Arc::new(std::sync::RwLock::new((disk_capacity_policy, 0))),
            #[cfg(test)]
            backup_capacity_sample_override: None,
            disk_capacity_monitor: Arc::default(),
            #[cfg(any(test, feature = "test-support"))]
            disk_capacity_sample_override: None,
            #[cfg(any(test, feature = "test-support"))]
            destination_capacity_sample_override: None,
        })
    }

    pub(super) fn root_path(&self) -> &Path {
        &self.root_path
    }

    pub(super) fn disk_capacity_policy(
        &self,
    ) -> Option<hawdb_storage::pressure::DiskCapacityPolicy> {
        self.disk_capacity_policy
            .read()
            .unwrap_or_else(|error| error.into_inner())
            .0
    }

    pub(super) fn disk_capacity_policy_with_generation(
        &self,
    ) -> Option<(hawdb_storage::pressure::DiskCapacityPolicy, u64)> {
        let guard = self
            .disk_capacity_policy
            .read()
            .unwrap_or_else(|error| error.into_inner());
        guard.0.map(|policy| (policy, guard.1))
    }

    pub(super) fn set_disk_capacity_policy(
        &mut self,
        policy: Option<hawdb_storage::pressure::DiskCapacityPolicy>,
    ) {
        let mut guard = self
            .disk_capacity_policy
            .write()
            .unwrap_or_else(|error| error.into_inner());
        let generation = self.disk_capacity_monitor.reset();
        *guard = (policy, generation);
        drop(guard);
        self.wal_free_space_probe.last_available_bytes = None;
    }

    pub(super) fn set_disk_capacity_observer(
        &self,
        observer: Option<Arc<dyn hawdb_storage::pressure::DiskCapacityObserver>>,
    ) {
        self.disk_capacity_monitor.set_observer(observer);
    }

    pub(super) fn reserve_branch_admission_resources(
        &self,
        minimum: usize,
    ) -> Result<crate::file_descriptors::DescriptorReservation> {
        self.project_files
            .reserve_admission(minimum)
            .map_err(HawDBError::from_storage_error)
    }

    pub(super) fn retain_admitted_runtime(
        &self,
    ) -> Arc<crate::file_descriptors::AdmittedRuntimeOwner> {
        self.project_files.retain_admitted_runtime()
    }

    pub(super) fn manifest_path(&self) -> &Path {
        &self.manifest_path
    }

    pub(super) fn next_checkpoint_generation(&self) -> Result<u64> {
        // Sealing can advance the active WAL before branch admission. A
        // checkpoint candidate must never replace that acknowledged prefix.
        let mut generation = self
            .checkpoint_epoch
            .max(self.wal_generation)
            .checked_add(1)
            .ok_or_else(|| HawDBError::Storage("checkpoint generation overflow".to_string()))?;
        let branch_directory = self
            .branch_runtime
            .as_ref()
            .and_then(|branch| branch.head_path().parent());
        // Interrupted candidates are evidence, not reusable WAL names. Bound
        // discovery per attempt; maintenance must resolve a larger backlog.
        for _ in 0..256 {
            let preparation_path = self
                .root_path
                .join(format!(".checkpoint.{generation}.prepare"));
            let preparation_exists = match fs::symlink_metadata(&preparation_path) {
                Ok(metadata) if metadata.is_dir() => true,
                Ok(_) => {
                    // Only a directory can be an owned preparation. An
                    // unexpected file or link is an operational obstruction,
                    // not another candidate to silently allocate around.
                    return Err(HawDBError::Storage(format!(
                        "checkpoint preparation namespace is not a directory: {}",
                        preparation_path.display()
                    )));
                }
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => false,
                Err(error) => return Err(error.into()),
            };
            let wal_exists = match branch_directory {
                Some(directory) => fs::try_exists(
                    directory.join(crate::artifact_files::wal_generation_file(generation)),
                )?,
                None => false,
            };
            if !preparation_exists && !wal_exists {
                return Ok(generation);
            }
            generation = generation
                .checked_add(1)
                .ok_or_else(|| HawDBError::Storage("checkpoint generation overflow".into()))?;
        }
        Err(HawDBError::Storage(
            "checkpoint generation discovery exceeded its bounded orphan probe budget".into(),
        ))
    }

    pub(super) fn defer_generation_reclamation(&self) {
        // Preserve already measured file/byte debt when execution admission
        // postpones the next scan. Unknown work is explicitly retry-required.
        let mut debt = self
            .generation_reclamation_debt
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        debt.retry_required = true;
        debt.objects.retry_required = true;
    }

    pub(super) fn generation_reclamation_debt(&self) -> GenerationReclamationDebt {
        *self
            .generation_reclamation_debt
            .lock()
            .unwrap_or_else(|error| error.into_inner())
    }

    pub(super) fn store_id(&self) -> StoreId {
        self.store_id
    }

    pub(super) const fn graph_manifest_open_budget_bytes(&self) -> u64 {
        self.max_graph_manifest_open_bytes
    }

    #[cfg(test)]
    pub(super) fn set_graph_manifest_open_budget_bytes(&mut self, max_bytes: u64) {
        self.max_graph_manifest_open_bytes = max_bytes;
    }

    pub(super) fn graph_manifest_encoded_bytes(&self) -> u64 {
        [
            self.canonical_manifest_encoded_len,
            self.canonical_adjacency_generation_artifacts
                .map(|binding| binding.descriptor_root_artifact.encoded_len),
            self.property_spill_manifest_encoded_len,
            self.property_projection_manifest_encoded_len,
        ]
        .into_iter()
        .flatten()
        .fold(0u64, u64::saturating_add)
    }

    fn admit_graph_manifest_artifacts(
        &self,
        artifacts: &CheckpointManifestArtifacts,
    ) -> Result<()> {
        let mut budget = GraphManifestOpenBudget::new(self.max_graph_manifest_open_bytes);
        let adjacency_root = artifacts
            .canonical_adjacency
            .generation
            .descriptor_root_artifact;
        for (artifact, metadata, format_max_bytes) in [
            (
                "canonical manifest",
                artifacts.canonical_manifest,
                CANONICAL_MANIFEST_MAX_BYTES,
            ),
            (
                "property spill manifest",
                artifacts.property_spill_manifest,
                PROPERTY_SPILL_MANIFEST_MAX_BYTES,
            ),
            (
                "canonical adjacency descriptor root",
                DurableArtifactMetadata {
                    encoded_len: adjacency_root.encoded_len,
                    encoded_checksum: u64::from(adjacency_root.encoded_crc32c),
                    encoded_sha256: adjacency_root.encoded_sha256,
                },
                GraphDescriptorTreeBuildConfig::default()
                    .max_root_bytes
                    .get() as u64,
            ),
            (
                "property projection manifest",
                artifacts.property_projection_manifest,
                PROPERTY_PROJECTION_MANIFEST_MAX_BYTES,
            ),
        ] {
            admit_graph_manifest_binding(
                metadata.encoded_len,
                format_max_bytes,
                artifact,
                &mut budget,
            )?;
        }
        Ok(())
    }
}

#[cfg(test)]
thread_local! {
    pub(in crate::store) static AFTER_CAPTURED_WAL_APPEND_OPEN: std::cell::RefCell<Option<Box<dyn FnOnce()>>> = const {
        std::cell::RefCell::new(None)
    };
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::RecoveryMode;
    use crate::schema::Catalog;
    use crate::store::GraphStore;
    use hawdb_core::Value;
    use std::collections::BTreeMap;
    use std::time::{SystemTime, UNIX_EPOCH};

    #[test]
    fn derived_repair_keeps_exclusive_lease_and_excludes_read_only_open() {
        let nonce = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let path = std::env::temp_dir().join(format!(
            "hawdb-derived-repair-lock-{}-{nonce}",
            std::process::id()
        ));
        std::fs::create_dir_all(&path).unwrap();
        {
            let mut catalog = Catalog::default();
            let mut store = GraphStore::open(&path, &mut catalog).unwrap();
            store
                .create_node(
                    &mut catalog,
                    "Record",
                    BTreeMap::from([("id".into(), Value::Int(7))]),
                )
                .unwrap();
            store.checkpoint(&catalog).unwrap();
        }

        let replay = WalReplayConfig {
            recovery_mode: RecoveryMode::Strict,
            ..WalReplayConfig::default()
        };
        let _project_files = doctor::repair_file_descriptors(&path).unwrap();
        let repair_store = DurableStore::open_for_derived_repair(
            &path,
            DurabilityPolicy::default(),
            replay.segment_cache_capacity_bytes,
            replay.max_graph_manifest_open_bytes,
            replay.max_bytes,
            replay.max_record_bytes,
            replay.max_batch_operations,
        )
        .unwrap();
        assert!(
            repair_store._directory_lease.is_writable(),
            "derived repair must hold a writable exclusive directory lease"
        );
        let mut reader_catalog = Catalog::default();
        let err = GraphStore::open_read_only_with_durability_and_replay_config(
            &path,
            &mut reader_catalog,
            DurabilityPolicy::default(),
            replay,
        )
        .unwrap_err();
        assert!(
            err.to_string().contains("already open"),
            "ordinary read-only open must be rejected during derived repair, got: {err}"
        );
        drop(repair_store);
        std::fs::remove_dir_all(path).unwrap();
    }
}
