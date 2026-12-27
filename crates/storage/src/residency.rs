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

//! Storage-owned residency snapshots for host resource accounting.

use crate::{
    graph_index_metrics::GraphIndexReadMetricsSnapshot,
    relational_index_view::RelationalIndexStorageResidencyReport,
};

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StorageResidencyReport {
    pub out_of_core: bool,
    pub canonical_generation: Option<u64>,
    pub canonical_artifact_bytes: u64,
    pub canonical_adjacency_artifact_bytes: u64,
    pub persistent_property_projection_artifact_bytes: u64,
    /// Catalog graph property indexes an out-of-core store cannot serve from
    /// its persistent property projection yet: they fall back to canonical
    /// scans until a checkpoint covers them. Always empty for resident
    /// stores; filled by `Database::storage_residency_report` (#2019).
    pub unserved_graph_property_indexes: Vec<UnservedGraphPropertyIndex>,
    /// Projection builds a checkpoint refused because a projection budget was
    /// exceeded, and the last refusal's reason.
    pub persistent_property_projection_budget_refusals: u64,
    pub last_persistent_property_projection_budget_refusal: Option<String>,
    pub canonical_node_count: u64,
    pub canonical_relationship_count: u64,
    pub delta_node_count: usize,
    pub delta_relationship_count: usize,
    pub node_tombstone_count: usize,
    pub relationship_tombstone_count: usize,
    pub estimated_delta_resident_bytes: u64,
    pub max_out_of_core_delta_bytes: Option<u64>,
    pub delta_within_budget: bool,
    pub checkpoint_statistics_commit_epoch: u64,
    pub checkpoint_statistics_complete: bool,
    pub checkpoint_statistics_stale: bool,
    /// Which optimizer-statistics path planning uses and how far the cached
    /// value distributions lag the committed graph (#2017).
    pub optimizer_statistics: OptimizerStatisticsMaintenanceReport,
    pub graph_manifest_open_budget_bytes: u64,
    pub graph_manifest_encoded_bytes: u64,
    pub segment_cache_capacity_bytes: u64,
    pub segment_cache_resident_bytes: u64,
    pub segment_cache_pinned_bytes: u64,
    pub segment_cache_hit_count: u64,
    pub segment_cache_miss_count: u64,
    pub segment_cache_eviction_count: u64,
    pub segment_cache_admission_rejection_count: u64,
    pub segment_cache_digest_mismatch_count: u64,
    pub graph_index_reads: GraphIndexReadMetricsSnapshot,
    /// Aggregated WAL durability barrier timings when telemetry is enabled (#2163).
    pub wal_sync: crate::telemetry::WalSyncMetricsSnapshot,
    pub relational_rows: RelationalRowStorageResidencyReport,
    pub relational_indexes: RelationalIndexStorageResidencyReport,
}

/// How planner statistics are produced for the current committed graph.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum OptimizerStatisticsPath {
    /// A small resident graph: every planning request recomputes exact
    /// statistics, bounded by `SYNC_STATISTICS_MAX_RECORDS`.
    #[default]
    SynchronousSmallGraph,
    /// Planning reads the last refreshed distributions with live counts;
    /// commits, background maintenance and checkpoints refresh them.
    Cached,
}

impl OptimizerStatisticsPath {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::SynchronousSmallGraph => "synchronous_small_graph",
            Self::Cached => "cached",
        }
    }
}

/// Full optimizer-statistics recomputations of one database, by caller site.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct OptimizerStatisticsRecomputeCounts {
    /// Recomputed while answering a planner statistics request.
    pub planning: u64,
    /// Recomputed after a committed write (bound crossing or amortized
    /// refresh of a store without background maintenance).
    pub commit: u64,
    /// Recomputed by the optimizer-statistics refresh entry that the
    /// background task drives (resident and out-of-core stores).
    pub background: u64,
    /// Recomputed while preparing a resident checkpoint.
    pub checkpoint: u64,
    /// Recomputed by an explicit synchronous refresh request.
    pub forced: u64,
}

/// Optimizer-statistics freshness evidence for health and residency reports.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct OptimizerStatisticsMaintenanceReport {
    pub path: OptimizerStatisticsPath,
    /// Committed nodes plus relationships.
    pub committed_records: u64,
    /// Commits since the cached distributions were computed.
    pub commit_lag: u64,
    /// Graph mutation operations committed since the last refresh.
    pub dirty_mutation_operations: u64,
    /// Dirty operations above which a refresh is due.
    pub refresh_dirty_operation_threshold: u64,
    pub recomputes: OptimizerStatisticsRecomputeCounts,
    /// Background refreshes refused by local QoS admission.
    pub background_refresh_refused: u64,
    /// Background refreshes skipped, without waiting, because runtime memory
    /// admission was unavailable; the next maintenance pass retries.
    pub background_refresh_skipped: u64,
    /// Background refreshes discarded because the live store changed beyond
    /// the bounded dirty-delta window or published newer statistics while
    /// computing from a read snapshot (#2033).
    pub background_refresh_discarded: u64,
    /// Database write-guard hold time of the most recent background or
    /// explicit refresh, if any ran.
    pub last_refresh_write_guard_hold: Option<std::time::Duration>,
    /// Longest write-guard hold time of any background or explicit refresh.
    pub max_refresh_write_guard_hold: std::time::Duration,
}

/// A graph property index the persistent property projection does not serve.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UnservedGraphPropertyIndex {
    pub label: String,
    /// One property, or the ordered properties of a composite index.
    pub properties: Vec<String>,
    pub kind: crate::property_projection::PersistentPropertyProjectionKind,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct RelationalRowStorageResidencyReport {
    pub serving: bool,
    pub materialized_rows_resident: bool,
    pub checkpoint_state_metadata_only: bool,
    pub materialized_row_count: usize,
    pub materialized_row_bytes: u64,
    pub logical_row_count: usize,
    pub base_generation: Option<u64>,
    pub recovery_delta_generation: Option<u64>,
    pub base_commit_epoch: Option<u64>,
    pub visible_commit_epoch: Option<u64>,
    pub root_page_count: u64,
    pub physical_generation_count: usize,
    pub allocated_page_count: u64,
    pub live_page_bytes: u64,
    /// Physical allocation referenced by the active root. Historical files held
    /// only by old reader pins or delayed cleanup are not included.
    pub allocated_page_bytes: u64,
    pub page_artifact_bytes: u64,
    pub root_descriptor_artifact_bytes: u64,
    pub root_key_artifact_bytes: u64,
    pub overflow_extent_count: u64,
    pub overflow_extent_artifact_bytes: u64,
    pub overflow_descriptor_artifact_bytes: u64,
    pub recovery_delta_runs: usize,
    pub recovery_delta_checkpoint_runs: usize,
    pub recovery_delta_checkpoint_recommended: bool,
    pub recovery_delta_entries: u64,
    pub recovery_delta_artifact_bytes: u64,
    pub live_batches: usize,
    pub live_entries: usize,
    pub live_encoded_bytes: usize,
    pub live_resident_bytes: usize,
    pub monotonic_append_attempts: u64,
    pub monotonic_append_hits: u64,
    pub monotonic_append_fallbacks: u64,
    pub monotonic_append_proven_absent_primary_keys: u64,
    /// A required relational schema checkpoint has not been published yet;
    /// the WAL remains authoritative for the schema change (#1593).
    pub schema_checkpoint_pending: bool,
    /// The last resource or budget refusal of that checkpoint, if any.
    pub schema_checkpoint_pending_reason: Option<String>,
}

impl RelationalRowStorageResidencyReport {
    pub fn canonical_artifact_bytes(&self) -> u64 {
        self.allocated_page_bytes
            .saturating_add(self.root_descriptor_artifact_bytes)
            .saturating_add(self.root_key_artifact_bytes)
            .saturating_add(self.overflow_extent_artifact_bytes)
            .saturating_add(self.overflow_descriptor_artifact_bytes)
    }
}

#[cfg(test)]
mod tests {
    use super::RelationalRowStorageResidencyReport;

    #[test]
    fn row_residency_counts_active_artifacts_only() {
        let report = RelationalRowStorageResidencyReport {
            allocated_page_bytes: 100,
            root_descriptor_artifact_bytes: 20,
            root_key_artifact_bytes: 10,
            overflow_extent_artifact_bytes: 7,
            overflow_descriptor_artifact_bytes: 3,
            ..Default::default()
        };

        assert_eq!(report.canonical_artifact_bytes(), 140);
    }
}

/// Current occupancy and limits of the in-memory write overlays a commit is
/// admitted into, for hosts that page large writes or schedule checkpoints.
///
/// A commit whose changes would push an overlay past its limit is refused
/// before its WAL append (or waits for a checkpoint drain when background
/// maintenance runs); only a checkpoint folds an overlay back into the
/// canonical base and empties it. A limit is `None` when that overlay is not
/// serving (for example the graph delta of a resident store, or the relational
/// overlays before any relational live view exists) or the store is not
/// durable. Usage and limits are read from one snapshot.
///
/// Every limit is an `Option`: `Some` is the admission limit of an overlay
/// that is serving, `None` means that overlay does not exist right now, so
/// a host must skip it rather than treat it as unlimited. The struct is
/// `#[non_exhaustive]`: later releases may add fields.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
#[non_exhaustive]
pub struct LiveOverlayReport {
    /// Whether the store keeps its canonical base out of core.
    pub out_of_core: bool,
    /// Relational row overlay: changed row versions held in memory.
    pub row_entries: u64,
    /// Limit for [`Self::row_entries`].
    pub max_row_entries: Option<u64>,
    /// Relational row overlay: resident bytes of those versions.
    pub row_resident_bytes: u64,
    /// Limit for [`Self::row_resident_bytes`].
    pub max_row_resident_bytes: Option<u64>,
    /// Row versions sealed by the previous drain that the next checkpoint
    /// also captures; they count against the row limits at checkpoint time.
    pub row_recovery_delta_entries: u64,
    /// Resident bytes of [`Self::row_recovery_delta_entries`].
    pub row_recovery_delta_resident_bytes: u64,
    /// Relational index overlay: changed index entries held in memory. The
    /// index overlay exists (and has limits) only while a relational index
    /// live view serves; otherwise index changes are not admitted against it
    /// and both index limits are `None`.
    pub index_entries: u64,
    /// Limit for [`Self::index_entries`].
    pub max_index_entries: Option<u64>,
    /// Relational index overlay: encoded bytes of those entries.
    pub index_encoded_bytes: u64,
    /// Limit for [`Self::index_encoded_bytes`].
    pub max_index_encoded_bytes: Option<u64>,
    /// Out-of-core graph delta: estimated resident bytes of graph changes
    /// not yet folded into the canonical base (0 for a resident store).
    pub graph_delta_bytes: u64,
    /// Limit for [`Self::graph_delta_bytes`].
    pub max_graph_delta_bytes: Option<u64>,
    /// WAL bytes written since the last checkpoint.
    pub wal_bytes: u64,
    /// Configured WAL byte limit.
    pub max_wal_bytes: Option<u64>,
}
