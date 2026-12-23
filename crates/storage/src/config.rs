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

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum DurabilityPolicy {
    /// Flush complete transaction WAL records to the operating system before
    /// acknowledging writes, without synchronizing each commit to storage.
    /// Power loss may discard recent acknowledged transactions. Successful
    /// checkpoint/seal boundaries synchronize covered writes; branch namespace
    /// and head publication retain their required durability barriers.
    /// Starting a new relaxed WAL interval may synchronize recovery metadata.
    SyncOnCheckpoint,
    /// Synchronize transaction recovery dependencies before acknowledging a
    /// commit. Grouped commits wait for their shared durability barrier.
    #[default]
    SyncOnEveryWrite,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum RecoveryMode {
    Strict,
    /// Repair physically incomplete tails and fenced unsynchronized suffixes.
    /// Discarded bytes and an identity-bound audit are durable before truncation.
    /// Read-only opens must explicitly select Strict.
    #[default]
    AutoRepairTornTail,
    /// Legacy report value; database open rejects this mode.
    DoctorRepairTornTail,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum DurableCompression {
    #[default]
    Zstd,
}

/// Physical checkpoint generations retained after a successful publication.
///
/// The default keeps one previous generation as a rollback and damage-recovery
/// fallback. Space-constrained hosts may select [`Self::CurrentOnly`]; the
/// post-publication sweep then reclaims every unpinned generation below the
/// selected one, including the superseded WAL and graph bundles. Reader pins
/// always win over this policy.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum CheckpointGenerationRetention {
    /// Keep the selected generation and its immediate predecessor.
    #[default]
    CurrentAndPrevious,
    /// Keep only the selected generation when no reader pins an older one.
    CurrentOnly,
}

impl CheckpointGenerationRetention {
    pub const fn retains_previous(self) -> bool {
        matches!(self, Self::CurrentAndPrevious)
    }
}

pub const DEFAULT_MAX_WAL_REPLAY_ENTRIES: usize = 1_000_000;
pub const DEFAULT_MAX_WAL_REPLAY_BYTES: u64 = 1024 * 1024 * 1024;
pub const DEFAULT_MAX_BRANCH_SEALED_WAL_INTERVALS: usize = 256;
pub const DEFAULT_MAX_WAL_QUARANTINE_BYTES: u64 = DEFAULT_MAX_WAL_REPLAY_BYTES;
pub const DEFAULT_MAX_WAL_RECORD_BYTES: usize = 16 * 1024 * 1024;
pub const DEFAULT_MAX_WAL_BATCH_OPERATIONS: usize = 100_000;
pub const DEFAULT_MAX_CHECKPOINT_ENCODED_BYTES: u64 = 1024 * 1024 * 1024 * 1024;
pub const DEFAULT_MAX_CHECKPOINT_DECODED_BYTES: u64 = 4 * 1024 * 1024 * 1024 * 1024;
pub const DEFAULT_SEGMENT_CACHE_CAPACITY_BYTES: u64 = 256 * 1024 * 1024;
/// Aggregate encoded graph-manifest bytes admitted during one database open.
///
/// Graph payload pages remain demand-paged. This separate bound prevents the
/// non-evictable descriptor manifests from consuming the storage cache or the
/// process memory budget before a query is admitted.
pub const DEFAULT_MAX_GRAPH_MANIFEST_OPEN_BYTES: u64 = 64 * 1024 * 1024;
/// Automatic residency crossover in encoded canonical checkpoint bytes.
///
/// Format v10 compact canonical segments are roughly 2x smaller on disk than v9
/// for the same in-memory graph, so 32 MiB keeps the materialized RAM crossover
/// comparable to v9's 64 MiB default.
pub const DEFAULT_AUTO_MATERIALIZE_CHECKPOINT_BYTES: u64 = 32 * 1024 * 1024;
pub const DEFAULT_MAX_OUT_OF_CORE_DELTA_BYTES: u64 = 256 * 1024 * 1024;

/// Canonical checkpoint representation selected for new generations.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum CheckpointBlockMode {
    /// One monolithic canonical segment artifact per generation.
    #[default]
    Monolithic,
    /// One immutable block per stable canonical segment; unchanged blocks can
    /// be shared across generations.
    Block,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum StorageResidencyMode {
    #[default]
    Auto,
    Materialized,
    OutOfCore,
}

/// Selects the relational-index implementation used by one database handle.
///
/// Persistent index publication and demand-paged reads advance together
/// through this state machine. Keeping them in one mode prevents callers from
/// selecting a reader that can never have a published generation.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum RelationalIndexMode {
    /// Keep materialized relational indexes as the only serving path.
    #[default]
    Materialized,
    /// Publish and recover persistent index generations without serving reads.
    Shadow,
    /// Publish persistent generations and use them for eligible SQL reads.
    DemandPaged,
    /// Require a current persistent view for SQL reads and constraint checks.
    ///
    /// This mode is deliberately opt-in. Missing, stale, corrupt, or
    /// admission-unavailable required indexes fail closed instead of falling
    /// back to materialized postings.
    Authoritative,
}

impl RelationalIndexMode {
    pub const fn publishes_persistent_indexes(self) -> bool {
        !matches!(self, Self::Materialized)
    }

    pub const fn serves_demand_paged_reads(self) -> bool {
        matches!(self, Self::DemandPaged | Self::Authoritative)
    }

    pub const fn requires_authoritative_indexes(self) -> bool {
        matches!(self, Self::Authoritative)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct WalReplayConfig {
    /// Descriptor capacity target for the canonical project. Native Unix
    /// observes OS capacity and can install a smaller effective target.
    pub max_open_files: usize,
    /// Enforce foreground descriptor capacity. Internal I/O is always non-strict.
    pub strict_capacity_limit: bool,
    /// Optional volume-percentage admission policy. No disk space is allocated.
    /// None retains only the existing operation-specific space checks.
    pub disk_capacity_policy: Option<hawdb_storage::pressure::DiskCapacityPolicy>,
    pub recovery_mode: RecoveryMode,
    pub max_entries: Option<usize>,
    pub max_bytes: Option<u64>,
    /// Sealed generations admitted before checkpoint compaction is required.
    /// This bounds metadata/file-open work independently of replay byte/entry
    /// limits and applies before branch materialization or WAL replay.
    pub max_branch_sealed_wal_intervals: usize,
    /// Maximum aggregate bytes retained under the automatic corrupt-WAL
    /// quarantine directory. A corrupt WAL larger than this bound remains in
    /// place and is not copied.
    pub max_quarantine_bytes: u64,
    pub max_record_bytes: Option<usize>,
    pub max_batch_operations: Option<usize>,
    pub max_checkpoint_encoded_bytes: Option<u64>,
    pub max_checkpoint_decoded_bytes: Option<u64>,
    pub segment_cache_capacity_bytes: u64,
    pub max_graph_manifest_open_bytes: u64,
    pub residency_mode: StorageResidencyMode,
    pub auto_materialize_checkpoint_bytes: u64,
    pub max_out_of_core_delta_bytes: Option<u64>,
    /// Derived columnar shadow double-write: checkpoints additionally
    /// publish a column-group catalog under `column-groups/` and recovery
    /// validates it. Off by default; reads are never served from the shadow.
    pub graph_columnar_shadow_checkpoint: bool,
    /// Persistent relational-index publication and read activation mode.
    pub relational_index_mode: RelationalIndexMode,
    /// Live overlay bounds for authoritative relational index capture and admission.
    pub relational_index_live_limits: crate::relational::RelationalIndexChangeCaptureLimits,
    /// Checkpoint generations retained after publication. Reader pins still
    /// protect every generation a live snapshot can reference.
    pub checkpoint_generation_retention: CheckpointGenerationRetention,
    /// Canonical checkpoint representation for new generations. A generation
    /// already bound to a block manifest keeps the block layout on reopen.
    pub checkpoint_block_mode: CheckpointBlockMode,
    /// Strictly read-only recovery opt-in that tolerates planned format-v9
    /// graph checkpoint artifacts (canonical segments, canonical adjacency,
    /// and checkpoint blocks) while still validating the outer manifest,
    /// relational artifacts, and WAL integrity and replaying non-graph WAL
    /// records in memory. Requires read-only open with `RecoveryMode::Strict`.
    pub relational_only_v9_recovery: bool,
    /// Opt-in capture of relationship mutation identities for the optional v2
    /// edge search projection changefeed. Off by default.
    pub capture_relationship_search_changes: bool,
    /// Per-commit key and byte limits for optional v2 relationship change capture.
    pub relationship_change_capture_limits: crate::projection::RelationshipChangeCaptureLimits,
}

impl Default for WalReplayConfig {
    fn default() -> Self {
        Self {
            max_open_files: crate::file_descriptors::DEFAULT_MAX_OPEN_FILES,
            strict_capacity_limit: false,
            disk_capacity_policy: None,
            recovery_mode: RecoveryMode::default(),
            max_entries: Some(DEFAULT_MAX_WAL_REPLAY_ENTRIES),
            max_bytes: Some(DEFAULT_MAX_WAL_REPLAY_BYTES),
            max_branch_sealed_wal_intervals: DEFAULT_MAX_BRANCH_SEALED_WAL_INTERVALS,
            max_quarantine_bytes: DEFAULT_MAX_WAL_QUARANTINE_BYTES,
            max_record_bytes: Some(DEFAULT_MAX_WAL_RECORD_BYTES),
            max_batch_operations: Some(DEFAULT_MAX_WAL_BATCH_OPERATIONS),
            max_checkpoint_encoded_bytes: Some(DEFAULT_MAX_CHECKPOINT_ENCODED_BYTES),
            max_checkpoint_decoded_bytes: Some(DEFAULT_MAX_CHECKPOINT_DECODED_BYTES),
            segment_cache_capacity_bytes: DEFAULT_SEGMENT_CACHE_CAPACITY_BYTES,
            max_graph_manifest_open_bytes: DEFAULT_MAX_GRAPH_MANIFEST_OPEN_BYTES,
            residency_mode: StorageResidencyMode::Auto,
            auto_materialize_checkpoint_bytes: DEFAULT_AUTO_MATERIALIZE_CHECKPOINT_BYTES,
            max_out_of_core_delta_bytes: Some(DEFAULT_MAX_OUT_OF_CORE_DELTA_BYTES),
            graph_columnar_shadow_checkpoint: false,
            relational_index_mode: RelationalIndexMode::default(),
            relational_index_live_limits:
                crate::relational::RelationalIndexChangeCaptureLimits::default(),
            checkpoint_generation_retention: CheckpointGenerationRetention::default(),
            checkpoint_block_mode: CheckpointBlockMode::default(),
            relational_only_v9_recovery: false,
            capture_relationship_search_changes: false,
            relationship_change_capture_limits:
                crate::projection::RelationshipChangeCaptureLimits::default(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn defaults_are_bounded_and_recoverable() {
        assert_eq!(
            DurabilityPolicy::default(),
            DurabilityPolicy::SyncOnEveryWrite
        );
        assert_eq!(RecoveryMode::default(), RecoveryMode::AutoRepairTornTail);
        assert_eq!(DurableCompression::default(), DurableCompression::Zstd);
        assert_eq!(
            RelationalIndexMode::default(),
            RelationalIndexMode::Materialized
        );
        assert!(!RelationalIndexMode::Materialized.publishes_persistent_indexes());
        assert!(!RelationalIndexMode::Materialized.serves_demand_paged_reads());
        assert!(RelationalIndexMode::Shadow.publishes_persistent_indexes());
        assert!(!RelationalIndexMode::Shadow.serves_demand_paged_reads());
        assert!(RelationalIndexMode::DemandPaged.publishes_persistent_indexes());
        assert!(RelationalIndexMode::DemandPaged.serves_demand_paged_reads());
        assert!(!RelationalIndexMode::DemandPaged.requires_authoritative_indexes());
        assert!(RelationalIndexMode::Authoritative.publishes_persistent_indexes());
        assert!(RelationalIndexMode::Authoritative.serves_demand_paged_reads());
        assert!(RelationalIndexMode::Authoritative.requires_authoritative_indexes());
        assert_eq!(
            CheckpointGenerationRetention::default(),
            CheckpointGenerationRetention::CurrentAndPrevious
        );
        assert!(CheckpointGenerationRetention::CurrentAndPrevious.retains_previous());
        assert!(!CheckpointGenerationRetention::CurrentOnly.retains_previous());
        let replay = WalReplayConfig::default();
        assert_eq!(replay.max_entries, Some(DEFAULT_MAX_WAL_REPLAY_ENTRIES));
        assert_eq!(replay.max_bytes, Some(DEFAULT_MAX_WAL_REPLAY_BYTES));
        assert_eq!(
            replay.max_quarantine_bytes,
            DEFAULT_MAX_WAL_QUARANTINE_BYTES
        );
        assert_eq!(replay.max_record_bytes, Some(DEFAULT_MAX_WAL_RECORD_BYTES));
        assert_eq!(
            replay.max_batch_operations,
            Some(DEFAULT_MAX_WAL_BATCH_OPERATIONS)
        );
        assert_eq!(
            replay.max_out_of_core_delta_bytes,
            Some(DEFAULT_MAX_OUT_OF_CORE_DELTA_BYTES)
        );
        assert_eq!(
            replay.max_graph_manifest_open_bytes,
            DEFAULT_MAX_GRAPH_MANIFEST_OPEN_BYTES
        );
    }
}
