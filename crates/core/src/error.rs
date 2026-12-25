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

use crate::RuntimeCapability;
use std::fmt::{Display, Formatter};

mod disk_capacity;
pub use disk_capacity::{DiskCapacityError, DiskCapacityErrorKind, DiskCapacityRecovery};
mod resource;
pub use resource::{
    MemoryClass, ResourceBudgetError, ResourceBudgetKind, ResourceBudgetOption, ResourceBudgetScope,
};
mod transaction;
pub use transaction::{
    DeadlockWaitEdge, TransactionRetryError, TransactionRetryReason,
    GRAPH_CHANGE_COMMIT_EPOCH_CONFLICT_KEY,
};
mod storage_format;
mod storage_upgrade;
pub use storage_format::{
    parse_versioned_magic, parse_versioned_magic_with_suffix, StorageFormatError, VersionedMagic,
    APPEND_TABLE_MANIFEST_FORMAT, APPEND_TABLE_SEGMENT_FORMAT, APPEND_WAL_FORMAT,
    BRANCH_ABANDONMENT_FORMAT, BRANCH_CATALOG_FORMAT, BRANCH_HEAD_FORMAT, BRANCH_ROOT_PINS_FORMAT,
    CANONICAL_ADJACENCY_FORMAT, CANONICAL_SEGMENT_FORMAT, CHECKPOINT_BLOCK_DESCRIPTOR_FORMAT,
    CHECKPOINT_BLOCK_FORMAT, CHECKPOINT_BLOCK_MANIFEST_FORMAT, CHECKPOINT_BLOCK_TABLE_FORMAT,
    COLUMN_GROUP_FORMAT, DISKANN_ARTIFACT_FORMAT, GRAPH_DESCRIPTOR_PAGE_FORMAT,
    GRAPH_DESCRIPTOR_REF_RUN_FORMAT, IMMUTABLE_INDEX_PAGE_FORMAT, LOGICAL_DUMP_FORMAT,
    PROJECTION_GENERATION_FORMAT, PROPERTY_PROJECTION_FORMAT, PROPERTY_SPILL_FORMAT,
    RELATIONAL_CHECKPOINT_LAYOUT_FORMAT, RELATIONAL_DELTA_FORMAT, RELATIONAL_DURABLE_CODEC_FORMAT,
    RELATIONAL_INDEX_SHADOW_FORMAT, RELATIONAL_OVERFLOW_FORMAT, RELATIONAL_ROW_PAGE_FORMAT,
    RELATIONAL_SCHEMA_FORMAT, SEALED_ROOT_FORMAT, SEARCH_GENERATION_METADATA_FORMAT,
    SEARCH_POSTINGS_FORMAT, SEARCH_PROJECTION_MANIFEST_FORMAT, SEARCH_VECTOR_SEGMENT_FORMAT,
    STABLE_IDENTITY_FORMAT, STORAGE_MANIFEST_FORMAT, VECTOR_QUANTIZATION_FORMAT, WAL_FENCE_FORMAT,
    WAL_FILE_FORMAT,
};
pub use storage_upgrade::StorageUpgradeError;
mod admission;
mod checkpoint_capture;
mod out_of_core_delta;
mod relational;
mod wal_limit;
mod wal_record;
pub use admission::{RuntimeAdmissionCode, RuntimeAdmissionError, RuntimeAdmissionRefusal};
pub use checkpoint_capture::{CheckpointCaptureLimit, CheckpointCaptureLimitError};
pub use out_of_core_delta::{OutOfCoreDeltaLimitCause, OutOfCoreDeltaLimitError};
pub use relational::{find_relational_error_kind, RelationalErrorKind, RelationalErrorSurface};
pub use wal_limit::{WalLimitCause, WalLimitError};
pub use wal_record::{WalRecordLimit, WalRecordLimitError};

/// Descriptor admission failures are distinct from corrupt storage or a busy
/// branch. Project quota counts belong to one engine resource domain; OS-limit
/// failures can additionally report the process allowance when it is known.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum FileDescriptorError {
    InvalidBudget {
        limit: usize,
    },
    ConfigurationConflict {
        configured: usize,
        requested: usize,
    },
    CapacityPolicyConflict {
        configured: bool,
        requested: bool,
    },
    BudgetExceeded {
        requested: usize,
        available: usize,
        limit: usize,
    },
    OsLimit {
        requested: usize,
        os_code: Option<i32>,
        soft: Option<u64>,
        hard: Option<u64>,
    },
}

impl Display for FileDescriptorError {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::InvalidBudget { limit } => write!(formatter, "invalid file descriptor budget: {limit}"),
            Self::ConfigurationConflict { configured, requested } => write!(formatter,
                "project file descriptor budget conflict: configured {configured}, requested {requested}"),
            Self::CapacityPolicyConflict { configured, requested } => write!(formatter,
                "project strict_capacity_limit conflict: configured {configured}, requested {requested}"),
            Self::BudgetExceeded { requested, available, limit } => write!(formatter,
                "project file descriptor budget exceeded: requested {requested}, available {available}, limit {limit}"),
            Self::OsLimit { requested, os_code, soft, hard } => write!(formatter,
                "operating system file descriptor limit: requested {requested}, soft {soft:?}, hard {hard:?}, OS code {os_code:?}"),
        }
    }
}

impl std::error::Error for FileDescriptorError {}

/// The result resource whose selected read limit rejected delivery.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReadBudgetResource {
    Rows,
    PayloadBytes,
}

impl ReadBudgetResource {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Rows => "result_rows",
            Self::PayloadBytes => "result_payload_bytes",
        }
    }

    /// The `DatabaseConfig` read ceiling that bounds this resource. A
    /// per-request limit or an admitted runtime result budget can be smaller;
    /// the refusal's `limit` is the effective one.
    pub const fn budget_option(self) -> &'static str {
        match self {
            Self::Rows => "max_read_result_rows",
            Self::PayloadBytes => "max_read_result_payload_bytes",
        }
    }
}

/// Retains budget identity independently of the execution diagnostic text.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReadBudgetError {
    pub resource: ReadBudgetResource,
    pub limit: usize,
    pub message: String,
}

impl Display for ReadBudgetError {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> std::fmt::Result {
        formatter.write_str(&self.message)
    }
}

impl std::error::Error for ReadBudgetError {}

/// Why a search projection rebuild was refused before it installed anything.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SearchProjectionRebuildRefusal {
    /// The target name already exists; the rebuild writes only to a new directory.
    TargetExists,
    /// The target's parent directory does not exist.
    TargetParentMissing,
    /// The target path has no final component.
    TargetInvalid,
    /// Another entry appeared at the target name before the no-replace install.
    TargetAppeared,
    /// The built generation differs from the pinned graph scan.
    VerificationMismatch,
}

impl SearchProjectionRebuildRefusal {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::TargetExists => "target_exists",
            Self::TargetParentMissing => "target_parent_missing",
            Self::TargetInvalid => "target_invalid",
            Self::TargetAppeared => "target_appeared",
            Self::VerificationMismatch => "verification_mismatch",
        }
    }
}

/// Why an out-of-core search projection must be rebuilt from the graph before
/// it can be maintained or opened again (#2117). Not exhaustive: later
/// releases may add reasons.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum SearchProjectionRebuildReason {
    /// The projection's active manifest, which lists every segment and
    /// mutation run, is (on a read) or would become (on a publication)
    /// `manifest_bytes` long, more than the `limit_bytes` every reader
    /// admits. The files are intact; the projection has too many segments.
    ManifestLimitExceeded {
        manifest_bytes: u64,
        limit_bytes: u64,
    },
}

impl SearchProjectionRebuildReason {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::ManifestLimitExceeded { .. } => "manifest_limit_exceeded",
        }
    }
}

/// Why a metadata-only search projection epoch advance was refused before it
/// published anything. The projection keeps its previous epoch; the host can
/// fall back to an ordinary apply or catch-up.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SearchProjectionEpochAdvanceRefusal {
    /// A graph commit in the range changed something that maps to a search
    /// projection document, so the projection content may differ at the target.
    ProjectionChanged,
    /// The retained search change log does not cover the whole range: a
    /// commit in it could not be captured, or its entries were trimmed.
    ChangeLogGap,
    /// The range cannot be checked: the projection has no source epoch, or the
    /// target is beyond the graph's current commit epoch.
    RangeUnavailable,
    /// The resident projection holds changes that are not checkpointed, so its
    /// durable files do not describe the in-memory projection.
    UncheckpointedChanges,
}

impl SearchProjectionEpochAdvanceRefusal {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::ProjectionChanged => "projection_changed",
            Self::ChangeLogGap => "change_log_gap",
            Self::RangeUnavailable => "range_unavailable",
            Self::UncheckpointedChanges => "uncheckpointed_changes",
        }
    }
}

/// Which per-batch operation budget refused a search projection batch.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SearchProjectionBatchBudget {
    /// One source commit needs more changefeed operations than a change
    /// batch may select; commits are never split across batches.
    ChangeBatch,
    /// A graph delta request has more operations than its `max_operations`.
    GraphDelta,
    /// The combined projection delta, including host-derived rows, has more
    /// operations than its `max_operations` (for example
    /// `max_projection_operations_per_batch`).
    ProjectionDelta,
}

impl SearchProjectionBatchBudget {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::ChangeBatch => "change_batch",
            Self::GraphDelta => "graph_delta",
            Self::ProjectionDelta => "projection_delta",
        }
    }
}

/// The artifact a [`HawDBError::SearchProjectionIntegrity`] names. Either
/// field may be empty when the reader does not know it.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct SearchProjectionArtifact {
    /// What the artifact is (for example `segment_payload`, `lexical_block`).
    pub kind: String,
    /// The artifact's file name or path, when known.
    pub path: String,
}

/// Closed identifier for the WAL recovery step that raised
/// [`HawDBError::WalRecoveryIo`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum WalRecoveryOperation {
    OpenWalForRepair,
    TruncateWal,
    SynchronizeRepairedWal,
    SynchronizeWalDirectory,
    CreateEvidenceDirectory,
    SynchronizeDoctorDirectory,
    SynchronizeQuarantineDirectory,
    OpenWalSuffix,
    SeekWalSuffix,
    CreateSuffixEvidence,
    WriteSuffixEvidence,
    FlushSuffixEvidence,
    SynchronizeSuffixEvidence,
    PublishSuffixEvidence,
    ReopenSuffixEvidence,
    FinishSuffixEvidenceBarrier,
    SynchronizeSuffixDirectory,
    ReopenRepairedWal,
    FinishRepairedWalBarrier,
    RetirePendingAudit,
    SynchronizeRetiredAudit,
    OpenRetainedPrefix,
    OpenSuffixForValidation,
    InspectSuffixEvidence,
    ReadRetainedPrefix,
    ReadSuffixEvidence,
    CreateAuditDirectory,
    CreateAudit,
    WriteAudit,
    SynchronizeAudit,
    PublishAudit,
}

impl WalRecoveryOperation {
    /// Every WAL recovery operation in declaration order.
    pub const ALL: &'static [Self] = &[
        Self::OpenWalForRepair,
        Self::TruncateWal,
        Self::SynchronizeRepairedWal,
        Self::SynchronizeWalDirectory,
        Self::CreateEvidenceDirectory,
        Self::SynchronizeDoctorDirectory,
        Self::SynchronizeQuarantineDirectory,
        Self::OpenWalSuffix,
        Self::SeekWalSuffix,
        Self::CreateSuffixEvidence,
        Self::WriteSuffixEvidence,
        Self::FlushSuffixEvidence,
        Self::SynchronizeSuffixEvidence,
        Self::PublishSuffixEvidence,
        Self::ReopenSuffixEvidence,
        Self::FinishSuffixEvidenceBarrier,
        Self::SynchronizeSuffixDirectory,
        Self::ReopenRepairedWal,
        Self::FinishRepairedWalBarrier,
        Self::RetirePendingAudit,
        Self::SynchronizeRetiredAudit,
        Self::OpenRetainedPrefix,
        Self::OpenSuffixForValidation,
        Self::InspectSuffixEvidence,
        Self::ReadRetainedPrefix,
        Self::ReadSuffixEvidence,
        Self::CreateAuditDirectory,
        Self::CreateAudit,
        Self::WriteAudit,
        Self::SynchronizeAudit,
        Self::PublishAudit,
    ];

    /// Stable `snake_case` diagnostic identifier.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::OpenWalForRepair => "open_wal_for_repair",
            Self::TruncateWal => "truncate_wal",
            Self::SynchronizeRepairedWal => "synchronize_repaired_wal",
            Self::SynchronizeWalDirectory => "synchronize_wal_directory",
            Self::CreateEvidenceDirectory => "create_evidence_directory",
            Self::SynchronizeDoctorDirectory => "synchronize_doctor_directory",
            Self::SynchronizeQuarantineDirectory => "synchronize_quarantine_directory",
            Self::OpenWalSuffix => "open_wal_suffix",
            Self::SeekWalSuffix => "seek_wal_suffix",
            Self::CreateSuffixEvidence => "create_suffix_evidence",
            Self::WriteSuffixEvidence => "write_suffix_evidence",
            Self::FlushSuffixEvidence => "flush_suffix_evidence",
            Self::SynchronizeSuffixEvidence => "synchronize_suffix_evidence",
            Self::PublishSuffixEvidence => "publish_suffix_evidence",
            Self::ReopenSuffixEvidence => "reopen_suffix_evidence",
            Self::FinishSuffixEvidenceBarrier => "finish_suffix_evidence_barrier",
            Self::SynchronizeSuffixDirectory => "synchronize_suffix_directory",
            Self::ReopenRepairedWal => "reopen_repaired_wal",
            Self::FinishRepairedWalBarrier => "finish_repaired_wal_barrier",
            Self::RetirePendingAudit => "retire_pending_audit",
            Self::SynchronizeRetiredAudit => "synchronize_retired_audit",
            Self::OpenRetainedPrefix => "open_retained_prefix",
            Self::OpenSuffixForValidation => "open_suffix_for_validation",
            Self::InspectSuffixEvidence => "inspect_suffix_evidence",
            Self::ReadRetainedPrefix => "read_retained_prefix",
            Self::ReadSuffixEvidence => "read_suffix_evidence",
            Self::CreateAuditDirectory => "create_audit_directory",
            Self::CreateAudit => "create_audit",
            Self::WriteAudit => "write_audit",
            Self::SynchronizeAudit => "synchronize_audit",
            Self::PublishAudit => "publish_audit",
        }
    }

    /// Human-readable operation phrase preserved verbatim in [`HawDBError::WalRecoveryIo`] `Display`.
    pub const fn display_name(self) -> &'static str {
        match self {
            Self::OpenWalForRepair => "open WAL for repair",
            Self::TruncateWal => "truncate WAL",
            Self::SynchronizeRepairedWal => "synchronize repaired WAL",
            Self::SynchronizeWalDirectory => "synchronize WAL directory",
            Self::CreateEvidenceDirectory => "create evidence directory",
            Self::SynchronizeDoctorDirectory => "synchronize doctor directory",
            Self::SynchronizeQuarantineDirectory => "synchronize quarantine directory",
            Self::OpenWalSuffix => "open WAL suffix",
            Self::SeekWalSuffix => "seek WAL suffix",
            Self::CreateSuffixEvidence => "create suffix evidence",
            Self::WriteSuffixEvidence => "write suffix evidence",
            Self::FlushSuffixEvidence => "flush suffix evidence",
            Self::SynchronizeSuffixEvidence => "synchronize suffix evidence",
            Self::PublishSuffixEvidence => "publish suffix evidence",
            Self::ReopenSuffixEvidence => "reopen suffix evidence",
            Self::FinishSuffixEvidenceBarrier => "finish suffix evidence barrier",
            Self::SynchronizeSuffixDirectory => "synchronize suffix directory",
            Self::ReopenRepairedWal => "reopen repaired WAL",
            Self::FinishRepairedWalBarrier => "finish repaired WAL barrier",
            Self::RetirePendingAudit => "retire pending audit",
            Self::SynchronizeRetiredAudit => "synchronize retired audit",
            Self::OpenRetainedPrefix => "open retained prefix",
            Self::OpenSuffixForValidation => "open suffix for validation",
            Self::InspectSuffixEvidence => "inspect suffix evidence",
            Self::ReadRetainedPrefix => "read retained prefix",
            Self::ReadSuffixEvidence => "read suffix evidence",
            Self::CreateAuditDirectory => "create audit directory",
            Self::CreateAudit => "create audit",
            Self::WriteAudit => "write audit",
            Self::SynchronizeAudit => "synchronize audit",
            Self::PublishAudit => "publish audit",
        }
    }
}

impl Display for WalRecoveryOperation {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> std::fmt::Result {
        formatter.write_str(self.display_name())
    }
}

/// Not exhaustive: new variants are not breaking changes, so matches outside
/// this crate need a fallback arm (#2054).
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum HawDBError {
    Parse(String),
    Semantic(String),
    Storage(String),
    DiskCapacity(DiskCapacityError),
    /// A relational constraint violation, such as a duplicate key or a NULL
    /// in a NOT NULL column. It displays as `Storage` or `Execution` would,
    /// by `surface`; `message` is the relational text after that prefix.
    Constraint {
        surface: RelationalErrorSurface,
        message: String,
    },
    /// A relational schema refusal, such as a value of the wrong type for its
    /// column. Displays like [`HawDBError::Constraint`].
    Schema {
        surface: RelationalErrorSurface,
        message: String,
    },
    FileDescriptors(FileDescriptorError),
    StorageIntegrity(String),
    /// Recovery IO may have completed an effect; reopen to resume its audit.
    WalRecoveryIo {
        operation: WalRecoveryOperation,
        kind: std::io::ErrorKind,
        os_code: Option<i32>,
        message: String,
    },
    UnsupportedStorageFormat(StorageFormatError),
    /// Explicit open-time storage upgrade refusal or pre-upgrade backup error (#2008).
    StorageUpgrade(StorageUpgradeError),
    /// A directory publication reached the point where its result may be
    /// visible at `destination`, then failed before success was durable (for
    /// example the parent-directory sync). The destination is not a failed
    /// attempt: never remove it on the strength of this error. Reconcile it
    /// instead (docs/LOGICAL_DUMP.md, "Unknown publication outcome").
    PublishOutcomeUnknown {
        destination: std::path::PathBuf,
        message: String,
    },
    /// The operating system refused a storage operation for lack of
    /// permission (`EACCES`/`EPERM`) or because the filesystem is mounted
    /// read-only (`EROFS`), for example a write into a directory the process
    /// cannot write. `path` names the file or directory the refused
    /// operation addressed when HawDB's file layer knew it.
    ///
    /// Not retryable as-is: the same call keeps failing until the operator
    /// restores access. Hosts decide what a refusal means for their runtime;
    /// HawDB does not mark the store poisoned for it.
    StoragePermissionDenied {
        reason: StoragePermissionReason,
        path: Option<std::path::PathBuf>,
        message: String,
    },
    /// The handle refuses further writes after a storage failure left its
    /// on-disk state uncertain (#2217). Reads continue. Not retryable on this
    /// handle: close it and open the database again; a reopen recovers from
    /// the published state. Every later write on the fenced handle returns
    /// the reason of the failure that fenced it.
    ///
    /// Only rebuilding the runtime from the state published on disk clears
    /// the fence: opening the database again, or readmitting a branch from
    /// its published head. Nothing done on the fenced runtime clears it.
    StorageWritesFenced {
        reason: StorageWritesFencedReason,
        message: String,
    },
    /// A commit the bounded relational live overlay (row or index) could not
    /// hold, refused before WAL append: nothing was written (#2057). `limit`
    /// says which overlay refused and why:
    /// [`LiveOverlayLimitError::single_commit`] means the commit alone
    /// exceeds the limits and must be split; otherwise the overlay's retained
    /// entries left no room and a checkpoint that drains it makes room.
    ///
    /// Not retryable as-is: a single-commit refusal needs a smaller commit,
    /// and a retained refusal needs a drain the engine could not perform
    /// itself (refusals it can drain come back as retryable
    /// [`HawDBError::BranchBusy`] instead). HawDB does not mark the store
    /// poisoned for it.
    ///
    /// Displays as `storage error: {message}`, exactly the text these
    /// refusals rendered as [`HawDBError::Storage`] before they were typed.
    LiveOverlayLimitExceeded {
        limit: Box<LiveOverlayLimitError>,
        message: String,
    },
    /// A checkpoint's relational row change capture exceeded its bounded
    /// envelope (#2065). `limit` says which bound refused it. The checkpoint
    /// published nothing: the previous checkpoint stays selected, the WAL
    /// stays authoritative, and every acknowledged commit is intact.
    ///
    /// This is a refusal of checkpoint size, not a storage failure: HawDB
    /// does not mark the store poisoned for it, and hosts should not treat
    /// it as corruption. Live admission keeps the debt a checkpoint captures
    /// within one envelope, so a store this release wrote is not refused for
    /// its size. Not retryable as-is: the same debt is refused again until a
    /// checkpoint with a larger capture envelope folds it.
    ///
    /// Displays as `storage error: {message}`, exactly the text these
    /// refusals rendered as [`HawDBError::Storage`] before they were typed
    /// (`relational row checkpoint admission failed: ...`).
    CheckpointCaptureLimitExceeded {
        limit: Box<CheckpointCaptureLimitError>,
        message: String,
    },
    /// An out-of-core graph mutation refused by delta admission before
    /// anything was written (#2093): the mutation's estimated increment
    /// (`limit.mutation_bytes`) on top of the current resident delta
    /// (`limit.current_bytes`) projects past `max_out_of_core_delta_bytes`
    /// (`limit.limit_bytes`), or close enough that storage pressure deferred
    /// it ([`OutOfCoreDeltaLimitCause`]). The same refusal bounds WAL replay
    /// at open and inside a checkpoint.
    ///
    /// Retryable ([`HawDBError::is_retryable`], from
    /// [`OutOfCoreDeltaLimitError::fits_after_checkpoint`]) exactly when the
    /// same mutation is admitted once a checkpoint has emptied the delta: on
    /// a live commit its estimate must stay below the storage-pressure
    /// deferral threshold (90% of the limit; a mutation between that
    /// threshold and the limit is deferred even on an empty delta). Then
    /// checkpoint the database (which folds the delta into the canonical
    /// base) and retry the same mutation. Otherwise split the batch or raise
    /// `max_out_of_core_delta_bytes`. A WAL replay refusal, at open or inside
    /// a checkpoint, is never retryable: the WAL's recovered delta exceeds
    /// `max_out_of_core_delta_bytes`, and the remedy is to reopen with a
    /// larger limit (retrying replays the same WAL, and inside a checkpoint
    /// the refused operation is the checkpoint itself). HawDB never marks the
    /// store poisoned for this refusal.
    ///
    /// Hosts can checkpoint before reaching the limit:
    /// `live_overlay_report()` (`graph_delta_bytes`, `max_graph_delta_bytes`)
    /// on `Database` and `EmbeddedStoreHandle`, and
    /// `storage_residency_report()` (`estimated_delta_resident_bytes`,
    /// `max_out_of_core_delta_bytes`) on `Database`, `ConcurrentDatabase`
    /// and `EmbeddedStoreHandle`, report the same estimate and limit that
    /// admission compares.
    ///
    /// Displays as `storage error: {message}`, exactly the text these
    /// refusals rendered as [`HawDBError::Storage`] before they were typed
    /// (`out-of-core mutation delta admission rejected ...` or
    /// `out-of-core mutation deferred by storage pressure ...`).
    OutOfCoreDeltaLimitExceeded {
        limit: Box<OutOfCoreDeltaLimitError>,
        message: String,
    },
    /// A WAL append refused before anything was written because the WAL
    /// since the last checkpoint reached `max_wal_bytes` (#2093): the
    /// append (`limit.append_bytes`) on top of the current WAL
    /// (`limit.current_bytes`) reaches `limit.limit_bytes`, or comes close
    /// enough that storage pressure deferred it ([`WalLimitCause`]). WAL
    /// refusals for other reasons (free space reserve, a poisoned store)
    /// stay [`HawDBError::Storage`].
    ///
    /// Retryable ([`HawDBError::is_retryable`], from
    /// [`WalLimitError::fits_after_checkpoint`]) exactly when the same append
    /// is admitted on the fresh WAL a checkpoint starts: its record plus the
    /// WAL file header stays below the storage-pressure deferral threshold
    /// (90% of `max_wal_bytes`). Then checkpoint the database and retry the
    /// same write. Otherwise split the write or raise `max_wal_bytes`.
    /// HawDB never marks the store poisoned for this refusal.
    ///
    /// Hosts can checkpoint before reaching the limit: `live_overlay_report()`
    /// (`wal_bytes`, `max_wal_bytes`) on `Database` and `EmbeddedStoreHandle`,
    /// and `storage_pressure_snapshot()` (`wal_bytes`, `max_wal_bytes`) on
    /// `Database`, `ConcurrentDatabase` and `EmbeddedStoreHandle`.
    ///
    /// Displays as `storage error: {message}`, exactly the text these
    /// refusals rendered as [`HawDBError::Storage`] before they were typed
    /// (`WAL append rejected by storage pressure: ...`).
    WalLimitExceeded {
        limit: Box<WalLimitError>,
        message: String,
    },
    /// A registered Search target is retained by another native operation.
    ProjectionBusy,
    /// A search projection's resident snapshot disagrees with the immutable
    /// projection its selector publishes, for example after a crash inside a
    /// resident checkpoint written by HawDB 0.31.0 or earlier (#1711). The
    /// projection is refused as a whole and is not retryable as-is: rebuild it
    /// from the authoritative graph. The check reads only the projection's own
    /// directory; the graph opens first and is not affected. `projection` is
    /// the projection directory when the refusing open knows it. Displays as
    /// a `storage error`.
    SearchProjectionMismatch {
        projection: Option<std::path::PathBuf>,
        message: String,
    },
    /// A search projection rebuild was refused and installed nothing. The
    /// graph, the current projection directory and the target name are
    /// unchanged; only this attempt is void. This is not a storage failure:
    /// fix the precondition named by `reason` (or retry a verification
    /// mismatch after investigating the host source) and rebuild again.
    SearchProjectionRebuildRefused {
        reason: SearchProjectionRebuildRefusal,
        target: std::path::PathBuf,
        message: String,
    },
    /// An out-of-core search projection cannot be maintained or opened
    /// any further and must be rebuilt from the graph (#2117); `reason` says
    /// why. This is not storage corruption and HawDB never marks the store
    /// poisoned for it: the projection's files are intact.
    ///
    /// On a publication (a delta, catch-up, compaction or epoch advance)
    /// nothing was published: the current generation stays selected and
    /// readable, and the store keeps serving it. On an open or a reader
    /// refresh, the selected generation is refused as a whole (a store that
    /// had a reader keeps serving it). Not retryable: every later
    /// publication or open refuses the same way. Rebuild the projection
    /// into a new directory with
    /// `EmbeddedStoreHandle::rebuild_out_of_core_search_projection`, reopen
    /// on it and catch up (docs/SEARCH_PROJECTION_REBUILD.md). `projection`
    /// is the projection directory when the refusing operation knows it.
    SearchProjectionRebuildRequired {
        reason: SearchProjectionRebuildReason,
        projection: Option<std::path::PathBuf>,
        message: String,
    },
    /// A metadata-only search projection epoch advance was refused and
    /// published nothing: the projection keeps `source_graph_commit_epoch`.
    /// This is not a storage failure. The graph and the projection are
    /// unchanged; apply or catch up the range normally instead.
    SearchProjectionEpochAdvanceRefused {
        reason: SearchProjectionEpochAdvanceRefusal,
        source_graph_commit_epoch: Option<u64>,
        target_graph_commit_epoch: u64,
        message: String,
    },
    /// Bounded search projection catch-up selected a changefeed prefix that
    /// ends at `complete_through_commit_epoch`, before the pinned source
    /// snapshot at `source_commit_epoch` (#1043, #1924). Hydration reads the
    /// source head, so publishing the prefix would put newer data under an
    /// older watermark; nothing was published and the watermark is
    /// unchanged. Not a storage failure and never poisoning, but not
    /// transient either: retrying with the same budgets, or with a larger
    /// `max_batches`, refuses again while the pending interval exceeds one
    /// batch. Probe the interval with
    /// `build_search_projection_change_batch_from_freshness(index, Some(cap))`
    /// and catch up with a batch covering all of it, or re-prepare through
    /// the staged registered-consumer path. When a write landed between the
    /// probe and the catch-up, a fresh probe is enough. Displays as the
    /// `execution error` it was reported as before.
    SearchProjectionPrefixBehindSource {
        complete_through_commit_epoch: u64,
        source_commit_epoch: u64,
    },
    /// A bounded search projection batch needs `required_operations`, more
    /// than the configured per-batch `limit` of `budget` (#1924).
    /// `commit_epoch` is the single source commit that alone exceeds a
    /// change batch limit, and `None` when no one commit is known. Nothing
    /// was published and the watermark is unchanged. Not a storage failure
    /// and never poisoning; retry with a limit of at least
    /// `required_operations`. Displays as the `storage error` it was
    /// reported as before.
    SearchProjectionBatchBudgetExceeded {
        budget: SearchProjectionBatchBudget,
        commit_epoch: Option<u64>,
        required_operations: usize,
        limit: usize,
    },
    /// A qualified out-of-core search open found the graph at
    /// `opened_graph_commit_epoch`, not at the
    /// `expected_canonical_graph_commit_epoch` its production qualification
    /// was taken at, typically because the graph was written after
    /// qualification (#1932). The qualification is stale; nothing is damaged.
    /// The open was refused before the projection was opened, and nothing was
    /// read from or written to it. Not a storage failure and never poisoning:
    /// catch the projection up, qualify it again at the current epoch and
    /// reopen. Displays as the `storage error` it was reported as before.
    SearchProductionQualificationGraphEpochMismatch {
        expected_canonical_graph_commit_epoch: u64,
        opened_graph_commit_epoch: u64,
    },
    /// A qualified out-of-core search open was refused because the supplied
    /// lexical production qualification does not qualify the opened
    /// projection for the expected release (#1932). `blocker_codes` are the
    /// sorted blockers recomputed at open: identity blockers such as
    /// `projection_identity_mismatch`, `current_release_identity_mismatch` or
    /// `source_graph_epoch_current_release_mismatch` mean the report
    /// describes another projection generation, epoch or release; the others
    /// mean the report itself is not ready. The projection's files passed
    /// their open-time checks; damaged files are still `StorageIntegrity` or
    /// `Storage`. Not a storage failure and never poisoning: qualify the
    /// projection again and reopen. Displays as the `storage error` it was
    /// reported as before.
    SearchProductionQualificationRefused {
        blocker_codes: Vec<String>,
    },
    /// The externally owned search projection kinds requested at open differ
    /// from the set recorded with the projection (#1814). The open is refused
    /// and nothing is changed. Kinds are their lowercase projection names,
    /// sorted. Pass the recorded set again, or rebuild the projection into a
    /// new directory to change it. Not a storage failure.
    SearchProjectionOwnershipMismatch {
        projection: std::path::PathBuf,
        recorded: Vec<String>,
        requested: Vec<String>,
    },
    /// An externally owned search projection record (#1814) in the
    /// projection directory cannot be parsed. Not a storage failure and not
    /// poisoning: nothing was changed. Reopen with
    /// `EmbeddedStoreOpenOptions::with_externally_owned_search_kinds_reset`
    /// to rewrite both records from the passed set; that creates a fresh
    /// rows-required fence so the host re-pushes its rows.
    SearchProjectionOwnershipMarkerCorrupt {
        projection: std::path::PathBuf,
        marker: String,
        message: String,
    },
    /// A derived Search projection artifact failed a block, row or range
    /// checksum (or a structural check) while it was being read. The graph
    /// store is untouched and nothing was changed: this is not a storage
    /// failure and does not poison a handle. The host marks the generation
    /// bad and falls back to the previous generation or rebuilds the
    /// projection from the graph (`projection_recovery`).
    ///
    /// `artifact` names the damaged artifact when the reader knows it (kind
    /// and path; either may be empty). Code `search_projection_integrity`,
    /// `is_retryable() == false`.
    SearchProjectionIntegrity {
        detail: String,
        artifact: Option<SearchProjectionArtifact>,
    },
    Execution(String),
    /// Box the diagnostic so successful Result values do not grow with its fields.
    ResourceBudgetExceeded(Box<ResourceBudgetError>),
    ReadBudgetExceeded(ReadBudgetError),
    /// A commit's WAL record would exceed a configured per-record limit. It
    /// is refused before anything is written and leaves the handle usable;
    /// see [`WalRecordLimitError`]. Not a storage failure.
    WalRecordLimitExceeded(Box<WalRecordLimitError>),
    /// The runtime governor refused admission or retained-memory funding;
    /// nothing ran. Not a storage failure and never poisoning. See
    /// [`RuntimeAdmissionRefusal::retryable`].
    RuntimeAdmissionRefused(RuntimeAdmissionRefusal),
    /// The task asked for more concurrent I/O slots than its successful
    /// runtime admission reserved. Nothing ran and retrying the same task
    /// unchanged cannot succeed; admit it again with a larger I/O reservation.
    /// This is not transient I/O saturation: admitted callers wait for held
    /// slots until their task stops.
    RuntimeIoWaveReservationExceeded {
        requested_slots: usize,
        reserved_slots: usize,
    },
    /// The caller's `RuntimeTaskContext` was cancelled or passed its deadline
    /// (or its resource budget was exhausted) before the work completed.
    /// Nothing from the stopped work was committed. Not a storage failure and
    /// never poisoning; the caller decides whether to retry.
    RuntimeTaskStopped(crate::RuntimeCancellationReason),
    GraphExpansionCandidateLimitExceeded {
        requested: usize,
        limit: usize,
    },
    GraphExpansionPayloadLimitExceeded {
        requested: usize,
        limit: usize,
    },
    TransactionConflict {
        read_epoch: u64,
        committed_epoch: u64,
        key: String,
    },
    /// A pessimistic conflict requires retrying the complete transaction.
    TransactionRetryRequired(Box<TransactionRetryError>),
    /// Requested read validation cannot be proved; never downgrade isolation.
    TransactionReadDependencyRefused {
        reason: String,
    },
    AppendSequenceExhausted {
        table: String,
        watermark: i64,
        requested: usize,
    },
    CapabilityUnavailable {
        capability: RuntimeCapability,
    },
    /// A read-only handle found pending migrations of a registered system
    /// schema, at open for the engine's own registry or when a host registry
    /// is applied (#1950). `installed_version` is the version recorded in the
    /// database (0 when none is) and `expected_version` the version the
    /// registry ends at. With several pending owners, the first one in
    /// application order is reported. Nothing was written. Not a storage
    /// failure and never poisoning: open the database writable to upgrade.
    /// Displays as the `execution error` it was reported as before.
    SchemaMigrationRequired {
        owner: String,
        installed_version: u64,
        expected_version: u64,
    },
    /// A write was refused because the handle is read-only (for example an
    /// embedded store opened in `GraphMode::ShadowReadOnly`). Nothing was
    /// written. This is a caller error, not a storage failure: reopen the
    /// store writable to perform `operation`.
    ReadOnly {
        operation: &'static str,
    },
    BranchCommandUnsupported {
        command: &'static str,
        context: &'static str,
    },
    /// `resource` is held by other work right now, so the operation was
    /// refused before it applied anything. Retryable: repeat the same call
    /// unchanged, with backoff (see [`HawDBError::is_retryable`]).
    ///
    /// `waited` is `None` for an immediate refusal. When the engine first
    /// waited for `resource` within a bound (the caller's
    /// `RuntimeTaskContext` deadline, or the operation's default wait when
    /// the caller set none), it is the time spent waiting before the
    /// refusal. A caller whose own task is cancelled or past its deadline
    /// while waiting gets [`HawDBError::RuntimeTaskStopped`] instead.
    ///
    /// Displays as `branch is busy: {resource}`, followed by
    /// `, after {N} ms waiting` when `waited` is set.
    ///
    /// The variant is `#[non_exhaustive]` (since 0.42.0): build it with
    /// [`HawDBError::branch_busy`] or [`HawDBError::branch_busy_after`], and
    /// match it with `HawDBError::BranchBusy { resource, .. }`.
    #[non_exhaustive]
    BranchBusy {
        resource: &'static str,
        waited: Option<crate::time::Duration>,
    },
    BranchEvidenceBudgetExceeded {
        resource: &'static str,
        requested: u64,
        limit: u64,
    },
    /// An unleased pending create prevents a complete reclamation mark.
    /// This identifies retained evidence, not authorization to discard it.
    BranchReclamationBlocked {
        branch_id: crate::Uuid,
        catalog_revision: u64,
        metadata_revision: u64,
        cause: Box<HawDBError>,
    },
}

impl Display for HawDBError {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        match self {
            HawDBError::Parse(message) => write!(f, "parse error: {message}"),
            HawDBError::Semantic(message) => write!(f, "semantic error: {message}"),
            HawDBError::DiskCapacity(error) => Display::fmt(error, f),
            HawDBError::Storage(message)
            | HawDBError::LiveOverlayLimitExceeded { message, .. }
            | HawDBError::CheckpointCaptureLimitExceeded { message, .. }
            | HawDBError::OutOfCoreDeltaLimitExceeded { message, .. }
            | HawDBError::WalLimitExceeded { message, .. } => {
                write!(f, "storage error: {message}")
            }
            HawDBError::StoragePermissionDenied {
                reason,
                path: Some(path),
                message,
            } => write!(
                f,
                "storage {} at {}: {message}",
                reason.description(),
                path.display()
            ),
            HawDBError::StoragePermissionDenied {
                reason,
                path: None,
                message,
            } => write!(f, "storage {}: {message}", reason.description()),
            HawDBError::StorageWritesFenced { reason, message } => write!(
                f,
                "storage writes fenced ({}): {message}; close and reopen the database",
                reason.description()
            ),
            HawDBError::Constraint { surface, message }
            | HawDBError::Schema { surface, message } => {
                write!(f, "{}: {message}", surface.prefix())
            }
            HawDBError::FileDescriptors(error) => Display::fmt(error, f),
            HawDBError::WalRecoveryIo { operation, message, .. } => write!(f, "WAL recovery {operation} failed; retain evidence and retry open: {message}"),
            HawDBError::StorageIntegrity(message) => {
                write!(f, "storage integrity error: {message}")
            }
            HawDBError::UnsupportedStorageFormat(error) => Display::fmt(error, f),
            HawDBError::StorageUpgrade(error) => Display::fmt(error, f),
            HawDBError::PublishOutcomeUnknown { destination, message } => write!(
                f,
                "publication of {} has an unknown outcome; keep the destination and reconcile it before retrying: {message}",
                destination.display()
            ),
            HawDBError::ProjectionBusy => f.write_str("search projection operation is busy"),
            HawDBError::SearchProjectionMismatch { message, .. } => {
                write!(f, "storage error: {message}")
            }
            HawDBError::SearchProjectionRebuildRefused {
                reason, message, ..
            } => write!(
                f,
                "search projection rebuild refused ({}): {message}",
                reason.as_str()
            ),
            HawDBError::SearchProjectionRebuildRequired {
                reason, message, ..
            } => write!(
                f,
                "search projection rebuild required ({}): {message}",
                reason.as_str()
            ),
            HawDBError::SearchProjectionEpochAdvanceRefused {
                reason, message, ..
            } => write!(
                f,
                "search projection epoch advance refused ({}): {message}",
                reason.as_str()
            ),
            HawDBError::SearchProjectionPrefixBehindSource {
                complete_through_commit_epoch,
                source_commit_epoch,
            } => write!(
                f,
                "execution error: search projection complete-through epoch {complete_through_commit_epoch} differs from source snapshot epoch {source_commit_epoch}; prepare the complete source interval before publishing its watermark"
            ),
            HawDBError::SearchProjectionBatchBudgetExceeded {
                budget,
                commit_epoch,
                required_operations,
                limit,
            } => match (budget, commit_epoch) {
                (SearchProjectionBatchBudget::ChangeBatch, Some(commit_epoch)) => write!(
                    f,
                    "storage error: search projection change at commit epoch {commit_epoch} requires {required_operations} operations, exceeding configured per-batch limit {limit}"
                ),
                (SearchProjectionBatchBudget::ChangeBatch, None) => write!(
                    f,
                    "storage error: search projection change requires {required_operations} operations, exceeding configured per-batch limit {limit}"
                ),
                (SearchProjectionBatchBudget::GraphDelta, _) => write!(
                    f,
                    "storage error: search projection graph delta operation count {required_operations} exceeded configured limit {limit}"
                ),
                (SearchProjectionBatchBudget::ProjectionDelta, _) => write!(
                    f,
                    "storage error: incremental projection update operation count {required_operations} exceeded configured limit {limit}"
                ),
            },
            HawDBError::SearchProductionQualificationGraphEpochMismatch {
                expected_canonical_graph_commit_epoch,
                opened_graph_commit_epoch,
            } => write!(
                f,
                "storage error: qualified out-of-core search expected canonical graph commit epoch {expected_canonical_graph_commit_epoch}, opened graph is at {opened_graph_commit_epoch}"
            ),
            HawDBError::SearchProductionQualificationRefused { blocker_codes } => write!(
                f,
                "storage error: segmented lexical projection is not qualified for the current production release: {}",
                blocker_codes.join(",")
            ),
            HawDBError::SearchProjectionOwnershipMismatch {
                projection,
                recorded,
                requested,
            } => write!(
                f,
                "search projection ownership mismatch: {} records externally owned kinds [{}], open requested [{}]; pass the recorded set or rebuild the projection into a new directory",
                projection.display(),
                recorded.join(", "),
                requested.join(", ")
            ),
            HawDBError::SearchProjectionOwnershipMarkerCorrupt {
                projection,
                marker,
                message,
            } => write!(
                f,
                "search projection ownership record {marker} in {} is unreadable ({message}); reopen with the externally owned search kinds reset to rewrite it",
                projection.display()
            ),
            HawDBError::SearchProjectionIntegrity { detail, artifact } => match artifact {
                Some(artifact) if !artifact.path.is_empty() => write!(
                    f,
                    "search projection integrity failure: {detail} ({} {})",
                    artifact.kind, artifact.path
                ),
                Some(artifact) if !artifact.kind.is_empty() => write!(
                    f,
                    "search projection integrity failure: {detail} ({})",
                    artifact.kind
                ),
                _ => write!(f, "search projection integrity failure: {detail}"),
            },
            HawDBError::Execution(message) => write!(f, "execution error: {message}"),
            HawDBError::ResourceBudgetExceeded(error) => write!(f, "execution error: {error}"),
            HawDBError::ReadBudgetExceeded(error) => write!(f, "execution error: {error}"),
            HawDBError::GraphExpansionCandidateLimitExceeded { requested, limit } => write!(
                f,
                "graph expansion candidate_limit exceeded: requested {requested} rows, limit {limit} rows; configure ExecutionMemoryConfig.graph_expansion_budget.candidate_limit"
            ),
            HawDBError::WalRecordLimitExceeded(error) => write!(f, "execution error: {error}"),
            HawDBError::RuntimeAdmissionRefused(error) => write!(f, "execution error: {error}"),
            HawDBError::RuntimeIoWaveReservationExceeded {
                requested_slots,
                reserved_slots,
            } => write!(
                f,
                "execution error: runtime I/O wave requested {requested_slots} slots, exceeding the {reserved_slots}-slot reservation"
            ),
            HawDBError::RuntimeTaskStopped(reason) => {
                write!(f, "execution error: runtime task stopped: {reason}")
            }
            HawDBError::GraphExpansionPayloadLimitExceeded { requested, limit } => write!(
                f,
                "graph expansion payload_byte_limit exceeded: requested {requested} bytes, limit {limit} bytes; configure ExecutionMemoryConfig.graph_expansion_budget.payload_byte_limit"
            ),
            HawDBError::TransactionConflict {
                read_epoch,
                committed_epoch,
                key,
            } => write!(
                f,
                "transaction conflict on {key}: transaction read epoch {read_epoch}, conflicting commit epoch {committed_epoch}"
            ),
            HawDBError::TransactionRetryRequired(error) => Display::fmt(error, f),
            HawDBError::AppendSequenceExhausted {
                table,
                watermark,
                requested,
            } => write!(
                f,
                "append commit sequence exhausted for table {table}: watermark={watermark}, requested={requested}"
            ),
            HawDBError::TransactionReadDependencyRefused { reason } => {
                write!(f, "transaction read dependency capture refused: {reason}")
            }
            HawDBError::CapabilityUnavailable { capability } => {
                write!(f, "capability unavailable: {}", capability.as_str())
            }
            HawDBError::SchemaMigrationRequired {
                owner,
                installed_version,
                expected_version,
            } => write!(
                f,
                "execution error: system schema {owner} requires upgrade from version {installed_version} to {expected_version} but the database is read-only"
            ),
            // Preserve the original database and transaction write diagnostic (#1823).
            HawDBError::ReadOnly { operation: "database_write" } => {
                f.write_str("execution error: database is opened in read-only mode")
            }
            HawDBError::ReadOnly { operation } => {
                write!(f, "execution error: {operation} requires a writable handle; this handle is read-only")
            }
            HawDBError::BranchCommandUnsupported { command, context } => {
                write!(f, "{command} is unavailable in {context}")
            }
            HawDBError::BranchBusy { resource, waited } => {
                write!(f, "branch is busy: {resource}")?;
                if let Some(waited) = waited {
                    write!(f, ", after {} ms waiting", waited.as_millis())?;
                }
                Ok(())
            }
            HawDBError::BranchEvidenceBudgetExceeded { resource, requested, limit } => write!(
                f,
                "branch quarantine evidence {resource} budget exceeded: requested {requested}, limit {limit}"
            ),
            HawDBError::BranchReclamationBlocked {
                branch_id,
                catalog_revision,
                metadata_revision,
                cause,
            } => write!(
                f,
                "pending branch {branch_id} blocks reclamation at catalog revision {catalog_revision}, branch revision {metadata_revision}: {cause}"
            ),
        }
    }
}

impl std::error::Error for HawDBError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::DiskCapacity(error) => Some(error),
            Self::FileDescriptors(error) => Some(error),
            Self::ResourceBudgetExceeded(error) => Some(error.as_ref()),
            Self::CheckpointCaptureLimitExceeded { limit, .. } => Some(limit.as_ref()),
            Self::OutOfCoreDeltaLimitExceeded { limit, .. } => Some(limit.as_ref()),
            Self::ReadBudgetExceeded(error) => Some(error),
            Self::WalRecordLimitExceeded(error) => Some(error.as_ref()),
            Self::RuntimeAdmissionRefused(error) => Some(error),
            Self::RuntimeTaskStopped(reason) => Some(reason),
            Self::TransactionRetryRequired(error) => Some(error.as_ref()),
            Self::UnsupportedStorageFormat(error) => Some(error),
            Self::StorageUpgrade(error) => Some(error),
            Self::BranchReclamationBlocked { cause, .. } => Some(cause.as_ref()),
            _ => None,
        }
    }
}

impl HawDBError {
    /// An immediate [`HawDBError::BranchBusy`] refusal of `resource`.
    pub const fn branch_busy(resource: &'static str) -> Self {
        Self::BranchBusy {
            resource,
            waited: None,
        }
    }

    /// A [`HawDBError::BranchBusy`] refusal of `resource` after waiting
    /// `waited` for it (`None` for an immediate refusal).
    pub const fn branch_busy_after(
        resource: &'static str,
        waited: Option<crate::time::Duration>,
    ) -> Self {
        Self::BranchBusy { resource, waited }
    }

    pub fn read_budget_exceeded(
        resource: ReadBudgetResource,
        limit: usize,
        message: impl Into<String>,
    ) -> Self {
        Self::ReadBudgetExceeded(ReadBudgetError {
            resource,
            limit,
            message: message.into(),
        })
    }

    /// A relational refusal of `kind`, reported by `surface`.
    pub fn relational(
        kind: RelationalErrorKind,
        surface: RelationalErrorSurface,
        message: impl Into<String>,
    ) -> Self {
        let message = message.into();
        match kind {
            RelationalErrorKind::Constraint => Self::Constraint { surface, message },
            RelationalErrorKind::Schema => Self::Schema { surface, message },
        }
    }

    /// The relational refusal kind, for `Constraint` and `Schema` only.
    pub const fn relational_error_kind(&self) -> Option<RelationalErrorKind> {
        match self {
            Self::Constraint { .. } => Some(RelationalErrorKind::Constraint),
            Self::Schema { .. } => Some(RelationalErrorKind::Schema),
            _ => None,
        }
    }

    /// The layer that reported a `Constraint` or `Schema` refusal.
    pub const fn relational_error_surface(&self) -> Option<RelationalErrorSurface> {
        match self {
            Self::Constraint { surface, .. } | Self::Schema { surface, .. } => Some(*surface),
            _ => None,
        }
    }

    /// An out-of-core delta admission refusal, displayed exactly as the
    /// untyped storage error it replaces (#2093).
    pub fn out_of_core_delta_limit_exceeded(limit: OutOfCoreDeltaLimitError) -> Self {
        Self::OutOfCoreDeltaLimitExceeded {
            message: limit.to_string(),
            limit: Box::new(limit),
        }
    }

    /// A [`HawDBError::StorageWritesFenced`] refusal for `reason` (#2217).
    pub fn writes_fenced(reason: StorageWritesFencedReason, message: impl Into<String>) -> Self {
        Self::StorageWritesFenced {
            reason,
            message: message.into(),
        }
    }

    /// Preserve typed storage refusals through nested error wrappers.
    pub fn from_storage_error(error: impl std::error::Error + 'static) -> Self {
        if let Some(error) = (&error as &dyn std::error::Error).downcast_ref::<Self>() {
            return error.clone();
        }
        // Storage publishers wrap this public error after their durable
        // rename. Preserve it before looking for an inner task-stop reason:
        // a lost response after publication is not a rollback-safe stop.
        if let Some(error) = find_publish_outcome_unknown(&error) {
            return error;
        }
        // A cancelled or expired runtime task anywhere in the cause chain is
        // a stop, not a storage failure.
        if let Some(reason) = find_runtime_task_stop(&error) {
            return Self::RuntimeTaskStopped(reason);
        }
        if let Some(refusal) = find_runtime_admission_refusal(&error) {
            return Self::RuntimeAdmissionRefused(refusal);
        }
        if let Some((requested_slots, reserved_slots)) = find_runtime_io_wave_reservation(&error) {
            return Self::RuntimeIoWaveReservationExceeded {
                requested_slots,
                reserved_slots,
            };
        }
        if let Some(capacity) = disk_capacity::find(&error) {
            Self::DiskCapacity(capacity)
        } else if let Some(resource) = file_descriptor_error(&error) {
            Self::FileDescriptors(resource)
        } else if let Some(resource) = resource::find_resource_budget_error(&error) {
            Self::from(resource)
        } else if let Some(error) = storage_format::find_storage_format_error(&error) {
            Self::UnsupportedStorageFormat(error)
        } else if let Some((reason, path)) = find_permission_denied(&error) {
            Self::StoragePermissionDenied {
                reason,
                path,
                message: error.to_string(),
            }
        } else if let Some(limit) = find_live_overlay_limit(&error) {
            Self::LiveOverlayLimitExceeded {
                limit: Box::new(limit),
                message: error.to_string(),
            }
        } else if let Some(limit) = find_wal_limit_error(&error) {
            Self::WalLimitExceeded {
                limit: Box::new(limit),
                message: error.to_string(),
            }
        } else if let Some(limit) = checkpoint_capture::find_checkpoint_capture_limit(&error) {
            Self::CheckpointCaptureLimitExceeded {
                limit: Box::new(limit),
                message: error.to_string(),
            }
        } else if let Some(limit) = out_of_core_delta::find_out_of_core_delta_limit(&error) {
            Self::OutOfCoreDeltaLimitExceeded {
                limit: Box::new(limit),
                message: error.to_string(),
            }
        } else if let Some(kind) = find_relational_error_kind(&error) {
            Self::relational(kind, RelationalErrorSurface::Storage, error.to_string())
        } else {
            Self::Storage(error.to_string())
        }
    }

    /// `from_storage_error`, prefixing a generic `Storage` message with
    /// `context` and leaving a preserved typed cause (e.g. `FileDescriptors`)
    /// unprefixed and unchanged.
    pub fn from_storage_error_with_context(
        error: impl std::error::Error + 'static,
        context: &str,
    ) -> Self {
        match Self::from_storage_error(error) {
            Self::Storage(message) => Self::Storage(format!("{context}: {message}")),
            Self::LiveOverlayLimitExceeded { limit, message } => Self::LiveOverlayLimitExceeded {
                limit,
                message: format!("{context}: {message}"),
            },
            Self::CheckpointCaptureLimitExceeded { limit, message } => {
                Self::CheckpointCaptureLimitExceeded {
                    limit,
                    message: format!("{context}: {message}"),
                }
            }
            Self::OutOfCoreDeltaLimitExceeded { limit, message } => {
                Self::OutOfCoreDeltaLimitExceeded {
                    limit,
                    message: format!("{context}: {message}"),
                }
            }
            Self::WalLimitExceeded { limit, message } => Self::WalLimitExceeded {
                limit,
                message: format!("{context}: {message}"),
            },
            Self::Constraint {
                surface: surface @ RelationalErrorSurface::Storage,
                message,
            } => Self::Constraint {
                surface,
                message: format!("{context}: {message}"),
            },
            Self::Schema {
                surface: surface @ RelationalErrorSurface::Storage,
                message,
            } => Self::Schema {
                surface,
                message: format!("{context}: {message}"),
            },
            error => error,
        }
    }

    /// Integrity/capacity failures that activate the existing storage poison gates.
    /// Other variants (such as uncertain directory publication) retain their
    /// owner-specific recovery contract; false is not permission to retry.
    pub fn requires_storage_reopen(&self) -> bool {
        matches!(self, Self::StorageIntegrity(_))
            || matches!(self, Self::DiskCapacity(error) if error.recovery == DiskCapacityRecovery::ReopenRequired)
    }

    /// Preserve a capacity cause when a storage owner knows the outcome boundary.
    pub fn with_storage_outcome(
        self,
        operation: &str,
        recovery: DiskCapacityRecovery,
        message: String,
    ) -> Self {
        match self {
            Self::DiskCapacity(mut error) => {
                error.operation = operation.into();
                error.recovery = recovery;
                error.message = message;
                Self::DiskCapacity(error)
            }
            _ if recovery == DiskCapacityRecovery::ReopenRequired => {
                Self::StorageIntegrity(message)
            }
            _ => Self::Storage(message),
        }
    }

    /// Retry the complete transaction, never only the failed statement.
    /// Lock timeouts and generic execution/storage failures are not classified here.
    pub const fn is_retryable_transaction_conflict(&self) -> bool {
        matches!(
            self,
            Self::TransactionConflict { .. } | Self::TransactionRetryRequired(_)
        )
    }

    /// A graph-changing commit was published after the snapshot of a
    /// transaction that read `graph_change_commit_epoch()` for
    /// compare-and-publish. Implies `is_retryable_transaction_conflict`.
    pub fn is_graph_change_conflict(&self) -> bool {
        matches!(
            self,
            Self::TransactionConflict { key, .. } if key == GRAPH_CHANGE_COMMIT_EPOCH_CONFLICT_KEY
        )
    }
}

pub type Result<T> = std::result::Result<T, HawDBError>;

/// Preserve both I/O-wave outcomes without requiring callers to parse text.
impl From<crate::RuntimeIoWaveError> for HawDBError {
    fn from(error: crate::RuntimeIoWaveError) -> Self {
        match error {
            crate::RuntimeIoWaveError::Stopped(reason) => Self::RuntimeTaskStopped(reason),
            crate::RuntimeIoWaveError::ReservationExceeded {
                requested_slots,
                reserved_slots,
            } => Self::RuntimeIoWaveReservationExceeded {
                requested_slots,
                reserved_slots,
            },
        }
    }
}

impl HawDBError {
    /// Return the typed `RuntimeTaskStopped` when `error` is (or is caused by)
    /// a cancelled or expired runtime task, otherwise `otherwise()`. Wrap any
    /// contextual message built from an error that may carry a stop.
    pub fn or_stop(
        error: &(dyn std::error::Error + 'static),
        otherwise: impl FnOnce() -> Self,
    ) -> Self {
        match find_runtime_task_stop(error) {
            Some(reason) => Self::RuntimeTaskStopped(reason),
            None => otherwise(),
        }
    }

    /// Preserve task stops, runtime admission refusals and I/O-wave
    /// reservation mismatches through error wrappers; all other causes keep
    /// their existing execution diagnostic.
    ///
    /// A runtime admission refusal found under wrapping errors keeps their
    /// text as its [`RuntimeAdmissionRefusal::context`], shown only in the
    /// `Display` text: `execution error: runtime admission
    /// background_task_saturated: requested 1, available 0 (in consumer
    /// publication permit)`. A refusal that is `error` itself displays
    /// exactly as before.
    pub fn from_execution_error(error: impl std::error::Error + 'static) -> Self {
        if let Some(reason) = find_runtime_task_stop(&error) {
            return Self::RuntimeTaskStopped(reason);
        }
        if let Some(refusal) = find_runtime_admission_refusal(&error) {
            return Self::RuntimeAdmissionRefused(refusal);
        }
        match find_runtime_io_wave_reservation(&error) {
            Some((requested_slots, reserved_slots)) => Self::RuntimeIoWaveReservationExceeded {
                requested_slots,
                reserved_slots,
            },
            None => Self::Execution(error.to_string()),
        }
    }
}

/// Why the OS refused a [`HawDBError::StoragePermissionDenied`] operation.
/// `PermissionDenied` and `ReadOnlyFilesystem` share the code
/// `storage_permission_denied`; `FileInUse` has its own code
/// `storage_file_in_use` (#2188). None of them is [`HawDBError::is_retryable`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum StoragePermissionReason {
    /// `EACCES`/`EPERM`: the process lacks permission; fix ownership or mode.
    PermissionDenied,
    /// `EROFS`: the filesystem is mounted read-only. This includes a kernel
    /// remount after disk errors, so check the disk rather than permissions.
    ReadOnlyFilesystem,
    /// Windows `ERROR_SHARING_VIOLATION`/`ERROR_LOCK_VIOLATION`: another
    /// process (often backup or antivirus software) holds a file HawDB opens,
    /// writes, renames, links or removes without the needed sharing (#2188).
    ///
    /// The condition is usually transient. It is not
    /// [`HawDBError::is_retryable`], because whether repeating the operation
    /// is enough depends on where it was refused; HawDB does not retry on its
    /// own (#2217):
    ///
    /// - Refused while opening: opening again is safe. Open-time recovery
    ///   (WAL replay, checkpoint alias mounts) is designed to restart from
    ///   any interruption; the power-loss suites cut every reopen IO and
    ///   require the next open to recover.
    /// - Refused while a checkpoint or compaction was preparing, or on a WAL
    ///   write that rolled back: nothing was published, the handle stays
    ///   writable, and the same call can be repeated after backing off. A
    ///   reopen is not needed and may meet the same holder.
    /// - Refused where the outcome is uncertain (after a publish rename, or
    ///   while checkpoint cache files were being replaced): the handle fences
    ///   its writes, and every later write returns
    ///   [`HawDBError::StorageWritesFenced`]; close the database and open it
    ///   again. Paths whose failure already means a possible inconsistency
    ///   (a failed WAL sync, or a branch checkpoint that rotated its local WAL
    ///   before the branch head was published) return
    ///   [`HawDBError::StorageIntegrity`] and refuse reads as well.
    FileInUse,
}

impl StoragePermissionReason {
    /// A stable `snake_case` name, as reported by the bindings.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::PermissionDenied => "permission_denied",
            Self::ReadOnlyFilesystem => "read_only_filesystem",
            Self::FileInUse => "file_in_use",
        }
    }

    const fn description(self) -> &'static str {
        match self {
            Self::PermissionDenied => "permission denied",
            Self::ReadOnlyFilesystem => "refused by a read-only filesystem",
            Self::FileInUse => "file in use by another process",
        }
    }

    fn of(error: &std::io::Error) -> Option<Self> {
        // Rust leaves these Windows codes uncategorized, so match them first.
        #[cfg(windows)]
        if let Some(reason) = error.raw_os_error().and_then(Self::of_windows_code) {
            return Some(reason);
        }
        match error.kind() {
            std::io::ErrorKind::PermissionDenied => Some(Self::PermissionDenied),
            std::io::ErrorKind::ReadOnlyFilesystem => Some(Self::ReadOnlyFilesystem),
            _ => None,
        }
    }

    /// `ERROR_SHARING_VIOLATION` (32) and `ERROR_LOCK_VIOLATION` (33).
    #[cfg_attr(not(any(windows, test)), allow(dead_code))]
    const fn of_windows_code(code: i32) -> Option<Self> {
        match code {
            32 | 33 => Some(Self::FileInUse),
            _ => None,
        }
    }
}

/// Why a handle fenced its writes ([`HawDBError::StorageWritesFenced`],
/// #2217). Every reason shares the code `storage_writes_fenced`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum StorageWritesFencedReason {
    /// A publish step renamed its output but could not confirm the result.
    PublishOutcomeUnknown,
    /// Checkpoint cache files (projected graphs, source scan) were partly
    /// replaced before the checkpoint manifest was published.
    SidecarPublishFailed,
}

impl StorageWritesFencedReason {
    /// A stable `snake_case` name, as reported by the bindings.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::PublishOutcomeUnknown => "publish_outcome_unknown",
            Self::SidecarPublishFailed => "sidecar_publish_failed",
        }
    }

    const fn description(self) -> &'static str {
        match self {
            Self::PublishOutcomeUnknown => "publish outcome unknown",
            Self::SidecarPublishFailed => "checkpoint sidecar publish failed",
        }
    }
}

/// Which bounded relational live overlay refused a commit (#2057).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum LiveOverlayKind {
    /// The canonical relational row overlay.
    Row,
    /// The relational index overlay.
    Index,
}

impl LiveOverlayKind {
    /// A stable `snake_case` name, as reported by the bindings.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Row => "row",
            Self::Index => "index",
        }
    }
}

/// A commit the bounded relational live overlay could not hold, carried by
/// [`HawDBError::LiveOverlayLimitExceeded`] (#2057).
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct LiveOverlayLimitError {
    /// The overlay that refused the commit.
    pub overlay: LiveOverlayKind,
    /// `true`: no drain can make room because the commit alone exceeds the
    /// limits; split it. `false`: the overlay already holds `retained_*`; a
    /// checkpoint that drains it makes room, then the same commit may
    /// succeed.
    pub single_commit: bool,
    /// Entries the commit adds; `None` when unknown. A lower bound when
    /// `commit_is_lower_bound`.
    pub commit_entries: Option<usize>,
    /// Encoded bytes the commit adds, with the same caveats as
    /// `commit_entries`.
    pub commit_bytes: Option<usize>,
    /// Entries the overlay already holds (retained refusals only).
    pub retained_entries: Option<usize>,
    /// Encoded bytes the overlay already holds (retained refusals only).
    pub retained_bytes: Option<usize>,
    /// The entry limit that refused the commit.
    pub max_entries: usize,
    /// The encoded-byte limit that refused the commit.
    pub max_bytes: usize,
    /// `commit_*` are lower bounds: the refusal was raised while the commit
    /// was still being captured (the WAL delta capture limit), so the commit
    /// is at least that large.
    pub commit_is_lower_bound: bool,
}

impl LiveOverlayLimitError {
    /// A commit that exceeds the limits on its own, even into an empty
    /// overlay.
    pub const fn single_commit(
        overlay: LiveOverlayKind,
        commit_entries: Option<usize>,
        commit_bytes: Option<usize>,
        max_entries: usize,
        max_bytes: usize,
    ) -> Self {
        Self {
            overlay,
            single_commit: true,
            commit_entries,
            commit_bytes,
            retained_entries: None,
            retained_bytes: None,
            max_entries,
            max_bytes,
            commit_is_lower_bound: false,
        }
    }

    /// A commit that fits an empty overlay but not beside what it retains.
    pub const fn retained(
        overlay: LiveOverlayKind,
        commit_entries: usize,
        commit_bytes: usize,
        retained_entries: usize,
        retained_bytes: usize,
        max_entries: usize,
        max_bytes: usize,
    ) -> Self {
        Self {
            overlay,
            single_commit: false,
            commit_entries: Some(commit_entries),
            commit_bytes: Some(commit_bytes),
            retained_entries: Some(retained_entries),
            retained_bytes: Some(retained_bytes),
            max_entries,
            max_bytes,
            commit_is_lower_bound: false,
        }
    }

    /// Marks `commit_*` as lower bounds (see `commit_is_lower_bound`).
    pub const fn with_commit_lower_bound(mut self) -> Self {
        self.commit_is_lower_bound = true;
        self
    }
}

/// Describes the refusal; [`HawDBError::LiveOverlayLimitExceeded`] keeps its
/// own message. As an error source anywhere in a cause chain it makes
/// [`HawDBError::from_storage_error`] report that variant.
impl Display for LiveOverlayLimitError {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "live {} overlay limit {}/{} refused a commit",
            self.overlay.as_str(),
            self.max_entries,
            self.max_bytes
        )?;
        if self.single_commit {
            f.write_str(" that exceeds it alone; split the commit")
        } else {
            f.write_str(" beside its retained entries; a checkpoint must drain it first")
        }
    }
}

impl std::error::Error for LiveOverlayLimitError {}

/// Walk an error cause chain from outermost to innermost, piercing
/// `std::io::Error::get_ref()` because `io::Error::source()` hides boxed
/// custom causes.
fn walk_error_chain<'a, T>(
    error: &'a (dyn std::error::Error + 'static),
    visit: &mut impl FnMut(&'a (dyn std::error::Error + 'static)) -> Option<T>,
) -> Option<T> {
    let mut current = Some(error);
    while let Some(node) = current {
        if let Some(found) = visit(node) {
            return Some(found);
        }
        if let Some(io) = node.downcast_ref::<std::io::Error>()
            && let Some(inner) = io.get_ref()
            && let Some(found) = walk_error_chain(inner, visit)
        {
            return Some(found);
        }
        current = node.source();
    }
    None
}

fn find_live_overlay_limit(
    error: &(dyn std::error::Error + 'static),
) -> Option<LiveOverlayLimitError> {
    walk_error_chain(error, &mut |node| {
        if let Some(limit) = node.downcast_ref::<LiveOverlayLimitError>() {
            return Some(limit.clone());
        }
        if let Some(HawDBError::LiveOverlayLimitExceeded { limit, .. }) =
            node.downcast_ref::<HawDBError>()
        {
            return Some((**limit).clone());
        }
        None
    })
}

fn find_wal_limit_error(error: &(dyn std::error::Error + 'static)) -> Option<WalLimitError> {
    walk_error_chain(error, &mut |node| {
        if let Some(limit) = node.downcast_ref::<WalLimitError>() {
            return Some(limit.clone());
        }
        if let Some(HawDBError::WalLimitExceeded { limit, .. }) = node.downcast_ref::<HawDBError>()
        {
            return Some((**limit).clone());
        }
        None
    })
}

/// The path a refused (permission, read-only mount or, on Windows, file in
/// use) file-layer operation addressed, carried inside the `io::Error` so its
/// kind survives (#2054, #2220). Read the native code with
/// [`native_os_error`].
#[derive(Debug)]
pub struct PermissionDeniedPath {
    path: std::path::PathBuf,
    source: std::io::Error,
}

impl Display for PermissionDeniedPath {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}: {}", self.path.display(), self.source)
    }
}

impl std::error::Error for PermissionDeniedPath {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        Some(&self.source)
    }
}

/// Attach `path` to a refusal that maps to a [`StoragePermissionReason`],
/// keeping its kind. Other errors, and errors that already carry a path, are returned
/// unchanged.
pub fn with_permission_denied_path(
    error: std::io::Error,
    path: &std::path::Path,
) -> std::io::Error {
    let kind = error.kind();
    // Every refusal reason, including a Windows sharing or lock violation
    // (`FileInUse`), carries its path (#2220). Wrapping hides the native code
    // from `raw_os_error()`; read it with [`native_os_error`].
    if StoragePermissionReason::of(&error).is_none()
        || error
            .get_ref()
            .is_some_and(|inner| inner.is::<PermissionDeniedPath>())
    {
        return error;
    }
    std::io::Error::new(
        kind,
        PermissionDeniedPath {
            path: path.to_path_buf(),
            source: error,
        },
    )
}

/// The native OS error code of `error`, looking through the path label that
/// [`with_permission_denied_path`] adds to refusals (#2220).
///
/// `io::Error::raw_os_error` returns `None` once a refusal carries its path,
/// so code that branches on a native code (for example a Windows retry on
/// `ERROR_ACCESS_DENIED` or `ERROR_SHARING_VIOLATION`) must use this instead.
pub fn native_os_error(error: &std::io::Error) -> Option<i32> {
    if let Some(code) = error.raw_os_error() {
        return Some(code);
    }
    let inner = error.get_ref()?;
    if let Some(labelled) = inner.downcast_ref::<PermissionDeniedPath>() {
        return native_os_error(&labelled.source);
    }
    inner
        .downcast_ref::<std::io::Error>()
        .and_then(native_os_error)
}

/// The refusal's reason and, when the file layer attached one, its path, if
/// the cause chain holds a permission or read-only-mount I/O refusal.
fn find_permission_denied(
    error: &(dyn std::error::Error + 'static),
) -> Option<(StoragePermissionReason, Option<std::path::PathBuf>)> {
    let mut fallback_reason = None;
    if let Some(labelled) = walk_error_chain(error, &mut |node| {
        if let Some(labelled) = node.downcast_ref::<PermissionDeniedPath>()
            && let Some(found) = StoragePermissionReason::of(&labelled.source)
        {
            return Some((found, Some(labelled.path.clone())));
        }
        if fallback_reason.is_none()
            && let Some(io) = node.downcast_ref::<std::io::Error>()
        {
            fallback_reason = StoragePermissionReason::of(io);
        }
        None
    }) {
        return Some(labelled);
    }
    fallback_reason.map(|reason| (reason, None))
}

fn find_publish_outcome_unknown(error: &(dyn std::error::Error + 'static)) -> Option<HawDBError> {
    walk_error_chain(error, &mut |node| match node.downcast_ref::<HawDBError>() {
        Some(error @ HawDBError::PublishOutcomeUnknown { .. }) => Some(error.clone()),
        _ => None,
    })
}

fn find_runtime_io_wave_reservation(
    error: &(dyn std::error::Error + 'static),
) -> Option<(usize, usize)> {
    walk_error_chain(error, &mut |node| {
        if let Some(crate::RuntimeIoWaveError::ReservationExceeded {
            requested_slots,
            reserved_slots,
        }) = node.downcast_ref::<crate::RuntimeIoWaveError>()
        {
            return Some((*requested_slots, *reserved_slots));
        }
        if let Some(HawDBError::RuntimeIoWaveReservationExceeded {
            requested_slots,
            reserved_slots,
        }) = node.downcast_ref::<HawDBError>()
        {
            return Some((*requested_slots, *reserved_slots));
        }
        None
    })
}

/// The runtime admission refusal in `error`'s cause chain, if any.
///
/// A refusal that is `error` itself (a `RuntimeAdmissionError`, a
/// `RuntimeAdmissionRefusal` or `HawDBError::RuntimeAdmissionRefused`) is
/// returned unchanged. A refusal found nested under outer errors gains their
/// context ([`RuntimeAdmissionRefusal::context`]) by this rule, applied to
/// each outer layer from the outermost inwards:
///
/// - the layer's own text is its `Display` with the `Display` of the next
///   layer down (its cause) removed: when it ends with the cause's text (the
///   usual `"<context>: <cause>"`), the prefix; when it contains the cause's
///   text elsewhere, the text before it; otherwise its whole `Display`;
/// - trailing whitespace and `:`, `,`, `;`, `-`, `(` and `[` are trimmed,
///   and a layer left empty (a transparent wrapper such as
///   `io::Error::other`) or repeating the previous layer's text is skipped;
/// - the remaining texts are joined with `": "` and prepended to any context
///   the refusal already carried.
///
/// So the context never repeats the refusal's own text. An `io::Error`'s
/// cause is its boxed inner error, which `Error::source` hides.
fn find_runtime_admission_refusal(
    error: &(dyn std::error::Error + 'static),
) -> Option<RuntimeAdmissionRefusal> {
    let mut outer: Vec<&(dyn std::error::Error + 'static)> = Vec::new();
    let mut current = Some(error);
    while let Some(error) = current {
        let refusal = if let Some(error) = error.downcast_ref::<RuntimeAdmissionError>() {
            Some(error.refusal())
        } else if let Some(refusal) = error.downcast_ref::<RuntimeAdmissionRefusal>() {
            Some(refusal.clone())
        } else if let Some(HawDBError::RuntimeAdmissionRefused(refusal)) =
            error.downcast_ref::<HawDBError>()
        {
            Some(refusal.clone())
        } else {
            None
        };
        if let Some(refusal) = refusal {
            return Some(refusal.within(&outer_admission_context(&outer, error)));
        }
        outer.push(error);
        current = match error.downcast_ref::<std::io::Error>() {
            Some(io) => match io.get_ref() {
                Some(inner) => Some(inner as &(dyn std::error::Error + 'static)),
                None => error.source(),
            },
            None => error.source(),
        };
    }
    None
}

/// The context of the `outer` layers (outermost first) that wrapped the
/// refusal carried by `refusal_layer`; see [`find_runtime_admission_refusal`].
fn outer_admission_context(
    outer: &[&(dyn std::error::Error + 'static)],
    refusal_layer: &(dyn std::error::Error + 'static),
) -> String {
    const SEPARATORS: &[char] = &[':', ',', ';', '-', '(', '['];
    let mut displays: Vec<String> = outer.iter().map(ToString::to_string).collect();
    displays.push(refusal_layer.to_string());
    let mut context = String::new();
    let mut previous = "";
    for pair in displays.windows(2) {
        let (text, cause) = (pair[0].as_str(), pair[1].as_str());
        let own = if cause.is_empty() {
            text
        } else if let Some(prefix) = text.strip_suffix(cause) {
            prefix
        } else if let Some(at) = text.find(cause) {
            &text[..at]
        } else {
            text
        };
        let own = own.trim_end_matches(|c: char| c.is_whitespace() || SEPARATORS.contains(&c));
        if own.is_empty() || own == previous {
            continue;
        }
        if !context.is_empty() {
            context.push_str(": ");
        }
        context.push_str(own);
        previous = own;
    }
    context
}

fn find_runtime_task_stop(
    error: &(dyn std::error::Error + 'static),
) -> Option<crate::RuntimeCancellationReason> {
    walk_error_chain(error, &mut |node| {
        if let Some(reason) = node.downcast_ref::<crate::RuntimeCancellationReason>() {
            return Some(*reason);
        }
        if let Some(HawDBError::RuntimeTaskStopped(reason)) = node.downcast_ref::<HawDBError>() {
            return Some(*reason);
        }
        None
    })
}

/// A stopped runtime task is the typed `HawDBError::RuntimeTaskStopped`.
impl From<crate::RuntimeCancellationReason> for HawDBError {
    fn from(reason: crate::RuntimeCancellationReason) -> Self {
        Self::RuntimeTaskStopped(reason)
    }
}

impl From<ResourceBudgetError> for HawDBError {
    fn from(error: ResourceBudgetError) -> Self {
        Self::ResourceBudgetExceeded(Box::new(error))
    }
}

impl From<std::io::Error> for HawDBError {
    fn from(error: std::io::Error) -> Self {
        Self::from_storage_error(error)
    }
}

pub fn file_descriptor_error(
    error: &(dyn std::error::Error + 'static),
) -> Option<FileDescriptorError> {
    walk_error_chain(error, &mut |node| {
        if let Some(resource) = node.downcast_ref::<FileDescriptorError>() {
            return Some(resource.clone());
        }
        if let Some(HawDBError::FileDescriptors(resource)) = node.downcast_ref::<HawDBError>() {
            return Some(resource.clone());
        }
        let error = node.downcast_ref::<std::io::Error>()?;
        if let Some(code) = error.raw_os_error()
            && descriptor_os_limit(code)
        {
            return Some(FileDescriptorError::OsLimit {
                requested: 1,
                os_code: Some(code),
                soft: None,
                hard: None,
            });
        }
        None
    })
}

fn descriptor_os_limit(code: i32) -> bool {
    #[cfg(unix)]
    {
        matches!(code, 23 | 24)
    }
    #[cfg(windows)]
    {
        code == 4
    }
    #[cfg(not(any(unix, windows)))]
    {
        let _ = code;
        false
    }
}

#[cfg(test)]
mod runtime_io_wave_tests {
    use super::*;

    fn refusal() -> crate::RuntimeIoWaveError {
        crate::RuntimeIoWaveError::ReservationExceeded {
            requested_slots: 2,
            reserved_slots: 1,
        }
    }

    #[test]
    fn reservation_refusal_stays_typed_directly_and_through_io_context() {
        for error in [
            HawDBError::from(refusal()),
            HawDBError::from_execution_error(refusal()),
            HawDBError::from_execution_error(std::io::Error::other(refusal())),
        ] {
            assert!(matches!(
                error,
                HawDBError::RuntimeIoWaveReservationExceeded {
                    requested_slots: 2,
                    reserved_slots: 1,
                }
            ));
        }
    }

    #[test]
    fn stopped_io_wave_stays_a_task_stop() {
        assert!(matches!(
            HawDBError::from_execution_error(crate::RuntimeIoWaveError::Stopped(
                crate::RuntimeCancellationReason::DeadlineExceeded,
            )),
            HawDBError::RuntimeTaskStopped(crate::RuntimeCancellationReason::DeadlineExceeded)
        ));
    }
}

#[cfg(test)]
mod runtime_admission_tests {
    use super::*;
    use crate::time::Duration;

    #[test]
    fn long_outer_context_is_bounded_at_a_char_boundary() {
        let max = RuntimeAdmissionRefusal::MAX_CONTEXT_BYTES;
        let base = RuntimeAdmissionRefusal::new("memory_saturated", 2, 1, true);
        // Multi-byte characters straddle the limit.
        let long = "é".repeat(max);
        let bounded = base.clone().with_context(long.as_str());
        let context = bounded.context.as_deref().unwrap();
        assert!(context.len() <= max, "{}", context.len());
        assert!(context.ends_with('…'));
        assert!(long.starts_with(context.trim_end_matches('…')));
        // A context within the limit is kept unchanged.
        let exact = "a".repeat(max);
        assert_eq!(
            base.with_context(exact.as_str()).context.as_deref(),
            Some(exact.as_str())
        );
    }

    /// An error whose `Display` is `"<context>: <cause>"`.
    #[derive(Debug)]
    struct Wrapper<E>(&'static str, E);

    impl<E: std::error::Error> Display for Wrapper<E> {
        fn fmt(&self, formatter: &mut Formatter<'_>) -> std::fmt::Result {
            write!(formatter, "{}: {}", self.0, self.1)
        }
    }

    impl<E: std::error::Error + 'static> std::error::Error for Wrapper<E> {
        fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
            Some(&self.1)
        }
    }

    /// An error whose `Display` does not repeat its cause.
    #[derive(Debug)]
    struct Opaque<E>(&'static str, E);

    impl<E> Display for Opaque<E> {
        fn fmt(&self, formatter: &mut Formatter<'_>) -> std::fmt::Result {
            formatter.write_str(self.0)
        }
    }

    impl<E: std::error::Error + 'static> std::error::Error for Opaque<E> {
        fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
            Some(&self.1)
        }
    }

    /// An error whose `Display` puts its cause in parentheses.
    #[derive(Debug)]
    struct Parenthesized<E>(&'static str, E);

    impl<E: std::error::Error> Display for Parenthesized<E> {
        fn fmt(&self, formatter: &mut Formatter<'_>) -> std::fmt::Result {
            write!(formatter, "{} ({})", self.0, self.1)
        }
    }

    impl<E: std::error::Error + 'static> std::error::Error for Parenthesized<E> {
        fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
            Some(&self.1)
        }
    }

    const DIRECT: &str =
        "execution error: runtime admission background_task_saturated: requested 1, available 0";
    const NESTED: &str = "execution error: runtime admission background_task_saturated: \
                          requested 1, available 0 (in consumer publication permit)";
    const REFUSAL_TEXT: &str = "runtime admission background_task_saturated";

    fn refusal(retryable: bool) -> RuntimeAdmissionError {
        RuntimeAdmissionError {
            code: RuntimeAdmissionCode::BackgroundTaskSaturated,
            requested: 1,
            available: 0,
            retryable,
        }
    }

    fn expected(retryable: bool) -> RuntimeAdmissionRefusal {
        RuntimeAdmissionRefusal::new("background_task_saturated", 1, 0, retryable)
    }

    fn context(error: &HawDBError) -> Option<&str> {
        match error {
            HawDBError::RuntimeAdmissionRefused(refusal) => refusal.context.as_deref(),
            other => panic!("expected a typed admission refusal, got {other:?}"),
        }
    }

    #[test]
    fn admission_refusal_in_the_cause_chain_stays_typed() {
        for retryable in [true, false] {
            let direct = HawDBError::RuntimeAdmissionRefused(expected(retryable));
            let nested = HawDBError::RuntimeAdmissionRefused(
                expected(retryable).with_context("publication refused"),
            );
            for (error, expected) in [
                (HawDBError::from(refusal(retryable)), &direct),
                (
                    HawDBError::from_execution_error(refusal(retryable)),
                    &direct,
                ),
                (
                    HawDBError::from_execution_error(expected(retryable)),
                    &direct,
                ),
                (
                    HawDBError::from_execution_error(HawDBError::from(refusal(retryable))),
                    &direct,
                ),
                (
                    HawDBError::from_execution_error(std::io::Error::other(refusal(retryable))),
                    &direct,
                ),
                (
                    HawDBError::from_execution_error(std::io::Error::other(HawDBError::from(
                        refusal(retryable),
                    ))),
                    &direct,
                ),
                (
                    HawDBError::from_execution_error(Wrapper(
                        "publication refused",
                        refusal(retryable),
                    )),
                    &nested,
                ),
            ] {
                assert_eq!(&error, expected);
                assert_eq!(error.code(), "runtime_admission_refused");
                assert_eq!(error.is_retryable(), retryable);
            }
        }
    }

    #[test]
    fn direct_refusal_display_is_unchanged() {
        for error in [
            HawDBError::from(refusal(true)),
            HawDBError::from_execution_error(refusal(true)),
            HawDBError::from_execution_error(expected(true)),
            HawDBError::from_execution_error(HawDBError::from(refusal(true))),
            HawDBError::from_execution_error(std::io::Error::other(refusal(true))),
        ] {
            assert_eq!(error.to_string(), DIRECT);
            assert_eq!(context(&error), None);
        }
        assert_eq!(
            expected(true)
                .with_waited(Some(Duration::from_millis(250)))
                .to_string(),
            "runtime admission background_task_saturated: requested 1, available 0, \
             after 250 ms queued"
        );
    }

    #[test]
    fn nested_refusal_display_keeps_the_outer_context_once() {
        for retryable in [true, false] {
            let error = HawDBError::from_execution_error(Wrapper(
                "consumer publication permit",
                refusal(retryable),
            ));
            assert_eq!(
                error,
                HawDBError::RuntimeAdmissionRefused(
                    expected(retryable).with_context("consumer publication permit")
                )
            );
            assert_eq!(error.code(), "runtime_admission_refused");
            assert_eq!(error.is_retryable(), retryable);
            let HawDBError::RuntimeAdmissionRefused(refusal) = &error else {
                unreachable!()
            };
            assert_eq!(refusal.code, "background_task_saturated");
            let text = error.to_string();
            assert_eq!(text, NESTED);
            assert_eq!(text.matches("consumer publication permit").count(), 1);
            assert_eq!(text.matches(REFUSAL_TEXT).count(), 1);
        }
    }

    #[test]
    fn nested_refusal_context_composes_with_waited_and_existing_context() {
        let waited = expected(true).with_waited(Some(Duration::from_millis(250)));
        let error = HawDBError::from_execution_error(Wrapper(
            "consumer publication permit",
            HawDBError::RuntimeAdmissionRefused(waited.clone()),
        ));
        assert_eq!(
            error.to_string(),
            "execution error: runtime admission background_task_saturated: requested 1, \
             available 0, after 250 ms queued (in consumer publication permit)"
        );
        // Several wrappers: outermost first, each layer's own text once.
        let error = HawDBError::from_execution_error(Wrapper(
            "search projection",
            Wrapper("consumer publication permit", waited.clone()),
        ));
        assert_eq!(
            context(&error),
            Some("search projection: consumer publication permit")
        );
        // Re-wrapping an already contextualised refusal prepends the new
        // outer context without repeating the old one.
        let inner = HawDBError::from_execution_error(Wrapper(
            "consumer publication permit",
            waited.clone(),
        ));
        let error = HawDBError::from_execution_error(Wrapper("search projection", inner));
        assert_eq!(
            context(&error),
            Some("search projection: consumer publication permit")
        );
        let text = error.to_string();
        assert_eq!(text.matches("consumer publication permit").count(), 1);
        assert_eq!(text.matches("search projection").count(), 1);
        assert_eq!(text.matches(REFUSAL_TEXT).count(), 1);
        assert!(
            text.contains(", after 250 ms queued (in search projection: "),
            "{text}"
        );
        // A refusal that is the top-level error keeps its context as is.
        let error = HawDBError::from_execution_error(waited.clone().with_context("step"));
        assert_eq!(context(&error), Some("step"));
        assert_eq!(error.code(), "runtime_admission_refused");
        assert!(error.is_retryable());
    }

    #[test]
    fn io_wrapped_refusal_keeps_the_outer_context() {
        // A context inside the io::Error.
        let error = HawDBError::from_execution_error(std::io::Error::other(Wrapper(
            "consumer publication permit",
            refusal(true),
        )));
        assert_eq!(error.to_string(), NESTED);
        // A context around a transparent io::Error.
        let error = HawDBError::from_execution_error(Wrapper(
            "consumer publication permit",
            std::io::Error::other(refusal(true)),
        ));
        assert_eq!(error.to_string(), NESTED);
        assert_eq!(error.code(), "runtime_admission_refused");
        assert!(error.is_retryable());
    }

    #[test]
    fn outer_context_never_repeats_the_refusal_text() {
        // A wrapper that does not print its cause contributes its whole text.
        let error =
            HawDBError::from_execution_error(Opaque("consumer publication permit", refusal(false)));
        assert_eq!(error.to_string(), NESTED);
        // A wrapper that prints its cause mid-text contributes the text before.
        let error = HawDBError::from_execution_error(Parenthesized(
            "consumer publication permit",
            refusal(false),
        ));
        assert_eq!(error.to_string(), NESTED);
        assert!(!error.is_retryable());
    }

    #[test]
    fn task_stop_still_wins_over_admission_text() {
        assert!(matches!(
            HawDBError::from_execution_error(crate::RuntimeCancellationReason::Cancelled),
            HawDBError::RuntimeTaskStopped(crate::RuntimeCancellationReason::Cancelled)
        ));
    }
}

impl HawDBError {
    /// A stable, machine-readable code for this error, in `snake_case`.
    ///
    /// Codes are public API: hosts may branch on them and persist them, and
    /// they do not change when a variant is renamed in Rust. They equal the
    /// `kind` the C ABI (`hawdb-ffi`) has always reported for these errors.
    /// A runtime admission refusal additionally carries its reason in
    /// [`RuntimeAdmissionRefusal::code`].
    pub const fn code(&self) -> &'static str {
        match self {
            Self::Parse(..) => "parse",
            Self::Semantic(..) => "semantic",
            Self::Storage(..) => "storage",
            Self::DiskCapacity(..) => "disk_capacity",
            Self::StoragePermissionDenied {
                reason: StoragePermissionReason::FileInUse,
                ..
            } => "storage_file_in_use",
            Self::StoragePermissionDenied { .. } => "storage_permission_denied",
            Self::StorageWritesFenced { .. } => "storage_writes_fenced",
            Self::LiveOverlayLimitExceeded { .. } => "live_overlay_limit_exceeded",
            Self::CheckpointCaptureLimitExceeded { .. } => "checkpoint_capture_limit_exceeded",
            Self::OutOfCoreDeltaLimitExceeded { .. } => "out_of_core_delta_limit_exceeded",
            Self::WalLimitExceeded { .. } => "wal_limit_exceeded",
            Self::Constraint { .. } => "constraint",
            Self::Schema { .. } => "schema",
            Self::FileDescriptors(..) => "file_descriptors",
            Self::StorageIntegrity(..) => "storage_integrity",
            Self::WalRecoveryIo { .. } => "wal_recovery_io",
            Self::UnsupportedStorageFormat(..) => "unsupported_storage_format",
            Self::StorageUpgrade(..) => "storage_upgrade",
            Self::PublishOutcomeUnknown { .. } => "publish_outcome_unknown",
            Self::ProjectionBusy => "projection_busy",
            Self::SearchProjectionMismatch { .. } => "search_projection_mismatch",
            Self::SearchProjectionRebuildRefused { .. } => "search_projection_rebuild_refused",
            Self::SearchProjectionRebuildRequired { .. } => "search_projection_rebuild_required",
            Self::SearchProjectionEpochAdvanceRefused { .. } => {
                "search_projection_epoch_advance_refused"
            }
            Self::SearchProjectionPrefixBehindSource { .. } => {
                "search_projection_prefix_behind_source"
            }
            Self::SearchProjectionBatchBudgetExceeded { .. } => {
                "search_projection_batch_budget_exceeded"
            }
            Self::SearchProductionQualificationGraphEpochMismatch { .. } => {
                "search_production_qualification_graph_epoch_mismatch"
            }
            Self::SearchProductionQualificationRefused { .. } => {
                "search_production_qualification_refused"
            }
            Self::SearchProjectionOwnershipMismatch { .. } => {
                "search_projection_ownership_mismatch"
            }
            Self::SearchProjectionOwnershipMarkerCorrupt { .. } => {
                "search_projection_ownership_marker_corrupt"
            }
            Self::SearchProjectionIntegrity { .. } => "search_projection_integrity",
            Self::Execution(..) => "execution",
            Self::ResourceBudgetExceeded(..) => "resource_budget_exceeded",
            Self::ReadBudgetExceeded(..) => "read_budget_exceeded",
            Self::WalRecordLimitExceeded(..) => "wal_record_limit_exceeded",
            Self::RuntimeAdmissionRefused(..) => "runtime_admission_refused",
            Self::RuntimeIoWaveReservationExceeded { .. } => "runtime_io_wave_reservation_exceeded",
            Self::RuntimeTaskStopped(..) => "runtime_task_stopped",
            Self::GraphExpansionCandidateLimitExceeded { .. } => {
                "graph_expansion_candidate_limit_exceeded"
            }
            Self::GraphExpansionPayloadLimitExceeded { .. } => {
                "graph_expansion_payload_limit_exceeded"
            }
            Self::TransactionConflict { .. } => "transaction_conflict",
            Self::TransactionRetryRequired(..) => "transaction_retry_required",
            Self::TransactionReadDependencyRefused { .. } => "transaction_read_dependency_refused",
            Self::AppendSequenceExhausted { .. } => "append_sequence_exhausted",
            Self::CapabilityUnavailable { .. } => "capability_unavailable",
            Self::SchemaMigrationRequired { .. } => "system_schema_upgrade_required",
            Self::ReadOnly { .. } => "read_only",
            Self::BranchCommandUnsupported { .. } => "branch_command_unsupported",
            Self::BranchBusy { .. } => "branch_busy",
            Self::BranchEvidenceBudgetExceeded { .. } => "branch_evidence_budget_exceeded",
            Self::BranchReclamationBlocked { .. } => "branch_reclamation_blocked",
        }
    }

    /// PostgreSQL-compatible SQLSTATE for disk capacity and configured storage
    /// limits. Unmapped errors return None; this is not a complete SQLSTATE map.
    /// The code describes the cause, not retry safety or commit outcome.
    pub const fn sqlstate(&self) -> Option<&'static str> {
        match self {
            Self::DiskCapacity(error) => Some(error.sqlstate()),
            Self::LiveOverlayLimitExceeded { .. }
            | Self::CheckpointCaptureLimitExceeded { .. }
            | Self::OutOfCoreDeltaLimitExceeded { .. }
            | Self::WalLimitExceeded { .. }
            | Self::WalRecordLimitExceeded(_) => Some("53400"),
            _ => None,
        }
    }

    /// Whether retrying the whole statement or transaction can succeed
    /// without any change by the caller.
    ///
    /// True for:
    /// - [`HawDBError::BranchBusy`]: a capacity or lease refusal (automatic
    ///   checkpoint capacity, live-overlay headroom, branch or catalog
    ///   leases, an apply already in progress). It is returned before the
    ///   operation applied anything.
    /// - [`HawDBError::ProjectionBusy`]: another operation runs on the same
    ///   search consumer; returned before any side effect.
    /// - [`HawDBError::RuntimeAdmissionRefused`] when the refusal itself is
    ///   retryable (transient pressure; nothing ran).
    /// - [`HawDBError::ResourceBudgetExceeded`] when
    ///   [`ResourceBudgetError::retryable`] is set: the request fits the
    ///   runtime governor's memory capacity but other work holds that memory.
    ///   A request above the capacity, or above a configured or per-query
    ///   budget, is not retryable (0.42; earlier releases never retried it).
    /// - [`HawDBError::TransactionConflict`] and
    ///   [`HawDBError::TransactionRetryRequired`]: retry the complete
    ///   transaction, never only the failed statement.
    ///
    /// Retry with backoff. Everything else is not retryable as is.
    ///
    /// # Scope of the retry
    /// - `BranchBusy`, `ProjectionBusy`, a retryable admission refusal and a
    ///   retryable resource-budget refusal:
    ///   repeat the same call unchanged. Inside an explicit transaction the
    ///   refused statement applied nothing, so the transaction may retry
    ///   that statement.
    /// - `TransactionConflict` and `TransactionRetryRequired`: roll back and
    ///   rerun the **whole transaction** from its beginning, re-reading what
    ///   it read. Retrying only the failed statement is wrong.
    pub const fn is_retryable(&self) -> bool {
        match self {
            Self::BranchBusy { .. }
            | Self::ProjectionBusy
            | Self::TransactionConflict { .. }
            | Self::TransactionRetryRequired(_) => true,
            Self::RuntimeAdmissionRefused(refusal) => refusal.retryable,
            Self::ResourceBudgetExceeded(refusal) => refusal.retryable,
            Self::OutOfCoreDeltaLimitExceeded { limit, .. } => limit.is_retryable(),
            Self::WalLimitExceeded { limit, .. } => limit.is_retryable(),
            Self::StorageUpgrade(error) => error.is_retryable(),
            _ => false,
        }
    }
}

/// One sample of every [`HawDBError`] variant, for tests in this and other
/// crates that must cover each error code (#2056). Not API.
///
/// `variant_ordinal` below matches every variant exhaustively, and the
/// tests require these samples to cover each of its ordinals once, so a new
/// variant cannot be added without a sample here.
#[doc(hidden)]
pub fn every_variant_sample() -> Vec<HawDBError> {
    vec![
        HawDBError::Parse("sample".into()),
        HawDBError::Semantic("sample".into()),
        HawDBError::Storage("sample".into()),
        HawDBError::DiskCapacity(DiskCapacityError {
            kind: DiskCapacityErrorKind::StorageFull,
            recovery: DiskCapacityRecovery::ReopenRequired,
            operation: "sample".into(),
            os_code: None,
            message: "sample".into(),
        }),
        HawDBError::Constraint {
            surface: RelationalErrorSurface::Storage,
            message: "sample".into(),
        },
        HawDBError::Schema {
            surface: RelationalErrorSurface::Execution,
            message: "sample".into(),
        },
        HawDBError::FileDescriptors(FileDescriptorError::BudgetExceeded {
            requested: 2,
            available: 1,
            limit: 8,
        }),
        HawDBError::StorageIntegrity("sample".into()),
        HawDBError::WalRecoveryIo {
            operation: WalRecoveryOperation::ReadRetainedPrefix,
            kind: std::io::ErrorKind::Other,
            os_code: None,
            message: "sample".into(),
        },
        HawDBError::UnsupportedStorageFormat(StorageFormatError::UnsupportedVersion {
            format: WAL_FILE_FORMAT,
            found: 2,
            supported: 1,
        }),
        HawDBError::StorageUpgrade(StorageUpgradeError::StorageUpgradeRequired {
            from: 1,
            to: 2,
            layout: "legacy".into(),
        }),
        HawDBError::PublishOutcomeUnknown {
            destination: "/sample".into(),
            message: "sample".into(),
        },
        HawDBError::StoragePermissionDenied {
            reason: StoragePermissionReason::PermissionDenied,
            path: Some("/sample".into()),
            message: "sample".into(),
        },
        HawDBError::StorageWritesFenced {
            reason: StorageWritesFencedReason::PublishOutcomeUnknown,
            message: "sample".into(),
        },
        HawDBError::LiveOverlayLimitExceeded {
            limit: Box::new(LiveOverlayLimitError::single_commit(
                LiveOverlayKind::Row,
                Some(3),
                Some(30),
                2,
                20,
            )),
            message: "sample".into(),
        },
        HawDBError::CheckpointCaptureLimitExceeded {
            limit: Box::new(CheckpointCaptureLimitError::exceeded(
                CheckpointCaptureLimit::Entries,
                3,
                2,
                "sample",
            )),
            message: "sample".into(),
        },
        HawDBError::OutOfCoreDeltaLimitExceeded {
            limit: Box::new(OutOfCoreDeltaLimitError::new(
                OutOfCoreDeltaLimitCause::OverLimit,
                3,
                2,
                4,
                true,
            )),
            message: "sample".into(),
        },
        HawDBError::WalLimitExceeded {
            limit: Box::new(WalLimitError::new(WalLimitCause::OverLimit, 3, 2, 4, true)),
            message: "sample".into(),
        },
        HawDBError::ProjectionBusy,
        HawDBError::SearchProjectionMismatch {
            projection: Some("/sample".into()),
            message: "sample".into(),
        },
        HawDBError::SearchProjectionRebuildRequired {
            reason: SearchProjectionRebuildReason::ManifestLimitExceeded {
                manifest_bytes: 3,
                limit_bytes: 2,
            },
            projection: Some("/sample".into()),
            message: "sample".into(),
        },
        HawDBError::SearchProjectionRebuildRefused {
            reason: SearchProjectionRebuildRefusal::TargetExists,
            target: "/sample".into(),
            message: "sample".into(),
        },
        HawDBError::SearchProjectionEpochAdvanceRefused {
            reason: SearchProjectionEpochAdvanceRefusal::ProjectionChanged,
            source_graph_commit_epoch: Some(1),
            target_graph_commit_epoch: 2,
            message: "sample".into(),
        },
        HawDBError::SearchProjectionPrefixBehindSource {
            complete_through_commit_epoch: 1,
            source_commit_epoch: 2,
        },
        HawDBError::SearchProjectionBatchBudgetExceeded {
            budget: SearchProjectionBatchBudget::ChangeBatch,
            commit_epoch: Some(1),
            required_operations: 2,
            limit: 1,
        },
        HawDBError::SearchProductionQualificationGraphEpochMismatch {
            expected_canonical_graph_commit_epoch: 1,
            opened_graph_commit_epoch: 2,
        },
        HawDBError::SearchProductionQualificationRefused {
            blocker_codes: vec!["sample".into()],
        },
        HawDBError::SearchProjectionOwnershipMismatch {
            projection: "/sample".into(),
            recorded: vec!["node".into()],
            requested: vec!["edge".into()],
        },
        HawDBError::SearchProjectionOwnershipMarkerCorrupt {
            projection: "/sample".into(),
            marker: "sample".into(),
            message: "sample".into(),
        },
        HawDBError::SearchProjectionIntegrity {
            detail: "sample".into(),
            artifact: Some(SearchProjectionArtifact {
                kind: "sample".into(),
                path: "sample".into(),
            }),
        },
        HawDBError::Execution("sample".into()),
        HawDBError::from(ResourceBudgetError {
            resource: ResourceBudgetKind::MemoryBytes,
            scope: ResourceBudgetScope::Query,
            owner: "sample".into(),
            memory_class: None,
            requested: 2,
            used: 1,
            budget: 2,
            budget_option: ResourceBudgetOption::ExecutionMemoryConfigQueryMemoryBytes,
            message: "sample".into(),
            retryable: false,
        }),
        HawDBError::read_budget_exceeded(ReadBudgetResource::Rows, 1, "sample"),
        HawDBError::WalRecordLimitExceeded(Box::new(WalRecordLimitError {
            limit: WalRecordLimit::RecordBytes,
            requested: 2,
            maximum: 1,
        })),
        HawDBError::RuntimeAdmissionRefused(RuntimeAdmissionRefusal::new(
            "memory_tight",
            2,
            1,
            true,
        )),
        HawDBError::RuntimeIoWaveReservationExceeded {
            requested_slots: 2,
            reserved_slots: 1,
        },
        HawDBError::RuntimeTaskStopped(crate::RuntimeCancellationReason::Cancelled),
        HawDBError::GraphExpansionCandidateLimitExceeded {
            requested: 2,
            limit: 1,
        },
        HawDBError::GraphExpansionPayloadLimitExceeded {
            requested: 2,
            limit: 1,
        },
        HawDBError::TransactionConflict {
            read_epoch: 1,
            committed_epoch: 2,
            key: "sample".into(),
        },
        HawDBError::TransactionRetryRequired(Box::new(TransactionRetryError {
            transaction_id: 1,
            reason: TransactionRetryReason::Deadlock {
                wait_cycle: vec![1, 2],
                wait_edges: Vec::new(),
            },
            already_aborted: false,
        })),
        HawDBError::TransactionReadDependencyRefused {
            reason: "sample".into(),
        },
        HawDBError::AppendSequenceExhausted {
            table: "sample".into(),
            watermark: 1,
            requested: 2,
        },
        HawDBError::CapabilityUnavailable {
            capability: RuntimeCapability::VectorSearch,
        },
        HawDBError::SchemaMigrationRequired {
            owner: "sample".into(),
            installed_version: 1,
            expected_version: 2,
        },
        HawDBError::ReadOnly { operation: "write" },
        HawDBError::BranchCommandUnsupported {
            command: "sample",
            context: "sample",
        },
        HawDBError::branch_busy("sample"),
        HawDBError::BranchEvidenceBudgetExceeded {
            resource: "sample",
            requested: 2,
            limit: 1,
        },
        HawDBError::BranchReclamationBlocked {
            branch_id: crate::Uuid::nil(),
            catalog_revision: 1,
            metadata_revision: 2,
            cause: Box::new(HawDBError::Storage("sample".into())),
        },
    ]
}

impl HawDBError {
    /// Every stable [`HawDBError::code`]: one per variant, in variant order,
    /// followed by the codes a variant reports for particular reasons
    /// (`storage_file_in_use`, #2188).
    ///
    /// Hosts can check that they classify each code explicitly, so a variant
    /// or reason code added by a newer HawDB fails their test instead of
    /// falling into a fallback arm. Built from the same per-variant samples the
    /// exhaustive `variant_ordinal` match guards, so it cannot omit a variant
    /// (#2056).
    pub fn all_codes() -> &'static [&'static str] {
        static CODES: std::sync::OnceLock<Vec<&'static str>> = std::sync::OnceLock::new();
        CODES.get_or_init(|| {
            let mut samples = every_variant_sample();
            samples.sort_by_key(variant_ordinal);
            assert_eq!(samples.len(), VARIANT_COUNT, "one sample per variant");
            samples
                .iter()
                .chain(&reason_code_samples())
                .map(HawDBError::code)
                .collect()
        })
    }
}

/// One sample for each code a variant reports for a particular reason, beyond
/// its variant code. Not API.
#[doc(hidden)]
pub fn reason_code_samples() -> Vec<HawDBError> {
    vec![HawDBError::StoragePermissionDenied {
        reason: StoragePermissionReason::FileInUse,
        path: None,
        message: "sample".into(),
    }]
}

/// The number of `HawDBError` variants; see `variant_ordinal`.
const VARIANT_COUNT: usize = 50;

/// A distinct index in `0..VARIANT_COUNT` for each variant. `#[non_exhaustive]`
/// does not relax exhaustiveness inside this crate, so this match has no
/// wildcard arm and adding a variant fails to compile until it gets an
/// ordinal here, a raised `VARIANT_COUNT` and a sample in
/// `every_variant_sample` (#2056).
/// Compiled outside tests too, so `cargo check` alone catches a missing arm.
fn variant_ordinal(error: &HawDBError) -> usize {
    match error {
        HawDBError::Parse(..) => 0,
        HawDBError::Semantic(..) => 1,
        HawDBError::Storage(..) => 2,
        HawDBError::Constraint { .. } => 3,
        HawDBError::Schema { .. } => 4,
        HawDBError::FileDescriptors(..) => 5,
        HawDBError::StorageIntegrity(..) => 6,
        HawDBError::WalRecoveryIo { .. } => 7,
        HawDBError::UnsupportedStorageFormat(..) => 8,
        HawDBError::PublishOutcomeUnknown { .. } => 9,
        HawDBError::StoragePermissionDenied { .. } => 10,
        HawDBError::ProjectionBusy => 11,
        HawDBError::SearchProjectionMismatch { .. } => 12,
        HawDBError::SearchProjectionRebuildRefused { .. } => 13,
        HawDBError::SearchProjectionEpochAdvanceRefused { .. } => 14,
        HawDBError::SearchProjectionPrefixBehindSource { .. } => 15,
        HawDBError::SearchProjectionBatchBudgetExceeded { .. } => 16,
        HawDBError::SearchProductionQualificationGraphEpochMismatch { .. } => 17,
        HawDBError::SearchProductionQualificationRefused { .. } => 18,
        HawDBError::SearchProjectionOwnershipMismatch { .. } => 19,
        HawDBError::SearchProjectionOwnershipMarkerCorrupt { .. } => 20,
        HawDBError::Execution(..) => 21,
        HawDBError::ResourceBudgetExceeded(..) => 22,
        HawDBError::ReadBudgetExceeded(..) => 23,
        HawDBError::WalRecordLimitExceeded(..) => 24,
        HawDBError::RuntimeAdmissionRefused(..) => 25,
        HawDBError::RuntimeIoWaveReservationExceeded { .. } => 26,
        HawDBError::RuntimeTaskStopped(..) => 27,
        HawDBError::GraphExpansionCandidateLimitExceeded { .. } => 28,
        HawDBError::GraphExpansionPayloadLimitExceeded { .. } => 29,
        HawDBError::TransactionConflict { .. } => 30,
        HawDBError::TransactionRetryRequired(..) => 31,
        HawDBError::TransactionReadDependencyRefused { .. } => 32,
        HawDBError::AppendSequenceExhausted { .. } => 33,
        HawDBError::CapabilityUnavailable { .. } => 34,
        HawDBError::SchemaMigrationRequired { .. } => 35,
        HawDBError::ReadOnly { .. } => 36,
        HawDBError::BranchCommandUnsupported { .. } => 37,
        HawDBError::BranchBusy { .. } => 38,
        HawDBError::BranchEvidenceBudgetExceeded { .. } => 39,
        HawDBError::BranchReclamationBlocked { .. } => 40,
        HawDBError::LiveOverlayLimitExceeded { .. } => 41,
        HawDBError::CheckpointCaptureLimitExceeded { .. } => 42,
        HawDBError::OutOfCoreDeltaLimitExceeded { .. } => 43,
        HawDBError::WalLimitExceeded { .. } => 44,
        HawDBError::SearchProjectionRebuildRequired { .. } => 45,
        HawDBError::StorageWritesFenced { .. } => 46,
        HawDBError::DiskCapacity(..) => 47,
        HawDBError::SearchProjectionIntegrity { .. } => 48,
        HawDBError::StorageUpgrade(..) => 49,
    }
}

#[cfg(test)]
mod code_tests {
    use super::*;

    fn admission(retryable: bool) -> HawDBError {
        HawDBError::RuntimeAdmissionRefused(RuntimeAdmissionRefusal::new(
            "memory_tight",
            2,
            1,
            retryable,
        ))
    }

    /// An immediate refusal keeps its pre-0.42 text; a refusal after a wait
    /// appends how long it waited, as an admission refusal does (#1933).
    #[test]
    fn branch_busy_displays_its_wait_only_when_it_waited() {
        let immediate = HawDBError::branch_busy("automatic checkpoint capacity");
        assert_eq!(
            immediate.to_string(),
            "branch is busy: automatic checkpoint capacity"
        );
        let waited = HawDBError::branch_busy_after(
            "automatic checkpoint capacity",
            Some(crate::time::Duration::from_millis(5_250)),
        );
        assert_eq!(
            waited.to_string(),
            "branch is busy: automatic checkpoint capacity, after 5250 ms waiting"
        );
        assert!(matches!(
            waited,
            HawDBError::BranchBusy {
                resource: "automatic checkpoint capacity",
                waited: Some(_),
                ..
            }
        ));
        assert_eq!(
            HawDBError::branch_busy_after("x", None),
            HawDBError::branch_busy("x")
        );
    }

    /// Codes are public API: this table may only grow.
    #[test]
    fn codes_are_stable() {
        let cases = [
            (
                HawDBError::branch_busy("automatic checkpoint capacity"),
                "branch_busy",
                true,
            ),
            (
                HawDBError::branch_busy_after(
                    "automatic checkpoint capacity",
                    Some(crate::time::Duration::from_millis(5)),
                ),
                "branch_busy",
                true,
            ),
            (HawDBError::ProjectionBusy, "projection_busy", true),
            (admission(true), "runtime_admission_refused", true),
            (admission(false), "runtime_admission_refused", false),
            (
                HawDBError::TransactionConflict {
                    read_epoch: 1,
                    committed_epoch: 2,
                    key: "k".into(),
                },
                "transaction_conflict",
                true,
            ),
            (
                HawDBError::RuntimeTaskStopped(crate::RuntimeCancellationReason::Cancelled),
                "runtime_task_stopped",
                false,
            ),
            (
                HawDBError::ReadOnly { operation: "write" },
                "read_only",
                false,
            ),
            (
                HawDBError::SchemaMigrationRequired {
                    owner: "app".into(),
                    installed_version: 1,
                    expected_version: 2,
                },
                "system_schema_upgrade_required",
                false,
            ),
            (HawDBError::Execution("x".into()), "execution", false),
            (
                HawDBError::StorageIntegrity("x".into()),
                "storage_integrity",
                false,
            ),
            (
                HawDBError::StoragePermissionDenied {
                    reason: StoragePermissionReason::PermissionDenied,
                    path: Some("/x".into()),
                    message: "x".into(),
                },
                "storage_permission_denied",
                false,
            ),
            (
                HawDBError::StoragePermissionDenied {
                    reason: StoragePermissionReason::FileInUse,
                    path: Some("/x".into()),
                    message: "x".into(),
                },
                "storage_file_in_use",
                false,
            ),
            (
                HawDBError::StorageWritesFenced {
                    reason: StorageWritesFencedReason::SidecarPublishFailed,
                    message: "x".into(),
                },
                "storage_writes_fenced",
                false,
            ),
            (
                HawDBError::LiveOverlayLimitExceeded {
                    limit: Box::new(LiveOverlayLimitError::retained(
                        LiveOverlayKind::Index,
                        1,
                        10,
                        2,
                        20,
                        2,
                        20,
                    )),
                    message: "x".into(),
                },
                "live_overlay_limit_exceeded",
                false,
            ),
            (
                HawDBError::CheckpointCaptureLimitExceeded {
                    limit: Box::new(CheckpointCaptureLimitError::other("x")),
                    message: "x".into(),
                },
                "checkpoint_capture_limit_exceeded",
                false,
            ),
            (
                HawDBError::out_of_core_delta_limit_exceeded(OutOfCoreDeltaLimitError::new(
                    OutOfCoreDeltaLimitCause::OverLimit,
                    10,
                    5,
                    12,
                    true,
                )),
                "out_of_core_delta_limit_exceeded",
                true,
            ),
            (
                HawDBError::out_of_core_delta_limit_exceeded(OutOfCoreDeltaLimitError::new(
                    OutOfCoreDeltaLimitCause::OverLimit,
                    0,
                    13,
                    12,
                    false,
                )),
                "out_of_core_delta_limit_exceeded",
                false,
            ),
            (
                HawDBError::WalLimitExceeded {
                    limit: Box::new(WalLimitError::new(
                        WalLimitCause::OverLimit,
                        90,
                        20,
                        100,
                        true,
                    )),
                    message: "x".into(),
                },
                "wal_limit_exceeded",
                true,
            ),
            (
                HawDBError::WalLimitExceeded {
                    limit: Box::new(WalLimitError::new(
                        WalLimitCause::OverLimit,
                        0,
                        101,
                        100,
                        false,
                    )),
                    message: "x".into(),
                },
                "wal_limit_exceeded",
                false,
            ),
            (
                HawDBError::SearchProjectionRebuildRequired {
                    reason: SearchProjectionRebuildReason::ManifestLimitExceeded {
                        manifest_bytes: 3,
                        limit_bytes: 2,
                    },
                    projection: None,
                    message: "x".into(),
                },
                "search_projection_rebuild_required",
                false,
            ),
        ];
        for (error, code, retryable) in cases {
            assert_eq!(error.code(), code, "{error:?}");
            assert_eq!(error.is_retryable(), retryable, "{error:?}");
        }
    }

    /// An over-limit search manifest (#2117) is its own non-retryable code
    /// and does not display as a storage error, so hosts do not take it
    /// for corruption.
    #[test]
    fn search_projection_rebuild_required_is_not_a_storage_error() {
        let error = HawDBError::SearchProjectionRebuildRequired {
            reason: SearchProjectionRebuildReason::ManifestLimitExceeded {
                manifest_bytes: 1_100_000,
                limit_bytes: 1_048_576,
            },
            projection: Some("/data/search".into()),
            message: "rebuild it".into(),
        };
        assert_eq!(error.code(), "search_projection_rebuild_required");
        assert!(!error.is_retryable());
        assert_eq!(
            error.to_string(),
            "search projection rebuild required (manifest_limit_exceeded): rebuild it"
        );
        assert!(HawDBError::all_codes().contains(&"search_projection_rebuild_required"));
    }

    #[test]
    fn every_variant_has_exactly_one_sample() {
        let mut seen = [0usize; VARIANT_COUNT];
        for error in every_variant_sample() {
            let ordinal = variant_ordinal(&error);
            assert!(ordinal < VARIANT_COUNT, "{error:?}");
            seen[ordinal] += 1;
        }
        for (ordinal, count) in seen.iter().enumerate() {
            assert_eq!(*count, 1, "variant ordinal {ordinal} has {count} samples");
        }
    }

    #[test]
    fn all_codes_lists_every_variant_code_once_in_variant_order() {
        let codes = HawDBError::all_codes();
        let reasons = reason_code_samples();
        assert_eq!(codes.len(), VARIANT_COUNT + reasons.len());
        for error in every_variant_sample() {
            assert_eq!(codes[variant_ordinal(&error)], error.code(), "{error:?}");
        }
        for (index, error) in reasons.iter().enumerate() {
            assert_eq!(codes[VARIANT_COUNT + index], error.code(), "{error:?}");
        }
        assert!(codes.contains(&"storage_permission_denied"));
        assert!(codes.contains(&"storage_file_in_use"));
        let distinct: std::collections::BTreeSet<_> = codes.iter().collect();
        assert_eq!(distinct.len(), codes.len(), "codes are distinct");
        assert_eq!(
            codes
                .iter()
                .filter(|code| **code == "storage_writes_fenced")
                .count(),
            1
        );
    }

    /// Every variant has its own non-empty `snake_case` code.
    #[test]
    fn every_variant_has_a_distinct_snake_case_code() {
        let mut codes = std::collections::BTreeMap::new();
        for error in every_variant_sample() {
            let code = error.code();
            assert!(!code.is_empty(), "{error:?}");
            assert!(
                code.bytes().all(|b| b.is_ascii_lowercase() || b == b'_')
                    && !code.starts_with('_')
                    && !code.ends_with('_')
                    && !code.contains("__"),
                "{code} is not snake_case: {error:?}"
            );
            if let Some(previous) = codes.insert(code, variant_ordinal(&error)) {
                panic!(
                    "{code} shared by variant ordinals {previous} and {}",
                    variant_ordinal(&error)
                );
            }
        }
        assert_eq!(codes.len(), VARIANT_COUNT);
    }
}

#[cfg(test)]
mod live_overlay_limit_tests {
    use super::*;

    fn limit() -> LiveOverlayLimitError {
        LiveOverlayLimitError::single_commit(LiveOverlayKind::Index, None, None, 1, 8)
    }

    /// Hosts that still parse the text see exactly the untyped refusal.
    #[test]
    fn displays_exactly_as_the_storage_error_it_replaces() {
        let message = "authoritative relational index could not stage commit 7: full";
        let typed = HawDBError::LiveOverlayLimitExceeded {
            limit: Box::new(limit()),
            message: message.into(),
        };
        assert_eq!(
            typed.to_string(),
            HawDBError::Storage(message.into()).to_string()
        );
        assert_eq!(typed.to_string(), format!("storage error: {message}"));
        assert!(!typed.is_retryable());
        assert_eq!(LiveOverlayKind::Row.as_str(), "row");
        assert_eq!(LiveOverlayKind::Index.as_str(), "index");
    }

    #[derive(Debug)]
    struct Wrapper(LiveOverlayLimitError);

    impl Display for Wrapper {
        fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
            f.write_str("relational admission failed: capture unavailable")
        }
    }

    impl std::error::Error for Wrapper {
        fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
            Some(&self.0)
        }
    }

    /// A limit anywhere in the cause chain is typed, with the message the
    /// untyped conversion would have produced, context included.
    #[test]
    fn a_limit_in_the_cause_chain_is_typed_with_the_untyped_message() {
        let error = HawDBError::from_storage_error(Wrapper(limit()));
        assert_eq!(
            error,
            HawDBError::LiveOverlayLimitExceeded {
                limit: Box::new(limit()),
                message: "relational admission failed: capture unavailable".into(),
            }
        );
        let error = HawDBError::from_storage_error_with_context(Wrapper(limit()), "commit 3");
        assert_eq!(
            error.to_string(),
            "storage error: commit 3: relational admission failed: capture unavailable"
        );
        assert!(matches!(error, HawDBError::LiveOverlayLimitExceeded { .. }));
    }
}

#[cfg(test)]
mod checkpoint_capture_limit_tests {
    use super::*;

    #[derive(Debug)]
    struct Wrapper(CheckpointCaptureLimitError);

    impl Display for Wrapper {
        fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
            Display::fmt(&self.0, f)
        }
    }

    impl std::error::Error for Wrapper {
        fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
            Some(&self.0)
        }
    }

    /// Hosts that still match the text see exactly the untyped refusal
    /// (#2065), with any context, and the refusal is not a storage failure.
    #[test]
    fn a_capture_limit_is_typed_and_displays_as_the_storage_error_it_replaces() {
        let limit = CheckpointCaptureLimitError::exceeded(
            CheckpointCaptureLimit::Bytes,
            67_111_250,
            67_108_864,
            "checkpoint capture uses 67111250 encoded bytes/5437384 conservative peak \
             bytes, exceeding limit 67108864",
        );
        let untyped = format!("storage error: {limit}");
        let error = HawDBError::from_storage_error(Wrapper(limit.clone()));
        assert_eq!(
            error,
            HawDBError::CheckpointCaptureLimitExceeded {
                limit: Box::new(limit.clone()),
                message: limit.to_string(),
            }
        );
        assert_eq!(error.to_string(), untyped);
        assert!(error.to_string().starts_with(
            "storage error: relational row checkpoint admission failed: checkpoint capture uses"
        ));
        assert_eq!(error.code(), "checkpoint_capture_limit_exceeded");
        assert!(!error.is_retryable());
        let error = HawDBError::from_storage_error_with_context(Wrapper(limit), "commit 3");
        assert!(matches!(
            &error,
            HawDBError::CheckpointCaptureLimitExceeded { limit, .. }
                if limit.limit == CheckpointCaptureLimit::Bytes
                    && limit.requested == Some(67_111_250)
                    && limit.maximum == Some(67_108_864)
        ));
        assert!(error
            .to_string()
            .starts_with("storage error: commit 3: relational row checkpoint admission failed: "));
        let other = CheckpointCaptureLimitError::other("accounting overflow");
        assert_eq!((other.requested, other.maximum), (None, None));
        assert_eq!(
            [
                CheckpointCaptureLimit::Entries,
                CheckpointCaptureLimit::Bytes,
                other.limit
            ]
            .map(CheckpointCaptureLimit::as_str),
            ["entries", "bytes", "other"]
        );
    }
}

#[cfg(test)]
mod out_of_core_delta_limit_tests {
    use super::*;

    #[derive(Debug)]
    struct Wrapper(OutOfCoreDeltaLimitError);

    impl Display for Wrapper {
        fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
            Display::fmt(&self.0, f)
        }
    }

    impl std::error::Error for Wrapper {
        fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
            Some(&self.0)
        }
    }

    /// Both causes display byte-for-byte as the untyped `Storage` refusals
    /// they replace (#2093), and retryability follows the mutation alone.
    #[test]
    fn delta_refusals_are_typed_and_display_as_the_storage_errors_they_replace() {
        let over =
            OutOfCoreDeltaLimitError::new(OutOfCoreDeltaLimitCause::OverLimit, 90, 30, 100, true);
        assert_eq!(over.projected_bytes, 120);
        let error = HawDBError::out_of_core_delta_limit_exceeded(over.clone());
        assert_eq!(
            error.to_string(),
            HawDBError::Storage(
                "out-of-core mutation delta admission rejected 120 estimated bytes under the 100 \
                 byte limit; checkpoint the database or raise max_out_of_core_delta_bytes"
                    .into()
            )
            .to_string()
        );
        assert_eq!(error.code(), "out_of_core_delta_limit_exceeded");
        assert!(error.is_retryable());
        assert!(!error.is_retryable_transaction_conflict());

        let pressure = OutOfCoreDeltaLimitError::new(
            OutOfCoreDeltaLimitCause::StoragePressure,
            40,
            55,
            100,
            true,
        );
        assert_eq!(
            HawDBError::out_of_core_delta_limit_exceeded(pressure).to_string(),
            "storage error: out-of-core mutation deferred by storage pressure at 95 estimated \
             bytes under the 100 byte limit; checkpoint the database before retrying"
        );

        let alone =
            OutOfCoreDeltaLimitError::new(OutOfCoreDeltaLimitCause::OverLimit, 0, 101, 100, false);
        assert!(!alone.is_retryable());
        assert!(!HawDBError::out_of_core_delta_limit_exceeded(alone).is_retryable());
        // Retryability is what the engine computed, not the hard limit: a
        // mutation within the limit but past the deferral threshold is not.
        let deferred_alone = OutOfCoreDeltaLimitError::new(
            OutOfCoreDeltaLimitCause::StoragePressure,
            1,
            95,
            100,
            false,
        );
        assert!(!deferred_alone.is_retryable());
        assert!(!HawDBError::out_of_core_delta_limit_exceeded(deferred_alone).is_retryable());
        let saturated = OutOfCoreDeltaLimitError::new(
            OutOfCoreDeltaLimitCause::OverLimit,
            u64::MAX,
            1,
            100,
            true,
        );
        assert_eq!(saturated.projected_bytes, u64::MAX);

        // Typed through nested wrappers, with any context kept in the text.
        let wrapped = HawDBError::from_storage_error(Wrapper(over.clone()));
        assert_eq!(wrapped, error);
        let contextual = HawDBError::from_storage_error_with_context(Wrapper(over), "replay");
        assert!(matches!(
            &contextual,
            HawDBError::OutOfCoreDeltaLimitExceeded { limit, .. } if limit.projected_bytes == 120
        ));
        assert!(contextual
            .to_string()
            .starts_with("storage error: replay: out-of-core mutation delta admission rejected"));
        assert_eq!(
            [
                OutOfCoreDeltaLimitCause::OverLimit,
                OutOfCoreDeltaLimitCause::StoragePressure
            ]
            .map(OutOfCoreDeltaLimitCause::as_str),
            ["over_limit", "storage_pressure"]
        );
    }

    /// A WAL limit refusal keeps its untyped text as `message` (#2093).
    #[test]
    fn wal_limit_refusals_display_their_message_and_follow_the_append_alone() {
        let message = "WAL append rejected by storage pressure: state=stop_mutation, \
                       projected_wal_bytes=120, max_wal_bytes=100, reasons=wal_hard_limit; \
                       checkpoint the database before retrying";
        let limit = WalLimitError::new(WalLimitCause::OverLimit, 90, 30, 100, true);
        assert_eq!(limit.projected_bytes, 120);
        let error = HawDBError::WalLimitExceeded {
            limit: Box::new(limit.clone()),
            message: message.into(),
        };
        assert_eq!(
            error.to_string(),
            HawDBError::Storage(message.into()).to_string()
        );
        assert_eq!(error.code(), "wal_limit_exceeded");
        assert!(error.is_retryable());
        assert!(
            !WalLimitError::new(WalLimitCause::StoragePressure, 0, 101, 100, false).is_retryable()
        );
        assert!(HawDBError::WalLimitExceeded {
            limit: Box::new(limit),
            message: message.into(),
        }
        .is_retryable());
        assert_eq!(
            [WalLimitCause::OverLimit, WalLimitCause::StoragePressure].map(WalLimitCause::as_str),
            ["over_limit", "storage_pressure"]
        );
    }
}

#[cfg(test)]
mod permission_denied_tests {
    use super::*;
    use std::io::{Error, ErrorKind};
    use std::path::{Path, PathBuf};

    /// #2188: Windows sharing and lock violations are a retryable
    /// `storage_file_in_use`, not a generic `storage` error.
    #[test]
    fn windows_sharing_and_lock_violations_map_to_file_in_use() {
        for code in [32, 33] {
            assert_eq!(
                StoragePermissionReason::of_windows_code(code),
                Some(StoragePermissionReason::FileInUse)
            );
        }
        assert_eq!(StoragePermissionReason::of_windows_code(5), None);
        let error = HawDBError::StoragePermissionDenied {
            reason: StoragePermissionReason::FileInUse,
            path: Some(PathBuf::from("/data/x")),
            message: "in use".into(),
        };
        assert_eq!(error.code(), "storage_file_in_use");
        // Transient, but the refused operation may have applied part of its
        // work: recover by reopening, not by repeating the call.
        assert!(!error.is_retryable());
        assert_eq!(StoragePermissionReason::FileInUse.as_str(), "file_in_use");
        assert!(
            error.to_string().contains("file in use by another process"),
            "{error}"
        );
        // #2220: a sharing or lock violation carries its path like every
        // other refusal; the native code stays readable through
        // `native_os_error`, though `raw_os_error()` no longer sees it.
        #[cfg(windows)]
        for code in [32, 33] {
            let labelled =
                with_permission_denied_path(Error::from_raw_os_error(code), Path::new("/data/x"));
            assert_eq!(labelled.raw_os_error(), None);
            assert_eq!(native_os_error(&labelled), Some(code));
            assert!(labelled.to_string().starts_with("/data/x: "), "{labelled}");
            let error = HawDBError::from(labelled);
            assert!(
                matches!(
                    &error,
                    HawDBError::StoragePermissionDenied {
                        reason: StoragePermissionReason::FileInUse,
                        path: Some(path),
                        ..
                    } if path == Path::new("/data/x")
                ),
                "{error:?}"
            );
            assert_eq!(error.code(), "storage_file_in_use");
            assert!(!error.is_retryable());
        }
    }

    /// #2220: the path label hides the native code from `raw_os_error()`;
    /// `native_os_error` still reads it, through nested `io::Error`s too.
    #[test]
    fn native_os_error_reads_through_the_path_label() {
        let code = if cfg!(windows) { 5 } else { 13 };
        let labelled =
            with_permission_denied_path(Error::from_raw_os_error(code), Path::new("/data/x"));
        assert_eq!(labelled.kind(), ErrorKind::PermissionDenied);
        assert_eq!(labelled.raw_os_error(), None);
        assert_eq!(native_os_error(&labelled), Some(code));
        let nested = Error::new(ErrorKind::PermissionDenied, labelled);
        assert_eq!(native_os_error(&nested), Some(code));
        assert_eq!(native_os_error(&Error::from_raw_os_error(2)), Some(2));
        assert_eq!(native_os_error(&Error::other("no native code")), None);
    }

    #[test]
    fn a_refusal_with_a_path_keeps_its_kind_and_reports_the_path() {
        for (kind, reason) in [
            (
                ErrorKind::PermissionDenied,
                StoragePermissionReason::PermissionDenied,
            ),
            (
                ErrorKind::ReadOnlyFilesystem,
                StoragePermissionReason::ReadOnlyFilesystem,
            ),
        ] {
            let labelled =
                with_permission_denied_path(Error::from(kind), Path::new("/data/search"));
            assert_eq!(labelled.kind(), kind);
            // Labelling twice keeps the first, innermost path.
            let relabelled = with_permission_denied_path(labelled, Path::new("/other"));
            let error = HawDBError::from(relabelled);
            assert!(
                matches!(&error, HawDBError::StoragePermissionDenied { reason: found, path: Some(path), .. }
                    if *found == reason && path == &PathBuf::from("/data/search")),
                "{error:?}"
            );
            assert!(error.to_string().contains("/data/search"), "{error}");
        }
    }

    #[test]
    fn a_bare_refusal_is_typed_without_a_path() {
        let error = HawDBError::from(Error::from(ErrorKind::PermissionDenied));
        assert!(
            matches!(
                &error,
                HawDBError::StoragePermissionDenied { path: None, .. }
            ),
            "{error:?}"
        );
        // Wrapped in another error's cause chain, it is still found.
        let wrapped = Error::other(Error::from(ErrorKind::PermissionDenied));
        assert!(matches!(
            HawDBError::from(wrapped),
            HawDBError::StoragePermissionDenied { path: None, .. }
        ));
    }

    #[test]
    fn other_io_errors_stay_storage_and_are_not_labelled() {
        let not_found =
            with_permission_denied_path(Error::from(ErrorKind::NotFound), Path::new("/x"));
        assert!(not_found.get_ref().is_none());
        assert!(matches!(
            HawDBError::from(not_found),
            HawDBError::Storage(_)
        ));
    }
}

#[cfg(test)]
mod writes_fenced_tests {
    use super::*;

    const REASONS: [StorageWritesFencedReason; 2] = [
        StorageWritesFencedReason::PublishOutcomeUnknown,
        StorageWritesFencedReason::SidecarPublishFailed,
    ];

    #[test]
    fn every_reason_shares_one_code_and_is_not_retryable() {
        for reason in REASONS {
            let error = HawDBError::writes_fenced(reason, "rename not confirmed");
            assert!(
                matches!(&error, HawDBError::StorageWritesFenced { reason: found, message }
                    if *found == reason && message == "rename not confirmed"),
                "{error:?}"
            );
            assert_eq!(error.code(), "storage_writes_fenced");
            assert!(!error.is_retryable());
            let text = error.to_string();
            assert!(text.starts_with("storage writes fenced ("), "{text}");
            assert!(text.contains(reason.description()), "{text}");
            assert!(
                text.ends_with("rename not confirmed; close and reopen the database"),
                "{text}"
            );
        }
    }

    #[test]
    fn reason_strings_are_stable() {
        assert_eq!(
            REASONS.map(StorageWritesFencedReason::as_str),
            ["publish_outcome_unknown", "sidecar_publish_failed",]
        );
    }

    #[test]
    fn from_storage_error_preserves_wal_overlay_and_admission_causes_through_io_error() {
        let wal = std::io::Error::other(WalLimitError::new(
            WalLimitCause::OverLimit,
            90,
            30,
            100,
            true,
        ));
        let wrapped = HawDBError::from_storage_error_with_context(wal, "append wal");
        assert!(matches!(
            wrapped,
            HawDBError::WalLimitExceeded { ref limit, ref message }
                if limit.cause == WalLimitCause::OverLimit && message.starts_with("append wal: ")
        ));

        let overlay = std::io::Error::other(LiveOverlayLimitError::single_commit(
            LiveOverlayKind::Row,
            Some(128),
            Some(64),
            100,
            100,
        ));
        assert!(matches!(
            HawDBError::from_storage_error(overlay),
            HawDBError::LiveOverlayLimitExceeded { .. }
        ));

        let admission = std::io::Error::other(RuntimeAdmissionError {
            code: RuntimeAdmissionCode::MemorySaturated,
            requested: 256,
            available: 128,
            retryable: true,
        });
        assert!(matches!(
            HawDBError::from_storage_error(admission),
            HawDBError::RuntimeAdmissionRefused(_)
        ));
    }

    #[test]
    fn wal_recovery_operation_inventory_is_unique_snake_case_and_matches_display() {
        let mut seen_ids = std::collections::BTreeSet::new();
        let mut seen_display = std::collections::BTreeSet::new();
        for &operation in WalRecoveryOperation::ALL {
            let id = operation.as_str();
            let display = operation.display_name();
            assert!(!id.is_empty());
            assert!(!display.is_empty());
            assert!(
                id.bytes()
                    .all(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit() || byte == b'_'),
                "non-snake_case WalRecoveryOperation id: {id}"
            );
            assert_eq!(operation.to_string(), display);
            assert!(
                seen_ids.insert(id),
                "duplicate WalRecoveryOperation id: {id}"
            );
            assert!(
                seen_display.insert(display),
                "duplicate WalRecoveryOperation display: {display}"
            );
        }
        assert_eq!(seen_ids.len(), WalRecoveryOperation::ALL.len());
    }
}
