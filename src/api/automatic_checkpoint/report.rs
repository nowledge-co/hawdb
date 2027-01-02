// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

use super::*;

#[non_exhaustive]
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct AutomaticCheckpointReport {
    pub preparing: bool,
    pub waiting_for_handoff: bool,
    /// True while the automatic checkpoint owner currently holds a created
    /// `.checkpoint.<generation>.prepare` directory on disk (#2274).
    pub staged_candidate: bool,
    /// Exact `.checkpoint.<generation>.prepare` directory path currently owned
    /// by the automatic checkpoint owner, set only once that directory is being
    /// created and cleared only after publication or discard removes it (#2274).
    pub staged_candidate_dir: Option<std::path::PathBuf>,
    pub completed_checkpoints: u64,
    pub deferred_attempts: u64,
    /// Pressure callers that exhausted one bounded preparation backoff.
    pub preparation_backoff_expirations: u64,
    pub failed_attempts: u64,
    /// Non-admission preparation, replay or publication failures.
    pub operation_failures: u64,
    /// The diagnostic of the latest operation failure, kept after later
    /// successes so a stopped circuit can be explained (#1618).
    pub last_operation_error: Option<String>,
    /// The stable code (`HawDBError::code`) of the latest operation failure
    /// or delta-limit refusal, kept after later successes like
    /// `last_operation_error`; e.g. `out_of_core_delta_limit_exceeded`
    /// (#2124).
    pub last_operation_error_code: Option<&'static str>,
    /// The latest round refused because its caught-up resident delta would
    /// exceed `max_out_of_core_delta_bytes`, kept after recovery (#2124).
    /// Such a refusal is not an operation failure: like a memory denial it
    /// releases the round, counts into [`AutomaticCheckpointStall`] and
    /// retries from scratch after the stall backoff.
    pub last_delta_limit_refusal: Option<hawdb_core::error::OutOfCoreDeltaLimitError>,
    /// The owner released its private candidate after three operation failures
    /// in one durable WAL generation. A completed checkpoint, automatic or
    /// manual, resets this circuit. While it is set, background work stops
    /// until a writer needs checkpoint headroom; that writer re-arms one
    /// attempt after a bounded backoff (#1618). Foreground integrity checks
    /// continue to apply.
    pub operation_retry_exhausted: bool,
    /// Attempts granted to an exhausted circuit by writers that needed
    /// checkpoint headroom.
    pub operation_retry_rearms: u64,
    /// Source-size traversals started, excluding scalar-only admission retries.
    pub planning_scans: u64,
    pub planning_cache_hits: u64,
    /// Admission denial in the latest preparation attempt. Non-retryable
    /// requests exceed current capacity; replacing or refreshing the governor
    /// can change that capacity. A new attempt clears this value.
    pub preparation_admission_denial: Option<RuntimeAdmissionError>,
    /// The latest concrete allocation denial. Its requested size, pressure
    /// and retryability are preserved without counting an operation failure.
    pub preparation_memory_denial: Option<RuntimeMemoryError>,
    /// The refusal reason of a required relational schema checkpoint that
    /// is still pending. Background attempts follow the ordinary operation
    /// failure circuit; an explicit or recovery checkpoint retries (#1593).
    pub relational_schema_checkpoint_pending: Option<String>,
    /// Canonical records larger than one segment that this owner's
    /// checkpoints met, refused ones included. The working-memory floor
    /// excludes them; each admits its extra memory before it is buffered
    /// (#2081).
    pub oversized_records: u64,
    /// The latest such record: its kind and id, size, the memory it needs,
    /// and the governor's refusal if its admission was refused.
    pub last_oversized_record: Option<hawdb_storage::background::CheckpointOversizedRecord>,
    /// The checkpoint debt at the frontend's latest commit or handoff, each
    /// figure beside the limit it is measured against (#2163). `None` before
    /// the first one.
    pub backlog: Option<AutomaticCheckpointBacklog>,
    /// Writer waits that the capacity fence began while a drain was
    /// preparing or catching up (#2163). Each counts once, however long it
    /// waited.
    pub capacity_fence_waits: u64,
    /// Times a fenced writer's wait limit was renewed because the owner's
    /// drain made progress since the wait began or was last renewed (#2163).
    pub capacity_fence_renewals: u64,
    /// Fenced writers that returned the retryable `automatic checkpoint
    /// capacity` busy result because the drain made no progress for the whole
    /// limit, or because the wait reached its 30 s total bound however much
    /// progress renewed it (#2163). A caller's own earlier deadline is not
    /// counted.
    pub capacity_fence_refusals: u64,
    /// The limit that began the latest capacity fence, with the debt and the
    /// limit at that moment (#2163).
    pub last_capacity_fence: Option<AutomaticCheckpointCapacityFence>,
    /// Commits that prepared candidates replayed while catching up with the
    /// writers, over all rounds, published or not (#2163).
    pub catch_up_commits: u64,
    /// Wall time those catch-up passes took; `catch_up_commits` over it is
    /// the catch-up throughput to compare with the writers' commit rate.
    pub catch_up_time: Duration,
}

/// Checkpoint debt beside the limits that schedule a drain and fence writers
/// (#2163).
///
/// The owner starts a drain when any figure reaches 70% of its limit
/// (`STORAGE_PRESSURE_SOFT_RATIO_PER_MILLION`). While it prepares or catches
/// up, writers wait once a figure reaches 80% (`STORAGE_PRESSURE_DEFER_RATIO_PER_MILLION`
/// less a tenth of the limit), so it never reaches the limit that refuses a
/// commit. A `None` limit is unbounded. The relational row figures include the
/// recovery delta of the previous drain, which the next capture folds too.
#[non_exhaustive]
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct AutomaticCheckpointBacklog {
    /// Commits since the published checkpoint.
    pub commits: u64,
    pub wal_bytes: u64,
    pub max_wal_bytes: Option<u64>,
    /// Resident out-of-core delta bytes (`max_out_of_core_delta_bytes`).
    pub delta_bytes: u64,
    pub max_delta_bytes: Option<u64>,
    pub relational_row_entries: u64,
    pub max_relational_row_entries: Option<u64>,
    pub relational_row_bytes: u64,
    pub max_relational_row_bytes: Option<u64>,
    pub relational_index_entries: u64,
    pub max_relational_index_entries: Option<u64>,
    pub relational_index_bytes: u64,
    pub max_relational_index_bytes: Option<u64>,
}

impl AutomaticCheckpointBacklog {
    pub(super) fn from_debt(debt: &CheckpointDebtSnapshot) -> Self {
        let [rows, row_bytes, indexes, index_bytes] = debt.relational_live.admission_pairs();
        Self {
            commits: debt
                .commit_epoch
                .saturating_sub(debt.checkpoint_commit_epoch),
            wal_bytes: debt.wal_bytes,
            max_wal_bytes: debt.max_wal_bytes,
            delta_bytes: debt.delta_bytes,
            max_delta_bytes: debt.max_delta_bytes,
            relational_row_entries: rows.0,
            max_relational_row_entries: rows.1,
            relational_row_bytes: row_bytes.0,
            max_relational_row_bytes: row_bytes.1,
            relational_index_entries: indexes.0,
            max_relational_index_entries: indexes.1,
            relational_index_bytes: index_bytes.0,
            max_relational_index_bytes: index_bytes.1,
        }
    }
}

/// The checkpoint limit behind a capacity fence (#2163).
#[non_exhaustive]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AutomaticCheckpointLimit {
    WalBytes,
    OutOfCoreDeltaBytes,
    RelationalRowEntries,
    RelationalRowBytes,
    RelationalIndexEntries,
    RelationalIndexBytes,
    /// A waiting writer's declared commit does not fit beside the retained
    /// relational live overlay; `used` and `limit` are that overlay's
    /// retained size plus the commit, and its limit.
    HeadroomDemand,
}

/// What began a capacity fence (#2163): the first limit, in
/// [`AutomaticCheckpointLimit`] order, whose debt reached the fence.
#[non_exhaustive]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct AutomaticCheckpointCapacityFence {
    pub limit: AutomaticCheckpointLimit,
    pub used: u64,
    pub max: u64,
}

/// Memory-stall state of the automatic checkpoint owner (#2081).
///
/// A round refused memory, in preparation or a prepared candidate's catch-up,
/// releases all of its working memory, keeps the WAL/delta, and retries from scratch after a backoff that doubles
/// from 100 ms to 5 s.
/// While deferred the owner holds no governor memory. Nothing wakes the owner
/// when memory frees, so recovery can lag by up to that 5 s cap.
#[non_exhaustive]
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct AutomaticCheckpointStall {
    /// Rounds refused memory since a checkpoint was last published, by this
    /// owner or explicitly. Other deferrals, and WAL generation changes that
    /// publish no checkpoint, neither count nor reset it.
    pub consecutive_memory_denials: u64,
    /// Rounds refused since a checkpoint was last published because their
    /// caught-up resident delta would exceed `max_out_of_core_delta_bytes`
    /// (#2124); `AutomaticCheckpointReport::last_delta_limit_refusal` keeps
    /// the latest. They back off and stall like memory denials.
    pub consecutive_delta_limit_refusals: u64,
    /// Set after 8 consecutive refused rounds (memory denials and delta-limit
    /// refusals together) or 60 s since the first of them, whichever comes
    /// first. Cleared, with the counters and the backoff, by a published
    /// checkpoint.
    pub stalled: bool,
    /// Wall-clock time at which `stalled` was last set.
    pub stalled_since: Option<SystemTime>,
    /// Requested bytes of the latest memory denial, kept after recovery.
    pub last_memory_denial_bytes: Option<u64>,
    /// Wall-clock time of this owner's latest completed automatic checkpoint.
    pub last_completed_at: Option<SystemTime>,
    /// The owner's runtime governor memory capacity is below
    /// [`CHECKPOINT_WORKING_MEMORY_FLOOR_BYTES`]. Every round is then refused
    /// before it starts, with a non-retryable `preparation_admission_denial`,
    /// until a governor with enough capacity replaces it. Derived from the
    /// configured capacity, so it is correct right after open or a governor
    /// replacement, before any round, and does not follow host busyness.
    /// Explicit checkpoints and schema settles have the same requirement on
    /// every handle type (`explicit_checkpoint_capacity_required_bytes`), so
    /// while this is set they are refused too, non-retryably (#2070).
    pub capacity_below_checkpoint_floor: bool,
    /// The governor's current dynamic memory budget (capacity bounded by
    /// sensed availability) is below the floor, evaluated on every call.
    /// Rounds are then refused retryably and the owner backs off until the
    /// budget recovers; with `capacity_below_checkpoint_floor` false this is
    /// transient.
    pub budget_below_checkpoint_floor: bool,
}

#[derive(Debug, Default)]
pub(super) struct MemoryStall {
    pub(super) denials: u64,
    /// Rounds refused over the delta limit; they share the backoff (#2124).
    pub(super) delta_limit_refusals: u64,
    pub(super) first_denied_at: Option<Instant>,
    pub(super) stalled_since: Option<SystemTime>,
    pub(super) last_denial_bytes: Option<u64>,
    pub(super) last_completed_at: Option<SystemTime>,
    /// Backoff exponent. Like the counter it resets only when a checkpoint is
    /// published (or the governor is replaced): a candidate that prepares but
    /// is refused during catch-up must keep backing off.
    pub(super) retry_streak: u64,
    /// Published checkpoint base epoch when the first denial was recorded.
    pub(super) denied_checkpoint_epoch: Option<u64>,
    pub(super) retry_at: Option<Instant>,
}

/// The wait after the `denials`-th consecutive memory-refused round.
pub(super) fn memory_retry_delay(denials: u64) -> Duration {
    let doublings = u32::try_from(denials.saturating_sub(1).min(31)).unwrap_or(31);
    RETRY_DELAY
        .saturating_mul(1u32 << doublings)
        .min(MEMORY_RETRY_MAX_DELAY)
}

#[derive(Default)]
pub(super) struct PreparationReport {
    pub(super) planning_scans: u64,
    pub(super) planning_cache_hits: u64,
    pub(super) admission_denial: Option<RuntimeAdmissionError>,
    pub(super) memory_denial: Option<RuntimeMemoryError>,
    pub(super) operation_failed: bool,
    pub(super) discard_cleanup_pending: bool,
    pub(super) progress: Option<Arc<AtomicU64>>,
    pub(super) oversized_records:
        Option<Arc<hawdb_storage::background::CheckpointOversizedRecordLog>>,
    pub(super) staged_candidate_dir: Option<Arc<Mutex<Option<std::path::PathBuf>>>>,
    /// The working-memory floor this round admits up front.
    pub(super) floor: u64,
    /// Attributes this round's working-memory charges by source.
    #[cfg(test)]
    pub(super) charge_ledger: Option<Arc<hawdb_storage::background::CheckpointChargeLedger>>,
}

impl PreparationReport {
    /// Whether the latest attempt was refused working memory, rather than
    /// stopped, cancelled or denied a non-memory resource.
    pub(super) fn memory_denied(&self) -> bool {
        matches!(
            self.memory_denial,
            Some(
                RuntimeMemoryError::AdmissionDenied { .. }
                    | RuntimeMemoryError::ReservationExceeded { .. }
                    | RuntimeMemoryError::Pressure
            )
        ) || self.admission_denial.is_some_and(|denial| {
            matches!(
                denial.code,
                RuntimeAdmissionCode::MemorySaturated | RuntimeAdmissionCode::MemoryPressure
            )
        })
    }

    pub(super) fn memory_denied_bytes(&self) -> Option<u64> {
        match (self.admission_denial, self.memory_denial) {
            (Some(denial), _)
                if matches!(
                    denial.code,
                    RuntimeAdmissionCode::MemorySaturated | RuntimeAdmissionCode::MemoryPressure
                ) =>
            {
                Some(denial.requested)
            }
            (
                _,
                Some(
                    RuntimeMemoryError::AdmissionDenied {
                        requested_bytes, ..
                    }
                    | RuntimeMemoryError::ReservationExceeded {
                        requested_bytes, ..
                    },
                ),
            ) => Some(requested_bytes),
            _ => None,
        }
    }

    /// `task` as the round's builders use it: unchanged outside tests.
    pub(super) fn attributed(&self, task: RuntimeTaskContext) -> RuntimeTaskContext {
        #[cfg(test)]
        if let Some(ledger) = &self.charge_ledger {
            return ledger.attribute(task);
        }
        task
    }

    pub(super) fn track_progress(&self, mut work: CheckpointWorkContext) -> CheckpointWorkContext {
        if let Some(log) = &self.oversized_records {
            work = work.with_oversized_record_log(log.clone());
        }
        match &self.progress {
            Some(progress) => work.with_progress_counter(progress.clone()),
            None => work,
        }
    }
}
