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

//! One checkpoint owner for a fully admitted persistent branch runtime.

#[path = "automatic_checkpoint/reclamation.rs"]
mod reclamation;

use super::{Catalog, DatabaseConfig, GraphStore, LocalQosScheduler, ReaderPins};
use crate::error::{HawDBError, Result};
use hawdb_core::{RuntimeMemoryError, RuntimeTaskContext};
use hawdb_qos::{
    RuntimeAdmissionCode, RuntimeAdmissionError, RuntimeAdmissionWaitError, RuntimeGovernor,
    RuntimeMaintenanceWork, RuntimeWorkRequest,
};
use hawdb_scheduler::{Priority, Scheduler, SchedulerConfig, SchedulerError, TaskKey};
use hawdb_storage::background::{
    CheckpointOperationError, CheckpointWorkContext, CheckpointWorkError,
};
use hawdb_storage::relational::{RelationalLiveOverlayKind, RelationalLiveOverlayShortfall};
use hawdb_storage::store::{
    CheckpointCandidate, CheckpointDebtSnapshot, CheckpointReclamationContext,
    CheckpointSourceIdentity,
};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Condvar, Mutex, MutexGuard, OnceLock, TryLockError, Weak};
use std::thread::JoinHandle;
use std::time::{Duration, Instant, SystemTime};

const RETRY_DELAY: Duration = Duration::from_millis(100);
/// How long the owner's Background-pool admissions (planning, the round
/// owner, execution resumes and retirement) queue before they are refused.
/// Queueing joins the governor's FIFO admission queue at Background rank, so
/// host maintenance that re-admits back to back with immediate requests
/// yields to the queued owner (`queued_ahead`) instead of starving it. The
/// window outlasts a typical single Background hold (a search delta or
/// compaction, a statistics pass), yet a stalled owner still reports the
/// refusal and backs off with its usual deferral and stall accounting. No
/// store or control lock is held while queued; stop and suspension cancel
/// the owner task and end the wait at once.
const CHECKPOINT_ADMISSION_WAIT: Duration = Duration::from_secs(5);

/// The automatic owner's label in `RuntimeGovernor::active_background_tasks`.
const AUTOMATIC_CHECKPOINT_LABEL: &str = "automatic_checkpoint";

fn checkpoint_admission_until() -> Option<hawdb_core::time::Instant> {
    hawdb_core::time::Instant::now().checked_add(CHECKPOINT_ADMISSION_WAIT)
}
// A round refused memory, in preparation or a prepared candidate's catch-up,
// releases all of its working memory and starts again from scratch. The retry delay doubles from RETRY_DELAY up to
// this cap while every round is refused (#2081). No governor release wakes the owner, so once memory frees the
// worst-case recovery delay is this cap: 5 s. One re-preparation round costs
// about 30 ms CPU (measured upper bound), under 0.5 s CPU per minute at the cap.
const MEMORY_RETRY_MAX_DELAY: Duration = Duration::from_secs(5);
// The owner reports itself stalled after this many memory-refused rounds, or
// once this long has passed since the first of them, whichever comes first.
const MEMORY_STALL_DENIALS: u64 = 8;
const MEMORY_STALL_AFTER: Duration = Duration::from_secs(60);
/// The fixed working memory one checkpoint charges to the runtime governor
/// (#2081): at least 64 MiB, including the owner charge. This conservative
/// minimum is not a bound on arbitrary provider allocations, which remain
/// admitted dynamically. The derived canonical terms are:
///
/// - Canonical writer, `CanonicalCheckpointWriterFloor::DEFAULT.total()`
///   (`hawdb_storage::canonical`), each term charged by the canonical
///   checkpoint stage through `CheckpointWorkContext::reserve_memory`:
///   - record buffer, `3 x target_segment_bytes` (12 MiB): the old segment
///     buffer and its doubled replacement during the growth copy, with the
///     encoded record payload inside the same bound;
///   - endpoint/bloom key arrays, `2 arrays x 2 (doubling) x 8 B x
///     ceil(target / 36 B)` (3,728,288 B): the keys of the most records one
///     segment can hold;
///   - the open descriptor-tree page (512 KiB);
///   - the pending property spill block, `target_block_bytes` (1 MiB);
///   - the four per-segment Bloom filters (512 KiB) and the pending
///     descriptor value (448 KiB) are built at segment flush, when no growth
///     copy is live (full buffer 2 x target plus them stays below 3 x target),
///     so they add nothing at the default target.
/// - `OWNER_MEMORY_BYTES` (64 KiB): the owner's fixed controller charge,
///   reserved by `try_admit_incremental_maintenance_with_floor`. The 64 KiB
///   planning admission ends before the owner admission starts and is not
///   added.
///
/// The canonical writer term is reachable: a first record whose doubled capacity lands just
/// under the target followed by minimal records reaches the 3 x target growth
/// copy (`writer_record_term_is_reachable`). A typical checkpoint peaks near
/// 1.5-1.6 x target instead.
///
/// Relational row capture and planner charges grow with the rows changed
/// since the last checkpoint. They are not part of this floor: #2065's
/// capture envelope (`checkpoint_capture_limits`) bounds them.
///
/// A canonical record larger than the target segment is excluded from the
/// derived canonical bound; the 64 MiB reservation may cover it. The
/// writer admits its payload and buffer (at most `2 x max_record_bytes`)
/// before buffering it, beyond what the floor still covers. That admission is
/// refused retryably when the floor plus the extra memory fit the governor's
/// capacity (other work holds it) and non-retryably when they do not; the
/// owner then releases everything as for any memory refusal, and
/// `AutomaticCheckpointReport::last_oversized_record` names the record.
///
/// The automatic owner reserves this floor up front for each round and
/// refuses to start one, with a non-retryable denial, when the governor's
/// memory capacity is below it.
pub const CHECKPOINT_WORKING_MEMORY_FLOOR_BYTES: u64 =
    hawdb_storage::background::EXPLICIT_CHECKPOINT_WORKING_MEMORY_FLOOR_BYTES;
// Explicit checkpoint, backup and compaction reserve the same floor (#2070).
const _: () = assert!(
    CHECKPOINT_WORKING_MEMORY_FLOOR_BYTES
        == hawdb_storage::background::EXPLICIT_CHECKPOINT_WORKING_MEMORY_FLOOR_BYTES
        && OWNER_MEMORY_BYTES == hawdb_storage::background::EXPLICIT_CHECKPOINT_OWNER_MEMORY_BYTES
);
const SCHEDULED_PREPARATION_POLL: Duration = Duration::from_millis(25);

fn preparation_scheduler() -> std::result::Result<Arc<Scheduler>, SchedulerError> {
    static SCHEDULER: OnceLock<Mutex<Weak<Scheduler>>> = OnceLock::new();
    let mut shared = SCHEDULER
        .get_or_init(|| Mutex::new(Weak::new()))
        .lock()
        .unwrap_or_else(|error| error.into_inner());
    if let Some(scheduler) = shared.upgrade() {
        return Ok(scheduler);
    }
    let workers = std::thread::available_parallelism()
        .map(|count| count.get())
        .unwrap_or(1)
        .min(4);
    let scheduler = Arc::new(Scheduler::new(SchedulerConfig {
        business_workers: 1,
        background_workers: workers,
        ..SchedulerConfig::default()
    })?);
    *shared = Arc::downgrade(&scheduler);
    Ok(scheduler)
}
// Off-gate construction may span the whole database. A pressure writer gives
// it one short backoff, then relies on the ordinary hard storage limits.
// Publication, sync-group draining and active reclamation keep their fences.
const PREPARATION_BACKOFF_LIMIT: Duration = Duration::from_millis(10);
// Near exhaustion, a caller cannot safely keep growing the serving WAL while
// preparation is parked. Bound that wait and return a retryable busy result;
// never bypass the publication fence or start a partially admitted mutation.
// A caller's own shorter wait deadline shortens it (#1933). The limit counts
// from the drain's latest progress, not from the start of the wait (#2163).
const PREPARATION_CAPACITY_WAIT_LIMIT: Duration = Duration::from_secs(5);
/// How long a commit that needs live-overlay headroom keeps asking the owner
/// for a drain when its caller set no wait deadline (#1933). A caller's
/// deadline replaces it, longer or shorter.
pub(super) const HEADROOM_DRAIN_WAIT_LIMIT: Duration = PREPARATION_CAPACITY_WAIT_LIMIT;
/// How often a writer fenced for capacity looks at the drain's progress,
/// which renews its wait limit (#2163). Progress itself does not notify.
const CAPACITY_PROGRESS_POLL: Duration = Duration::from_millis(50);
/// The total bound of one capacity wait however much progress renews its
/// limit (#2163): a drain that keeps progressing too slowly to free capacity
/// still returns the retryable busy result after this long. A caller's own
/// earlier wait deadline ([`RuntimeTaskContext::wait_deadline`], e.g. a
/// handle admission wait) ends it sooner.
const CAPACITY_WAIT_TOTAL_LIMIT: Duration = Duration::from_secs(30);
/// The resource a commit reports busy when the owner cannot make room in time.
pub(super) const AUTOMATIC_CHECKPOINT_CAPACITY: &str = "automatic checkpoint capacity";
/// The planning traversal's admission; it keeps only scalar totals.
const PLANNING_MEMORY_BYTES: u64 = 64 * 1024;
/// The owner's fixed incremental controller charge.
const OWNER_MEMORY_BYTES: u64 = 64 * 1024;
const MAX_OPERATION_FAILURES: u8 = 3;
// An exhausted circuit stays stopped while nothing presses on capacity. A
// writer that would wait for checkpoint headroom grants the owner one more
// attempt, no sooner than this backoff after the circuit stopped. The backoff
// doubles while those attempts keep failing in one WAL generation (#1618).
const OPERATION_REARM_BASE_DELAY: Duration = Duration::from_secs(1);
const OPERATION_REARM_MAX_DELAY: Duration = Duration::from_secs(30);
// Cap the serialized suffix admitted while new writers yield to publication.
// This is not a bound on schema replay, allocation or physical synchronization.
const MAX_FINAL_DRAIN_BYTES: u64 = 32 * 1024;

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
    fn from_debt(debt: &CheckpointDebtSnapshot) -> Self {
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
struct MemoryStall {
    denials: u64,
    /// Rounds refused over the delta limit; they share the backoff (#2124).
    delta_limit_refusals: u64,
    first_denied_at: Option<Instant>,
    stalled_since: Option<SystemTime>,
    last_denial_bytes: Option<u64>,
    last_completed_at: Option<SystemTime>,
    /// Backoff exponent. Like the counter it resets only when a checkpoint is
    /// published (or the governor is replaced): a candidate that prepares but
    /// is refused during catch-up must keep backing off.
    retry_streak: u64,
    /// Published checkpoint base epoch when the first denial was recorded.
    denied_checkpoint_epoch: Option<u64>,
    retry_at: Option<Instant>,
}

/// The wait after the `denials`-th consecutive memory-refused round.
fn memory_retry_delay(denials: u64) -> Duration {
    let doublings = u32::try_from(denials.saturating_sub(1).min(31)).unwrap_or(31);
    RETRY_DELAY
        .saturating_mul(1u32 << doublings)
        .min(MEMORY_RETRY_MAX_DELAY)
}

#[derive(Default)]
struct PreparationReport {
    planning_scans: u64,
    planning_cache_hits: u64,
    admission_denial: Option<RuntimeAdmissionError>,
    memory_denial: Option<RuntimeMemoryError>,
    operation_failed: bool,
    discard_cleanup_pending: bool,
    progress: Option<Arc<AtomicU64>>,
    oversized_records: Option<Arc<hawdb_storage::background::CheckpointOversizedRecordLog>>,
    staged_candidate_dir: Option<Arc<Mutex<Option<std::path::PathBuf>>>>,
    /// The working-memory floor this round admits up front.
    floor: u64,
    /// Attributes this round's working-memory charges by source.
    #[cfg(test)]
    charge_ledger: Option<Arc<hawdb_storage::background::CheckpointChargeLedger>>,
}

impl PreparationReport {
    /// Whether the latest attempt was refused working memory, rather than
    /// stopped, cancelled or denied a non-memory resource.
    fn memory_denied(&self) -> bool {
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

    fn memory_denied_bytes(&self) -> Option<u64> {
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
    fn attributed(&self, task: RuntimeTaskContext) -> RuntimeTaskContext {
        #[cfg(test)]
        if let Some(ledger) = &self.charge_ledger {
            return ledger.attribute(task);
        }
        task
    }

    fn track_progress(&self, mut work: CheckpointWorkContext) -> CheckpointWorkContext {
        if let Some(log) = &self.oversized_records {
            work = work.with_oversized_record_log(log.clone());
        }
        match &self.progress {
            Some(progress) => work.with_progress_counter(progress.clone()),
            None => work,
        }
    }
}

#[cfg(all(test, feature = "background-maintenance", not(target_arch = "wasm32")))]
#[derive(Debug)]
struct PrefixSealProbe {
    sealed: std::sync::mpsc::Sender<u64>,
    resume: Mutex<std::sync::mpsc::Receiver<()>>,
}

#[cfg(all(test, feature = "background-maintenance", not(target_arch = "wasm32")))]
impl PrefixSealProbe {
    fn observe(&self, epoch: u64) -> Result<()> {
        self.sealed.send(epoch).map_err(|error| {
            HawDBError::or_stop(&error, || {
                HawDBError::Execution(format!("checkpoint seal observer stopped: {error}"))
            })
        })?;
        self.resume
            .lock()
            .map_err(|_| Control::poisoned())?
            // Bounds only a broken run: a test may hold the owner while it
            // commits most of a live-overlay envelope (#2065).
            .recv_timeout(Duration::from_secs(600))
            .map_err(|error| {
                HawDBError::or_stop(&error, || {
                    HawDBError::Execution(format!("checkpoint seal observer stopped: {error}"))
                })
            })
    }
}

#[cfg(all(test, feature = "background-maintenance", not(target_arch = "wasm32")))]
#[derive(Debug)]
struct OwnerPauseProbe {
    paused: std::sync::mpsc::Sender<()>,
    resume: Mutex<std::sync::mpsc::Receiver<()>>,
}

#[cfg(all(test, feature = "background-maintenance", not(target_arch = "wasm32")))]
#[derive(Debug)]
struct RetryWaitProbe {
    waiting: std::sync::mpsc::Sender<()>,
    woken: std::sync::mpsc::Sender<bool>,
}

#[cfg(all(test, feature = "background-maintenance", not(target_arch = "wasm32")))]
impl OwnerPauseProbe {
    fn observe(&self) {
        self.paused.send(()).expect("owner pause observer stopped");
        self.resume
            .lock()
            .expect("owner pause observer poisoned")
            .recv_timeout(Duration::from_secs(15))
            .expect("owner pause observer stopped");
    }
}

#[cfg(all(test, feature = "background-maintenance", not(target_arch = "wasm32")))]
pub(super) struct HandoffPauseForTest {
    observed: std::sync::mpsc::Receiver<()>,
    resume: std::sync::mpsc::Sender<()>,
}

#[cfg(all(test, feature = "background-maintenance", not(target_arch = "wasm32")))]
impl HandoffPauseForTest {
    pub(super) fn wait(
        &self,
        remaining: Duration,
    ) -> std::result::Result<(), std::sync::mpsc::RecvTimeoutError> {
        self.observed.recv_timeout(remaining)
    }
}

#[cfg(all(test, feature = "background-maintenance", not(target_arch = "wasm32")))]
impl Drop for HandoffPauseForTest {
    fn drop(&mut self) {
        let _ = self.resume.send(());
    }
}

#[cfg(all(
    test,
    feature = "background-maintenance",
    feature = "test-support",
    not(target_arch = "wasm32")
))]
#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct OwnerProgress {
    phase: Phase,
    selected: bool,
    retired: bool,
    running: bool,
    attempts_started: u64,
    work_progress: u64,
    report: AutomaticCheckpointReport,
}

#[cfg(all(
    test,
    feature = "background-maintenance",
    feature = "test-support",
    not(target_arch = "wasm32")
))]
impl OwnerProgress {
    pub(super) fn completed_checkpoints(&self) -> u64 {
        self.report.completed_checkpoints
    }

    pub(super) fn advance_work_for_test(&mut self, step: u64) {
        self.work_progress += step;
    }

    pub(super) fn is_idle(&self) -> bool {
        self.phase == Phase::Idle && !self.selected && !self.retired && !self.running
    }
}

#[derive(Debug)]
pub(super) struct Source {
    store: Box<GraphStore>,
    catalog: Catalog,
    planned_memory: Option<(CheckpointSourceIdentity, u64)>,
    preparing: Option<Preparing>,
    #[cfg(all(test, feature = "background-maintenance", not(target_arch = "wasm32")))]
    retirement_probe: Option<SourceRetirementProbe>,
}

#[cfg(all(test, feature = "background-maintenance", not(target_arch = "wasm32")))]
#[derive(Debug)]
struct SourceRetirementProbe(Arc<std::sync::atomic::AtomicUsize>);

#[cfg(all(test, feature = "background-maintenance", not(target_arch = "wasm32")))]
impl Drop for SourceRetirementProbe {
    fn drop(&mut self) {
        self.0.fetch_add(1, Ordering::SeqCst);
    }
}

impl Source {
    fn capture(store: &GraphStore, catalog: &Catalog) -> Self {
        Self {
            store: Box::new(store.checkpoint_source()),
            catalog: catalog.clone(),
            planned_memory: None,
            preparing: None,
            #[cfg(all(test, feature = "background-maintenance", not(target_arch = "wasm32")))]
            retirement_probe: None,
        }
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
enum Phase {
    #[default]
    Idle,
    Preparing,
    Draining,
    Finalizing,
    // Off-gate private cleanup; manual work still waits for Idle.
    Discarding,
    Handoff,
    Retiring,
    // Published disk work is complete; old COW storage still owns admission.
    Releasing,
}

#[derive(Debug)]
struct Admission {
    runtime: RuntimeMaintenanceWork,
}

#[derive(Debug)]
struct Preparing {
    // Captured plans and private bootstrap state die before their admission.
    frame: Box<hawdb_storage::store::CheckpointPreparation>,
    admission: Admission,
}

#[derive(Debug)]
struct Pending {
    // Private state dies before its admission, including on manual invalidation.
    candidate: Box<CheckpointCandidate>,
    admission: Admission,
}

#[derive(Debug)]
struct Selected {
    store: Box<GraphStore>,
    expected: CheckpointSourceIdentity,
    candidate: Box<CheckpointCandidate>,
    admission: Admission,
}

#[derive(Debug)]
struct Retired {
    old: Box<GraphStore>,
    selected: Box<CheckpointReclamationContext>,
    candidate: Box<CheckpointCandidate>,
    admission: Admission,
}

#[derive(Debug, Default)]
pub(super) struct State {
    enabled: bool,
    stopping: bool,
    suspensions: usize,
    phase: Phase,
    latest: Option<Source>,
    pending: Option<Pending>,
    last_identity: Option<CheckpointSourceIdentity>,
    snapshot_requested: bool,
    sync_group_active: bool,
    attempts_started: u64,
    operation_failures_in_generation: u8,
    operation_generation: Option<u64>,
    /// Earliest frontend time at which a writer that needs headroom may
    /// re-arm the exhausted circuit, and the backoff of the next stop.
    operation_rearm_at: Option<Instant>,
    operation_rearm_delay: Duration,
    /// Graph property indexes the persistent projection did not serve when
    /// the owner last started a checkpoint to build it. A checkpoint that
    /// cannot cover them (for example a refused budget) does not trigger again
    /// until the set changes; the age trigger still applies (#2019).
    projection_build_attempted: Option<Vec<crate::store::UnservedGraphPropertyIndex>>,
    /// The frontend's unserved graph property indexes at its last submit.
    unserved_graph_indexes: Vec<crate::store::UnservedGraphPropertyIndex>,
    /// The frontend's last submit had a required relational schema checkpoint
    /// that no commit has deferred: an empty-table DDL whose checkpoint waits
    /// (#1997), or a schema record replayed by adoption. The owner settles it
    /// soon so the first row-writing commit does not run it synchronously
    /// (#2063).
    schema_checkpoint_pending: bool,
    /// The checkpoint commit epoch of the base the owner last started a
    /// checkpoint from to settle a pending schema checkpoint. A refused
    /// attempt does not trigger again until a checkpoint publishes a new
    /// base; the age and pressure triggers still apply (#2063).
    schema_checkpoint_attempted: Option<u64>,
    debt: Option<CheckpointDebtSnapshot>,
    /// What the waiting frontend writer's next commit adds to a relational
    /// live overlay that cannot hold it beside the retained overlay (#1479).
    /// Set only while that writer waits in `lock_frontend_for_headroom`.
    headroom_demand: Option<RelationalLiveOverlayShortfall>,
    selected: Option<Selected>,
    retired: Option<Retired>,
    /// The owner's own task for the attempt in progress. It never shares a
    /// cancellation token with a frontend caller's task: `CancellationWake`
    /// takes this mutex when a caller's task is cancelled, so cancelling a
    /// caller's task while holding the mutex would deadlock.
    task: Option<RuntimeTaskContext>,
    governor: Option<RuntimeGovernor>,
    report: AutomaticCheckpointReport,
    memory_stall: MemoryStall,
    /// Lowers each caught-up candidate's delta limit before publication.
    /// Needs `hawdb-storage/test-support` for the candidate setter.
    #[cfg(all(
        test,
        feature = "background-maintenance",
        feature = "test-support",
        not(target_arch = "wasm32")
    ))]
    candidate_delta_limit_for_test: Option<u64>,
    #[cfg(all(test, feature = "background-maintenance", not(target_arch = "wasm32")))]
    prefix_seal_probe: Option<Arc<PrefixSealProbe>>,
    /// Pauses a prepared candidate before each catch-up admission.
    #[cfg(all(test, feature = "background-maintenance", not(target_arch = "wasm32")))]
    catch_up_probe: Option<Arc<OwnerPauseProbe>>,
    #[cfg(all(test, feature = "background-maintenance", not(target_arch = "wasm32")))]
    publication_probe: Option<Arc<OwnerPauseProbe>>,
    #[cfg(all(test, feature = "background-maintenance", not(target_arch = "wasm32")))]
    publication_io_probe: Option<Arc<OwnerPauseProbe>>,
    #[cfg(all(test, feature = "background-maintenance", not(target_arch = "wasm32")))]
    discard_probe: Option<Arc<OwnerPauseProbe>>,
    #[cfg(all(test, feature = "background-maintenance", not(target_arch = "wasm32")))]
    manual_wait_probe: Option<std::sync::mpsc::Sender<Phase>>,
    #[cfg(all(test, feature = "background-maintenance", not(target_arch = "wasm32")))]
    idle_start_probe: Option<Arc<OwnerPauseProbe>>,
    #[cfg(all(test, feature = "background-maintenance", not(target_arch = "wasm32")))]
    retirement_probe: Option<Arc<OwnerPauseProbe>>,
    #[cfg(all(test, feature = "background-maintenance", not(target_arch = "wasm32")))]
    idle_handoff_probe: Option<Arc<OwnerPauseProbe>>,
    #[cfg(all(test, feature = "background-maintenance", not(target_arch = "wasm32")))]
    handoff_park_probe: Option<Arc<OwnerPauseProbe>>,
    #[cfg(all(test, feature = "background-maintenance", not(target_arch = "wasm32")))]
    retirement_drop_probe: Option<Arc<OwnerPauseProbe>>,
    #[cfg(all(test, feature = "background-maintenance", not(target_arch = "wasm32")))]
    frontend_wait_probe: Option<std::sync::mpsc::Sender<Phase>>,
    #[cfg(all(test, feature = "background-maintenance", not(target_arch = "wasm32")))]
    frontend_resume_probe: Option<Arc<OwnerPauseProbe>>,
    #[cfg(all(test, feature = "background-maintenance", not(target_arch = "wasm32")))]
    preparation_error_probe: Option<std::sync::mpsc::Sender<String>>,
    #[cfg(all(test, feature = "background-maintenance", not(target_arch = "wasm32")))]
    owner_wait_probe: Option<std::sync::mpsc::Sender<Phase>>,
    #[cfg(all(test, feature = "background-maintenance", not(target_arch = "wasm32")))]
    retry_wait_probe: Option<RetryWaitProbe>,
    /// Attributes each round's working-memory charges by source.
    #[cfg(test)]
    charge_ledger: Option<Arc<hawdb_storage::background::CheckpointChargeLedger>>,
    /// Replaces the up-front floor, so tests of charges refused beyond it
    /// can still produce them on small governors (`Some(0)`: no floor).
    #[cfg(test)]
    floor_for_test: Option<u64>,
    /// Replaces `CAPACITY_WAIT_TOTAL_LIMIT` (#2163).
    #[cfg(test)]
    capacity_wait_total_for_test: Option<Duration>,
    /// The owner admission's memory report at the latest completion.
    #[cfg(test)]
    completed_memory_report: Option<hawdb_qos::RuntimeMaintenanceMemoryReport>,
}

#[derive(Debug, Default)]
pub(super) struct Control {
    #[cfg(test)]
    frontend_clock: Mutex<Option<Instant>>,
    work_progress: Arc<AtomicU64>,
    /// Oversized canonical records met by this owner's checkpoints (#2081).
    oversized_records: Arc<hawdb_storage::background::CheckpointOversizedRecordLog>,
    /// Exact `.checkpoint.<generation>.prepare` directory currently owned by
    /// this automatic checkpoint owner (#2274).
    staged_candidate_dir: Arc<Mutex<Option<std::path::PathBuf>>>,
    state: Mutex<State>,
    changed: Condvar,
    failed: AtomicBool,
    handoff_ready: AtomicBool,
    publication_requested: AtomicBool,
    frontend_runtime: OnceLock<Weak<super::runtime_cell::SharedBranchRuntime>>,
    handoff_thread: OnceLock<std::thread::Thread>,
    handoff_wake_epoch: AtomicU64,
}

/// What bounds a frontend writer's wait besides the owner's own fences: the
/// caller's task. Its cancellation or deadline stops any wait with its own
/// typed `RuntimeTaskStopped`, never `BranchBusy`; its wait deadline
/// ([`RuntimeTaskContext::wait_deadline`]) also shortens the bounded
/// capacity waits when it is earlier than their own limit (#1933).
#[derive(Clone, Copy, Default)]
pub(super) struct FrontendWait<'a> {
    task: Option<&'a RuntimeTaskContext>,
    /// The bound of a drain request's whole wait, fences included (see
    /// [`HeadroomDrainWait`]); past it the wait returns `BranchBusy`.
    bound: Option<hawdb_core::time::Instant>,
}

impl<'a> FrontendWait<'a> {
    pub(super) fn new(task: Option<&'a RuntimeTaskContext>) -> Self {
        Self { task, bound: None }
    }

    /// The caller's own stop error, if its task was cancelled or passed its
    /// deadline.
    fn check(&self) -> Result<()> {
        super::query_runtime::query_runtime_checkpoint(self.task)
    }

    fn caller_deadline(&self) -> Option<hawdb_core::time::Instant> {
        self.task.and_then(RuntimeTaskContext::wait_deadline)
    }

    fn task_deadline(&self) -> Option<hawdb_core::time::Instant> {
        self.task.and_then(RuntimeTaskContext::deadline)
    }

    /// Registers `control` to be woken when the caller's task is cancelled,
    /// before the caller first inspects its task under the owner's mutex, so
    /// a cancellation is never lost between that check and the wait.
    fn register_cancellation<'t>(
        &'t self,
        control: &Arc<Control>,
    ) -> Option<std::pin::Pin<Box<hawdb_core::RuntimeCancellationFuture<'t>>>> {
        let task = self.task?;
        let waker = std::task::Waker::from(Arc::new(CancellationWake(Arc::downgrade(control))));
        let mut cancelled = Box::pin(task.cancellation().cancelled());
        let _ = std::future::Future::poll(
            cancelled.as_mut(),
            &mut std::task::Context::from_waker(&waker),
        );
        Some(cancelled)
    }
}

/// Wakes frontend writers waiting on [`Control::changed`] when a caller's
/// task is cancelled. It takes the owner's mutex first, so the notification
/// cannot fall between a waiter's cancellation check and its wait. No task
/// is ever cancelled while that mutex is held for a frontend caller.
struct CancellationWake(Weak<Control>);

impl std::task::Wake for CancellationWake {
    fn wake(self: Arc<Self>) {
        self.wake_by_ref();
    }

    fn wake_by_ref(self: &Arc<Self>) {
        if let Some(control) = self.0.upgrade() {
            let state = control
                .state
                .lock()
                .unwrap_or_else(|error| error.into_inner());
            control.changed.notify_all();
            drop(state);
        }
    }
}

/// One commit's wait for live-overlay headroom across its drain requests
/// (#1479, #1933), shaped by the caller's task:
///
/// - a wait deadline ([`RuntimeTaskContext::wait_deadline`]) bounds it;
/// - an explicit [`RuntimeAdmissionWait::Refuse`] requests one drain only: a
///   drain that completes no checkpoint returns `BranchBusy` at once;
/// - an explicit [`RuntimeAdmissionWait::Unbounded`] without a task deadline
///   waits without a cap, until the commit fits, the task is cancelled, or
///   the owner reports a memory stall (see [`Control::wait_for_headroom`]);
/// - otherwise [`HEADROOM_DRAIN_WAIT_LIMIT`] (5 s) from the first wait.
///
/// The bound is fixed at the first wait, so the clock is not read for a
/// commit that never waits.
///
/// [`RuntimeAdmissionWait::Refuse`]: hawdb_core::RuntimeAdmissionWait::Refuse
/// [`RuntimeAdmissionWait::Unbounded`]: hawdb_core::RuntimeAdmissionWait::Unbounded
pub(super) struct HeadroomDrainWait<'a> {
    wait: FrontendWait<'a>,
    /// The start of the first wait and its bound (`None`: unbounded).
    started: Option<(hawdb_core::time::Instant, Option<hawdb_core::time::Instant>)>,
    /// The owner's checkpoint and attempt counters when the last drain was
    /// requested.
    requested: Option<(u64, u64)>,
}

impl<'a> HeadroomDrainWait<'a> {
    pub(super) fn new(task: Option<&'a RuntimeTaskContext>) -> Self {
        Self {
            wait: FrontendWait::new(task),
            started: None,
            requested: None,
        }
    }

    fn policy(&self) -> Option<hawdb_core::RuntimeAdmissionWait> {
        self.wait
            .task
            .and_then(RuntimeTaskContext::explicit_admission_wait)
    }

    /// Whether the caller asked for a single drain request.
    fn refuses(&self) -> bool {
        matches!(
            self.policy(),
            Some(hawdb_core::RuntimeAdmissionWait::Refuse)
        )
    }

    /// The start of the first wait and the bound of all of them.
    fn bounds(&mut self) -> (hawdb_core::time::Instant, Option<hawdb_core::time::Instant>) {
        let unbounded = matches!(
            self.policy(),
            Some(hawdb_core::RuntimeAdmissionWait::Unbounded)
        );
        let deadline = self.wait.caller_deadline();
        *self.started.get_or_insert_with(|| {
            let now = hawdb_core::time::Instant::now();
            let bound = match deadline {
                Some(deadline) => Some(deadline),
                None if unbounded => None,
                None => Some(now.checked_add(HEADROOM_DRAIN_WAIT_LIMIT).unwrap_or(now)),
            };
            (now, bound)
        })
    }

    fn waited(&self) -> Option<Duration> {
        self.started.map(|(started, _)| started.elapsed())
    }

    /// The retryable refusal once the bound passed, with the time waited.
    fn busy(&self) -> HawDBError {
        HawDBError::branch_busy_after(AUTOMATIC_CHECKPOINT_CAPACITY, self.waited())
    }

    /// The typed refusal of an unbounded wait on a stalled owner (#2085):
    /// the owner's last admission denial as the retryable
    /// `RuntimeAdmissionRefused` with the time waited, or `BranchBusy` with
    /// the time waited when the owner recorded none.
    fn stalled(&self, denial: Option<RuntimeAdmissionError>) -> HawDBError {
        match denial {
            Some(denial) => HawDBError::RuntimeAdmissionRefused(
                denial
                    .refusal()
                    .with_waited(self.waited())
                    .with_context("automatic checkpoint drain stalled"),
            ),
            None => self.busy(),
        }
    }
}

/// How often an unbounded drain wait re-checks a stalled owner when nothing
/// notifies it.
const UNBOUNDED_DRAIN_RECHECK: Duration = Duration::from_secs(30);

enum SourceRefresh {
    Current,
    Captured(Option<Box<Source>>),
    Busy,
}

struct PublicationRequest<'a>(&'a Control);

impl Drop for PublicationRequest<'_> {
    fn drop(&mut self) {
        // Predicate changes and notification share the frontend's mutex.
        // No publication I/O guard or State borrow may outlive this request.
        let _state = self
            .0
            .state
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        self.0.publication_requested.store(false, Ordering::Release);
        self.0.notify_all();
    }
}

impl Control {
    fn frontend_now(&self) -> Instant {
        #[cfg(test)]
        {
            let now = *self
                .frontend_clock
                .lock()
                .unwrap_or_else(|error| error.into_inner());
            if let Some(now) = now {
                return now;
            }
        }
        Instant::now()
    }

    #[cfg(all(test, feature = "background-maintenance", not(target_arch = "wasm32")))]
    pub(super) fn set_frontend_time(&self, now: Instant) {
        // Match the frontend's state -> clock lock order. Holding State also
        // prevents losing a wake between deadline inspection and condvar wait.
        let _state = self.lock().unwrap();
        *self.frontend_clock.lock().unwrap() = Some(now);
        self.changed.notify_all();
    }

    /// How many suspensions of the owner are currently held.
    #[cfg(all(test, feature = "background-maintenance", not(target_arch = "wasm32")))]
    pub(super) fn suspensions_for_test(&self) -> usize {
        self.lock().unwrap().suspensions
    }

    pub(super) fn attach_frontend(&self, runtime: &Arc<super::runtime_cell::SharedBranchRuntime>) {
        self.frontend_runtime
            .set(Arc::downgrade(runtime))
            .expect("one frontend per checkpoint control");
    }

    pub(super) fn wake_handoff(&self) {
        if self.handoff_ready.load(Ordering::Acquire) {
            self.wake_owner();
        }
    }

    fn wake_owner(&self) {
        // Thread parking tokens can be consumed by another blocking operation
        // on the worker. Retain the notification independently until its next
        // handoff predicate check, including notifications before park.
        self.handoff_wake_epoch.fetch_add(1, Ordering::Release);
        if let Some(thread) = self.handoff_thread.get() {
            thread.unpark();
        }
    }

    fn notify_all(&self) {
        self.changed.notify_all();
        self.wake_owner();
    }

    pub(super) fn ensure_healthy(&self) -> Result<()> {
        if self.failed.load(Ordering::Acquire) {
            return Err(HawDBError::StorageIntegrity(
                "checkpoint owner failed; close and reopen the database".into(),
            ));
        }
        Ok(())
    }

    pub(super) fn lock_frontend(&self) -> Result<MutexGuard<'_, State>> {
        let _timer = ThreadWaitTimer::new(ThreadWaitKind::Barrier);
        self.ensure_healthy()?;
        let state = {
            let _lock = ThreadWaitTimer::new(ThreadWaitKind::BarrierLock);
            self.lock()?
        };
        self.wait_frontend(state, FrontendWait::default())
    }

    /// Acquires the frontend publication barrier for a caller whose task
    /// bounds its waits (see [`FrontendWait`]).
    pub(super) fn lock_frontend_waiting<'a>(
        self: &'a Arc<Self>,
        wait: FrontendWait<'_>,
    ) -> Result<MutexGuard<'a, State>> {
        let _timer = ThreadWaitTimer::new(ThreadWaitKind::Barrier);
        self.ensure_healthy()?;
        let _cancellation = wait.register_cancellation(self);
        let state = {
            let _lock = ThreadWaitTimer::new(ThreadWaitKind::BarrierLock);
            self.lock()?
        };
        self.wait_frontend(state, wait)
    }

    /// Waits until the owner can make room for a commit that does not fit
    /// beside the retained live overlay, and returns with no lock held; the
    /// caller then commits again (#1479).
    ///
    /// The first call declares the commit's size (`demand`), so the owner
    /// starts a drain, and waits for that drain under the bounded capacity
    /// waits. A later call follows a retry that still did not fit. When a
    /// checkpoint completed since the last request, it requests another drain
    /// at once. Otherwise the request completed no checkpoint (a deferred or
    /// failed attempt): it waits on the owner's notifications until the owner
    /// acted on that request and any memory backoff it entered has expired
    /// (#2091), and only then asks again; a re-armed circuit keeps its own
    /// backoff (#1618). It never busy-waits and never re-requests sooner.
    ///
    /// The caller's task stops every wait with its own `RuntimeTaskStopped`.
    /// Once the bound of `drain` passes, it returns the retryable
    /// `BranchBusy { resource: "automatic checkpoint capacity", waited }`.
    /// With an explicit `Refuse` it requests one drain, and returns that
    /// `BranchBusy` at once when the drain completed no checkpoint. With an
    /// explicit `Unbounded` and no task deadline it has no bound: it re-checks
    /// at least every 30 s and returns the owner's memory stall (#2085) as
    /// the owner's last admission denial (`RuntimeAdmissionRefused`, with
    /// `waited`), or as `BranchBusy` with `waited` when none was recorded.
    /// Nothing is held while waiting: not the runtime, the publication
    /// barrier, nor any commit sequencer the caller released first.
    pub(super) fn wait_for_headroom(
        self: &Arc<Self>,
        drain: &mut HeadroomDrainWait<'_>,
        demand: RelationalLiveOverlayShortfall,
    ) -> Result<()> {
        let _timer = ThreadWaitTimer::new(ThreadWaitKind::Barrier);
        drain.wait.check()?;
        let (_, bound) = drain.bounds();
        let _cancellation = drain.wait.register_cancellation(self);
        if let Some((completed, _)) = drain.requested
            && drain.refuses()
            && self.lock()?.report.completed_checkpoints == completed
        {
            // An explicit `Refuse` asks for one drain; it completed none.
            return Err(drain.busy());
        }
        if let Some(requested) = drain.requested {
            self.wait_before_another_drain(requested, bound, drain)?;
        }
        self.ensure_healthy()?;
        let mut state = self.lock()?;
        drain.requested = Some((state.report.completed_checkpoints, state.attempts_started));
        state.headroom_demand = Some(demand);
        let waited = self.wait_frontend(
            state,
            FrontendWait {
                bound,
                ..drain.wait
            },
        );
        // Another waiting writer may have declared its own demand since.
        let mut state = match waited {
            Ok(state) => state,
            Err(error) => {
                if let Ok(mut state) = self.lock()
                    && state.headroom_demand == Some(demand)
                {
                    state.headroom_demand = None;
                    // Writers fenced only by this demand re-evaluate now.
                    self.notify_all();
                }
                return match error {
                    // A bounded capacity wait expired while the drain still
                    // runs. Within the caller's bound, the retry that follows
                    // waits for it again; nothing was applied.
                    HawDBError::BranchBusy {
                        resource: AUTOMATIC_CHECKPOINT_CAPACITY,
                        ..
                    } => {
                        drain.wait.check()?;
                        if drain.refuses()
                            || bound.is_some_and(|bound| bound <= hawdb_core::time::Instant::now())
                        {
                            Err(drain.busy())
                        } else {
                            Ok(())
                        }
                    }
                    error => Err(error),
                };
            }
        };
        // Writers fenced only by this demand must re-evaluate: this guard is
        // dropped here, not through a publication that would notify them.
        if state.headroom_demand == Some(demand) {
            state.headroom_demand = None;
        }
        self.notify_all();
        Ok(())
    }

    /// Waits after a drain request that completed no checkpoint, until a
    /// checkpoint completes, or the owner acted on the request (`requested`
    /// holds its counters) and is past any memory backoff. Returns at once
    /// when the owner can no longer drain, so the caller's retry reports its
    /// original refusal.
    fn wait_before_another_drain(
        &self,
        (completed, attempts): (u64, u64),
        bound: Option<hawdb_core::time::Instant>,
        drain: &HeadroomDrainWait<'_>,
    ) -> Result<()> {
        let mut state = self.lock()?;
        loop {
            drain.wait.check()?;
            self.ensure_healthy()?;
            if bound.is_none() && state.memory_stall.stalled_since.is_some() {
                // An unbounded wait never hangs on a stalled owner (#2085).
                return Err(drain.stalled(state.report.preparation_admission_denial));
            }
            // A stopped or disabled owner cannot drain: the retry reports the
            // original refusal. A suspension (an explicit checkpoint, or a
            // synchronous schema checkpoint of another commit) is waited
            // out within the bound; it may itself complete a checkpoint.
            if !state.enabled || state.stopping || state.report.completed_checkpoints != completed {
                return Ok(());
            }
            let now = self.frontend_now();
            let backoff = state
                .memory_stall
                .retry_at
                .map(|at| at.saturating_duration_since(now))
                .filter(|delay| !delay.is_zero());
            if state.attempts_started != attempts && backoff.is_none() && state.suspensions == 0 {
                return Ok(());
            }
            let remaining = match bound {
                Some(bound) => {
                    let remaining =
                        bound.saturating_duration_since(hawdb_core::time::Instant::now());
                    if remaining.is_zero() {
                        return Err(drain.busy());
                    }
                    remaining
                }
                // Re-check the owner's stall even when nothing notifies.
                None => UNBOUNDED_DRAIN_RECHECK,
            };
            #[cfg(test)]
            let backoff = if self
                .frontend_clock
                .lock()
                .unwrap_or_else(|error| error.into_inner())
                .is_some()
            {
                // A frozen policy clock advances only through explicit wakes.
                None
            } else {
                backoff
            };
            let timeout = backoff.map_or(remaining, |backoff| backoff.min(remaining));
            state = self
                .changed
                .wait_timeout(state, timeout)
                .map_err(|_| Self::poisoned())?
                .0;
        }
    }

    /// Whether a live-overlay headroom shortfall can be resolved by waiting:
    /// a healthy automatic owner can start a drain. An exhausted operation
    /// circuit still can: the waiting writer re-arms it (#1618). Builds and
    /// handles without background maintenance, and stopped, suspended or
    /// failed owners, fail closed instead.
    pub(super) fn can_drain_for_headroom(&self) -> bool {
        if self.failed.load(Ordering::Acquire) {
            return false;
        }
        let (governor, floor) = match self.lock() {
            Ok(state) if state.enabled && !state.stopping && state.suspensions == 0 => {
                (state.governor.clone(), checkpoint_floor(&state))
            }
            _ => return false,
        };
        // An owner whose governor cannot fit the checkpoint floor never
        // drains; the writer fails at once instead of waiting (#2081).
        // Never inspect the governor while holding the owner's mutex.
        !governor
            .as_ref()
            .is_some_and(|governor| checkpoint_floor_denial(governor, floor).is_some())
    }

    fn wait_frontend<'a>(
        &'a self,
        mut state: MutexGuard<'a, State>,
        wait: FrontendWait<'_>,
    ) -> Result<MutexGuard<'a, State>> {
        let mut observed_attempts = state.attempts_started;
        let mut notified_owner = false;
        let mut preparation_deadline = None;
        let mut capacity_deadline = None;
        // The owner's work progress when the capacity wait began or was last
        // renewed (#2163).
        let mut capacity_progress = None;
        // When the capacity wait began on the policy clock: it ends at
        // `CAPACITY_WAIT_TOTAL_LIMIT` after that, renewed or not (#2163).
        let mut capacity_total_deadline = None;
        // Real time, unlike the policy clock: when the bounded capacity wait
        // began, for the `waited` of its busy result.
        let mut capacity_started = None;
        let caller_deadline = wait.caller_deadline();
        let task_deadline = wait.task_deadline();
        // Expires a bounded capacity wait at the caller's own earlier
        // deadline: a stopped task gets its own error, an expired explicit
        // wait the retryable busy result.
        let caller_expired = |capacity_started: Option<hawdb_core::time::Instant>| {
            let expired = caller_deadline
                .is_some_and(|deadline| hawdb_core::time::Instant::now() >= deadline);
            expired.then(|| {
                wait.check().err().unwrap_or_else(|| {
                    HawDBError::branch_busy_after(
                        AUTOMATIC_CHECKPOINT_CAPACITY,
                        capacity_started
                            .map(|started: hawdb_core::time::Instant| started.elapsed()),
                    )
                })
            })
        };
        loop {
            // A cancelled task, or one past its deadline, stops waiting with
            // its own error before any busy result (#1933).
            wait.check()?;
            if wait
                .bound
                .is_some_and(|bound| hawdb_core::time::Instant::now() >= bound)
            {
                // The caller maps this to its own busy result.
                self.ensure_healthy()?;
                return Err(HawDBError::branch_busy(AUTOMATIC_CHECKPOINT_CAPACITY));
            }
            // Releasing old COW owners and discarding abandoned preparations
            // run off the writer gate while still retaining admission. Only
            // writers with room may bypass that resource cleanup.
            // Handoff lets the frontend adopt the published generation before
            // mutation. Active retirement retains its storage pressure fence;
            // GC does not need an admission held by the foreground caller.
            // After the circuit stopped in this WAL generation, a re-armed
            // attempt may fail again. Until a checkpoint completes, writers
            // near the base-relative limit wait for it instead of growing
            // the debt its retry must capture (#1618).
            let waits_for_capacity = matches!(
                state.phase,
                Phase::Preparing | Phase::Discarding | Phase::Releasing
            ) && !state.sync_group_active
                && (preparation_needs_capacity(&state)
                    || (state.operation_rearm_at.is_some() && needs_headroom(&state)));
            let capacity_remaining = if waits_for_capacity {
                // A liveness bound, not a total one (#2163): the writer waits
                // while the drain makes progress, and the limit restarts at
                // every progress the owner reports (preparation or catch-up
                // units). The fence itself never admits a commit, so the
                // debt stays below the limits however long the drain takes;
                // a drain that stops making progress still returns the
                // retryable busy result after the limit. Publication that
                // frees capacity changes the predicate and lets the loop
                // continue. (Before #2163 this was a total 5 s bound, so a
                // drain slower than the writers refused them part way, #1637.)
                // `CAPACITY_WAIT_TOTAL_LIMIT` still bounds the whole wait.
                let now = self.frontend_now();
                let progress = self.work_progress.load(Ordering::Acquire);
                let total = *capacity_total_deadline
                    .get_or_insert_with(|| now + capacity_wait_total_limit(&state));
                match capacity_progress {
                    None => {
                        state.report.capacity_fence_waits =
                            state.report.capacity_fence_waits.saturating_add(1);
                        state.report.last_capacity_fence =
                            capacity_fence_limit(&state).or_else(|| headroom_limit(&state));
                    }
                    Some(observed) if observed != progress => {
                        capacity_deadline =
                            Some((now + PREPARATION_CAPACITY_WAIT_LIMIT).min(total));
                        state.report.capacity_fence_renewals =
                            state.report.capacity_fence_renewals.saturating_add(1);
                    }
                    Some(_) => {}
                }
                capacity_progress = Some(progress);
                let deadline = capacity_deadline
                    .get_or_insert_with(|| (now + PREPARATION_CAPACITY_WAIT_LIMIT).min(total));
                let started = *capacity_started.get_or_insert_with(hawdb_core::time::Instant::now);
                let remaining = deadline.saturating_duration_since(now);
                if remaining.is_zero() {
                    self.ensure_healthy()?;
                    state.report.capacity_fence_refusals =
                        state.report.capacity_fence_refusals.saturating_add(1);
                    return Err(HawDBError::branch_busy_after(
                        AUTOMATIC_CHECKPOINT_CAPACITY,
                        Some(started.elapsed()),
                    ));
                }
                if let Some(error) = caller_expired(Some(started)) {
                    self.ensure_healthy()?;
                    return Err(error);
                }
                // Progress does not notify; look at it again soon.
                Some(remaining.min(CAPACITY_PROGRESS_POLL))
            } else {
                None
            };
            // An exhausted circuit starts no drain by itself. A writer that
            // would fence for headroom re-arms it once its backoff expires,
            // and meanwhile waits within the same capacity deadline. It never
            // grows the debt past what one drain can capture (#1618).
            let rearm_remaining = if state.phase == Phase::Idle
                && state.enabled
                && !state.stopping
                && state.suspensions == 0
                && !state.sync_group_active
                && state.report.operation_retry_exhausted
                && pressure_pending(&state)
                && needs_headroom(&state)
            {
                let now = self.frontend_now();
                match state.operation_rearm_at {
                    Some(at) if at > now => {
                        let deadline = capacity_deadline
                            .get_or_insert_with(|| now + PREPARATION_CAPACITY_WAIT_LIMIT);
                        let started =
                            *capacity_started.get_or_insert_with(hawdb_core::time::Instant::now);
                        let remaining = deadline.saturating_duration_since(now);
                        if remaining.is_zero() {
                            self.ensure_healthy()?;
                            return Err(HawDBError::branch_busy_after(
                                AUTOMATIC_CHECKPOINT_CAPACITY,
                                Some(started.elapsed()),
                            ));
                        }
                        if let Some(error) = caller_expired(Some(started)) {
                            self.ensure_healthy()?;
                            return Err(error);
                        }
                        Some(remaining.min(at - now))
                    }
                    _ => {
                        rearm_operation_retry(&mut state);
                        self.notify_all();
                        // Wait for the attempt this re-arm grants, not one
                        // that failed before it.
                        observed_attempts = state.attempts_started;
                        None
                    }
                }
            } else {
                None
            };
            let preparation_remaining = if state.phase == Phase::Preparing
                && !state.sync_group_active
                && needs_headroom(&state)
            {
                let deadline = preparation_deadline
                    .get_or_insert_with(|| self.frontend_now() + PREPARATION_BACKOFF_LIMIT);
                Some(deadline.saturating_duration_since(self.frontend_now()))
            } else {
                None
            };
            let must_fence = state.phase == Phase::Finalizing
                || rearm_remaining.is_some()
                || (self.publication_requested.load(Ordering::Acquire) && !state.sync_group_active)
                || (state.phase == Phase::Draining && !state.sync_group_active)
                || waits_for_capacity
                || (state.phase == Phase::Retiring
                    && !state.sync_group_active
                    && pressure_pending(&state)
                    && needs_headroom(&state))
                || (state.phase == Phase::Idle
                    && state.enabled
                    && !state.stopping
                    && state.suspensions == 0
                    && !state.sync_group_active
                    && !state.report.operation_retry_exhausted
                    && state.attempts_started == observed_attempts
                    && pressure_pending(&state)
                    && needs_headroom(&state));
            if !must_fence && preparation_remaining.is_none_or(|remaining| remaining.is_zero()) {
                if preparation_remaining.is_some() {
                    state.report.preparation_backoff_expirations = state
                        .report
                        .preparation_backoff_expirations
                        .saturating_add(1);
                }
                break;
            }
            if !notified_owner {
                // Entering pressure backoff requests an attempt immediately.
                // The owner and this predicate share the mutex, so the wake
                // cannot be lost between predicate evaluation and waiting.
                self.notify_all();
                notified_owner = true;
            }
            #[cfg(all(test, feature = "background-maintenance", not(target_arch = "wasm32")))]
            if let Some(probe) = &state.frontend_wait_probe {
                let _ = probe.send(state.phase);
            }
            let timeout = if must_fence {
                capacity_remaining.or(rearm_remaining)
            } else {
                preparation_remaining
            };
            #[cfg(test)]
            let timeout = if self
                .frontend_clock
                .lock()
                .unwrap_or_else(|error| error.into_inner())
                .is_some()
            {
                // A frozen policy clock advances only through explicit wakes.
                // Real one-nanosecond waits would spin and queue stale probes.
                None
            } else {
                timeout
            };
            // The caller's deadlines are real time, even under a frozen
            // policy clock: a capacity or re-arm wait ends at its wait
            // deadline, and every other fence at its task deadline, where the
            // check above stops it.
            let caller_limit =
                if must_fence && (capacity_remaining.is_some() || rearm_remaining.is_some()) {
                    caller_deadline
                } else {
                    task_deadline
                };
            let caller_limit = match (caller_limit, wait.bound) {
                (Some(limit), Some(bound)) => Some(limit.min(bound)),
                (limit, bound) => limit.or(bound),
            };
            let timeout = match caller_limit.map(|deadline| {
                deadline.saturating_duration_since(hawdb_core::time::Instant::now())
            }) {
                Some(caller) => Some(timeout.map_or(caller, |timeout| timeout.min(caller))),
                None => timeout,
            };
            state = if let Some(remaining) = timeout {
                self.changed
                    .wait_timeout(state, remaining)
                    .map_err(|_| Self::poisoned())?
                    .0
            } else {
                self.changed.wait(state).map_err(|_| Self::poisoned())?
            };
            #[cfg(all(test, feature = "background-maintenance", not(target_arch = "wasm32")))]
            if let Some(probe) = state.frontend_resume_probe.take() {
                drop(state);
                probe.observe();
                state = self.lock()?;
            }
        }
        self.ensure_healthy()?;
        Ok(state)
    }

    fn lock(&self) -> Result<MutexGuard<'_, State>> {
        self.state.lock().map_err(|_| Self::poisoned())
    }

    fn request_publication(&self) -> PublicationRequest<'_> {
        self.publication_requested.store(true, Ordering::Release);
        PublicationRequest(self)
    }

    fn poisoned() -> HawDBError {
        HawDBError::StorageIntegrity("automatic checkpoint owner lock is poisoned".into())
    }

    pub(super) fn submit(
        &self,
        state: &mut State,
        store: &GraphStore,
        catalog: &Catalog,
    ) -> Option<Source> {
        if !state.enabled || state.stopping {
            return None;
        }
        let finished_group = state.sync_group_active && !store.wal_sync_group_active();
        state.sync_group_active = store.wal_sync_group_active();
        state.debt = store.checkpoint_debt_snapshot();
        // From the frontend, not the coalesced source: a new index must be
        // seen even while the owner keeps an older captured source (#2019).
        state.unserved_graph_indexes =
            store.graph_indexes_not_served_by_persistent_projection(catalog);
        state.schema_checkpoint_pending = store.relational_row_schema_checkpoint_required()
            && store.relational_row_schema_checkpoint_deferred().is_none();
        let generation = state.debt.map(|debt| debt.wal_generation);
        let generation_changed = generation != state.operation_generation;
        if generation_changed {
            state.operation_generation = generation;
            state.operation_failures_in_generation = 0;
            state.report.operation_retry_exhausted = false;
            state.operation_rearm_at = None;
            state.operation_rearm_delay = Duration::ZERO;
        }
        // Only a published checkpoint, automatic or explicit, ends a memory
        // stall. Other WAL generation changes (an immutable-root WAL handoff,
        // replay of sealed WAL intervals) leave the stall and its backoff.
        if let (Some(base), Some(debt)) = (state.memory_stall.denied_checkpoint_epoch, state.debt)
            && debt.checkpoint_commit_epoch > base
        {
            clear_memory_stall(state);
        }
        let identity = store.checkpoint_source_identity();
        let changed = identity != state.last_identity;
        let managed = self
            .frontend_runtime
            .get()
            .and_then(Weak::upgrade)
            .is_some();
        let capture = !managed
            || state.snapshot_requested
            || generation_changed
            || finished_group
            || self.publication_requested.load(Ordering::Acquire)
            || state.latest.as_ref().is_none_or(|source| {
                source
                    .store
                    .checkpoint_debt_snapshot()
                    .is_none_or(|debt| debt.commit_epoch <= debt.checkpoint_commit_epoch)
            });
        let retired = if (changed && capture) || finished_group || state.snapshot_requested {
            state.snapshot_requested = false;
            let mut next = Source::capture(store, catalog);
            let mut retired = state.latest.take();
            if let Some(previous) = &mut retired
                && previous
                    .preparing
                    .as_ref()
                    .is_some_and(|preparing| preparing.frame.can_continue_from(store))
            {
                next.preparing = previous.preparing.take();
            }
            state.latest = Some(next);
            retired
        } else {
            None
        };
        // Every commit still publishes its exact identity and scheduling debt.
        // Only data-view capture is coalesced; publication must refresh it.
        state.last_identity = identity;
        self.notify_all();
        // The last owner of an older COW snapshot may destroy a large map.
        // Its caller must release the publication guard before dropping it.
        retired
    }

    fn refresh_source(&self, state: &mut State) -> Result<SourceRefresh> {
        if state
            .latest
            .as_ref()
            .and_then(|source| source.store.checkpoint_source_identity())
            == state.last_identity
        {
            return Ok(SourceRefresh::Current);
        }
        let Some(frontend) = self.frontend_runtime.get().and_then(Weak::upgrade) else {
            return Ok(SourceRefresh::Current);
        };
        state.snapshot_requested = true;
        // Control precedes this nonblocking runtime acquisition. Never wait
        // for a frontend that may itself be waiting to submit through Control.
        let Some(runtime) = frontend.try_read(self)? else {
            return Ok(SourceRefresh::Busy);
        };
        let retired = self.submit(state, &runtime.store, &runtime.catalog);
        drop(runtime);
        Ok(SourceRefresh::Captured(retired.map(Box::new)))
    }

    pub(super) fn adopt(&self, state: &mut State, store: &mut GraphStore) -> Result<()> {
        let Some(selected) = state.selected.take() else {
            return Ok(());
        };
        let _timer = ThreadWaitTimer::new(ThreadWaitKind::Adoption);
        self.handoff_ready.store(false, Ordering::Release);
        // Adoption makes the frontend serve the selected store, and with it
        // the caught-up tail as resident delta: `adopt_selected_checkpoint`
        // releases the tail's governor charge in that same step, and on its
        // refusal path (#2124). A store refused before it is offered is
        // released here.
        let mut selected_store = selected.store;
        let (old, reclamation) = match selected_store
            .checkpoint_reclamation_context()
            .inspect_err(|_| {
                selected_store.release_decoded_checkpoint_charges();
            })
            .and_then(|context| {
                store
                    .adopt_selected_checkpoint(*selected_store, selected.expected)
                    .map(|old| (Box::new(old), Box::new(context)))
            }) {
            Ok(value) => value,
            Err(error) => {
                state.phase = Phase::Idle;
                state.stopping = true;
                state.report.waiting_for_handoff = false;
                state.report.failed_attempts += 1;
                self.failed.store(true, Ordering::Release);
                self.notify_all();
                return Err(error);
            }
        };
        state.retired = Some(Retired {
            old,
            selected: reclamation,
            candidate: selected.candidate,
            admission: selected.admission,
        });
        state.phase = Phase::Retiring;
        state.report.waiting_for_handoff = false;
        self.notify_all();
        Ok(())
    }

    pub(super) fn adopt_for_read(&self, store: &mut GraphStore) -> Result<()> {
        self.ensure_healthy()?;
        if !self.handoff_ready.load(Ordering::Acquire) {
            return Ok(());
        }
        // Publication never mutates the admitted frontend. A read can retain
        // that generation if the owner is busy; reclamation waits for adoption.
        let mut state = match self.state.try_lock() {
            Ok(state) => state,
            Err(TryLockError::WouldBlock) => return Ok(()),
            Err(TryLockError::Poisoned(_)) => return Err(Self::poisoned()),
        };
        self.ensure_healthy()?;
        self.adopt(&mut state, store)
    }

    #[cfg(all(test, feature = "background-maintenance", not(target_arch = "wasm32")))]
    pub(super) fn is_idle_for_test(&self) -> Result<bool> {
        let state = self.lock()?;
        Ok(state.phase == Phase::Idle
            && state.selected.is_none()
            && state.retired.is_none()
            && state.task.is_none())
    }

    /// Everything that changes while the owner works, or `None` while another
    /// thread holds the state. Never waits, so a wedged owner cannot also stop
    /// its observer (#1985).
    #[cfg(all(
        test,
        feature = "background-maintenance",
        feature = "test-support",
        not(target_arch = "wasm32")
    ))]
    pub(super) fn owner_progress_for_test(&self) -> Result<Option<OwnerProgress>> {
        self.ensure_healthy()?;
        let state = match self.state.try_lock() {
            Ok(state) => state,
            Err(TryLockError::WouldBlock) => return Ok(None),
            Err(TryLockError::Poisoned(_)) => return Err(Self::poisoned()),
        };
        Ok(Some(OwnerProgress {
            phase: state.phase,
            selected: state.selected.is_some(),
            retired: state.retired.is_some(),
            running: state.task.is_some(),
            attempts_started: state.attempts_started,
            work_progress: self.work_progress.load(Ordering::Relaxed),
            report: state.report.clone(),
        }))
    }

    #[cfg(all(test, feature = "background-maintenance", not(target_arch = "wasm32")))]
    pub(super) fn pause_idle_handoff_for_test(&self) -> Result<HandoffPauseForTest> {
        let (paused, observed) = std::sync::mpsc::channel();
        let (resume, continuation) = std::sync::mpsc::channel();
        self.lock()?.idle_handoff_probe = Some(Arc::new(OwnerPauseProbe {
            paused,
            resume: Mutex::new(continuation),
        }));
        Ok(HandoffPauseForTest { observed, resume })
    }

    pub(super) fn has_pending_handoff(&self) -> bool {
        self.handoff_ready.load(Ordering::Acquire)
    }

    pub(super) fn suspend(self: &Arc<Self>) -> Result<Suspension> {
        let mut state = self.lock()?;
        state.suspensions = state.suspensions.checked_add(1).ok_or_else(|| {
            HawDBError::StorageIntegrity("checkpoint suspension count overflow".into())
        })?;
        if let Some(task) = &state.task {
            task.cancellation().cancel();
        }
        // Manual checkpoint/backup/compaction can reuse the same generation
        // namespace. Finish abandoning private work before the caller proceeds.
        // Destruction can include COW maps and staging cleanup, so do it off-gate.
        let pending = state.pending.take();
        let preparation = state
            .latest
            .as_mut()
            .and_then(|source| source.preparing.take());
        let owns_cleanup =
            state.phase == Phase::Idle && (pending.is_some() || preparation.is_some());
        if owns_cleanup {
            state.phase = Phase::Discarding;
        }
        self.notify_all();
        drop(state);
        drop(pending);
        drop(preparation);
        if owns_cleanup {
            let mut state = self.lock()?;
            state.phase = Phase::Idle;
            self.notify_all();
        }
        Ok(Suspension {
            control: Arc::clone(self),
        })
    }

    pub(super) fn set_governor(&self, governor: RuntimeGovernor) -> Result<()> {
        let mut state = self.lock()?;
        state.governor = Some(governor);
        // A replaced governor can change capacity: retry promptly. The stall
        // counter still clears only when a checkpoint is published.
        state.memory_stall.retry_streak = 0;
        state.memory_stall.retry_at = None;
        drop(state);
        self.notify_all();
        Ok(())
    }

    pub(super) fn release_suspended_source(&self) -> Result<()> {
        let mut state = self.lock()?;
        if state.enabled && (state.suspensions == 0 || state.phase != Phase::Idle) {
            return Err(HawDBError::StorageIntegrity(
                "checkpoint source release requires an idle suspended owner".into(),
            ));
        }
        let source = state.latest.take();
        // The following mutable frontend guard must recapture even if the
        // reclamation operation does not change the WAL/source identity.
        state.last_identity = None;
        drop(state);
        // Releasing snapshot/branch leases and old COW pages can scale with
        // the source. Never destroy them under the publication mutex.
        drop(source);
        Ok(())
    }

    pub(super) fn report(&self) -> Result<Option<AutomaticCheckpointReport>> {
        let mut report = {
            let state = self.lock()?;
            if !state.enabled {
                return Ok(None);
            }
            let mut report = state.report.clone();
            let staged_dir = self
                .staged_candidate_dir
                .lock()
                .unwrap_or_else(|error| error.into_inner())
                .clone();
            report.staged_candidate = staged_dir.is_some();
            report.staged_candidate_dir = staged_dir;
            report.backlog = state
                .debt
                .as_ref()
                .map(AutomaticCheckpointBacklog::from_debt);
            report
        };
        (report.oversized_records, report.last_oversized_record) =
            self.oversized_records.snapshot();
        Ok(Some(report))
    }

    /// The stall of an owner that branch admission has not started yet: no
    /// attempt counted, only the governor's capacity and budget flags.
    pub(super) fn unarmed_stall(
        &self,
        governor: Option<RuntimeGovernor>,
    ) -> Result<AutomaticCheckpointStall> {
        let (governor, floor) = {
            let state = self.lock()?;
            (
                state.governor.clone().or(governor),
                checkpoint_floor(&state),
            )
        };
        let limits = governor
            .unwrap_or_else(|| {
                RuntimeGovernor::detect(
                    hawdb_qos::RuntimeGovernorConfig::shared_host(),
                    hawdb_qos::IoConcurrencyBudget::shared_host(),
                )
            })
            .snapshot()
            .limits;
        Ok(AutomaticCheckpointStall {
            capacity_below_checkpoint_floor: limits.memory_capacity_bytes < floor,
            budget_below_checkpoint_floor: limits.memory_budget_bytes < floor,
            ..AutomaticCheckpointStall::default()
        })
    }

    pub(super) fn stall(&self) -> Result<Option<AutomaticCheckpointStall>> {
        let (mut stall, governor) = {
            let state = self.lock()?;
            if !state.enabled {
                return Ok(None);
            }
            let stall = &state.memory_stall;
            (
                AutomaticCheckpointStall {
                    consecutive_memory_denials: stall.denials,
                    consecutive_delta_limit_refusals: stall.delta_limit_refusals,
                    stalled: stall.stalled_since.is_some(),
                    stalled_since: stall.stalled_since,
                    last_memory_denial_bytes: stall.last_denial_bytes,
                    last_completed_at: stall.last_completed_at,
                    capacity_below_checkpoint_floor: false,
                    budget_below_checkpoint_floor: false,
                },
                (state.governor.clone(), checkpoint_floor(&state)),
            )
        };
        let (governor, floor) = governor;
        // Never inspect the governor while holding the owner's mutex.
        if let Some(governor) = governor {
            let limits = governor.snapshot().limits;
            stall.capacity_below_checkpoint_floor = limits.memory_capacity_bytes < floor;
            stall.budget_below_checkpoint_floor = limits.memory_budget_bytes < floor;
        }
        Ok(Some(stall))
    }
}

#[derive(Debug)]
pub(crate) struct Suspension {
    control: Arc<Control>,
}

impl Suspension {
    /// Drops the automatic owner's parked source while this caller-held
    /// suspension still excludes a new automatic publication. A manual
    /// checkpoint has already captured and prepared its own source, so
    /// retaining this stale clone would pin the superseded immutable root
    /// through the publication sweep. The next automatic attempt recaptures
    /// the advanced runtime.
    pub(super) fn discard_cached_source(&self) -> Result<()> {
        let mut state = self.control.lock()?;
        let source = state.latest.take();
        state.last_identity = None;
        drop(state);
        // Releasing snapshot/branch leases and old COW pages can scale with
        // the source. Never destroy them under the publication mutex.
        drop(source);
        Ok(())
    }

    pub(super) fn wait_idle(&self) -> Result<()> {
        let mut state = self.control.lock()?;
        while state.phase != Phase::Idle {
            #[cfg(all(test, feature = "background-maintenance", not(target_arch = "wasm32")))]
            if let Some(probe) = &state.manual_wait_probe {
                let _ = probe.send(state.phase);
            }
            state = self
                .control
                .changed
                .wait(state)
                .map_err(|_| Control::poisoned())?;
        }
        Ok(())
    }
}

impl Drop for Suspension {
    fn drop(&mut self) {
        let mut state = self
            .control
            .state
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        state.suspensions -= 1;
        self.control.notify_all();
    }
}

/// Whether `config` lets a persistent, writable database run the automatic
/// owner (the store-side conditions are checked when it starts).
pub(super) fn configured_for_automatic_checkpoints(config: &DatabaseConfig) -> bool {
    cfg!(all(
        feature = "background-maintenance",
        not(target_arch = "wasm32")
    )) && config
        .runtime_capabilities
        .is_enabled(hawdb_core::RuntimeCapability::BackgroundMaintenance)
        && !config.read_only
}

#[derive(Debug)]
pub(super) struct Owner {
    control: Arc<Control>,
    worker: Option<JoinHandle<()>>,
}

impl Owner {
    pub(super) fn start(
        control: Arc<Control>,
        store: &GraphStore,
        catalog: &Catalog,
        pins: Arc<Mutex<ReaderPins>>,
        config: &DatabaseConfig,
        scheduler: LocalQosScheduler,
        governor: Option<RuntimeGovernor>,
    ) -> Result<Option<Self>> {
        let eligible = cfg!(all(
            feature = "background-maintenance",
            not(target_arch = "wasm32")
        )) && config
            .runtime_capabilities
            .is_enabled(hawdb_core::RuntimeCapability::BackgroundMaintenance)
            && !config.read_only
            && store
                .checkpoint_debt_snapshot()
                .is_some_and(|debt| !debt.read_only);
        if !eligible {
            return Ok(None);
        }
        let execution_scheduler = preparation_scheduler().map_err(|error| {
            HawDBError::from_storage_error_with_context(error, "cannot start checkpoint scheduler")
        })?;
        let governor = governor.unwrap_or_else(|| {
            RuntimeGovernor::detect(
                hawdb_qos::RuntimeGovernorConfig::shared_host(),
                hawdb_qos::IoConcurrencyBudget::shared_host(),
            )
        });
        let retired = {
            let mut state = control.lock()?;
            state.enabled = true;
            state.governor = Some(governor);
            control.submit(&mut state, store, catalog)
        };
        drop(retired);
        let worker_control = Arc::clone(&control);
        let max_age = config.automatic_checkpoint_max_age;
        let worker = std::thread::Builder::new()
            .name("hawdb-checkpoint".into())
            .spawn(move || {
                let failure_control = Arc::clone(&worker_control);
                if std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                    run(
                        worker_control,
                        scheduler,
                        execution_scheduler,
                        pins,
                        max_age,
                    );
                }))
                .is_err()
                {
                    failure_control.failed.store(true, Ordering::Release);
                    let mut state = failure_control
                        .state
                        .lock()
                        .unwrap_or_else(|error| error.into_inner());
                    state.stopping = true;
                    state.phase = Phase::Idle;
                    state.report.preparing = false;
                    state.report.failed_attempts += 1;
                    failure_control.notify_all();
                }
            });
        let worker = match worker {
            Ok(worker) => worker,
            Err(error) => {
                let latest = {
                    let mut state = control.lock()?;
                    state.enabled = false;
                    state.latest.take()
                };
                drop(latest);
                return Err(HawDBError::Storage(format!(
                    "cannot start checkpoint owner: {error}"
                )));
            }
        };
        control
            .handoff_thread
            .set(worker.thread().clone())
            .expect("one checkpoint owner thread");
        control.notify_all();
        Ok(Some(Self {
            control,
            worker: Some(worker),
        }))
    }

    pub(super) fn stop(&mut self) {
        {
            let mut state = self
                .control
                .state
                .lock()
                .unwrap_or_else(|error| error.into_inner());
            state.stopping = true;
            if let Some(task) = &state.task {
                task.cancellation().cancel();
            }
            self.control.notify_all();
        }
        if let Some(worker) = self.worker.take() {
            let _ = worker.join();
        }
        let owned = {
            let mut state = self
                .control
                .state
                .lock()
                .unwrap_or_else(|error| error.into_inner());
            let selected = state.selected.take();
            self.control.handoff_ready.store(false, Ordering::Release);
            if selected.is_some() {
                // Disk authority has moved, but the old frontend has not
                // adopted it. Discarding this handoff must fail closed.
                self.control.failed.store(true, Ordering::Release);
            }
            let owned = (
                state.latest.take(),
                state.pending.take(),
                selected,
                state.retired.take(),
                state.task.take(),
            );
            state.phase = Phase::Discarding;
            state.report.preparing = false;
            state.report.waiting_for_handoff = false;
            self.control.notify_all();
            owned
        };
        // Joining the worker is insufficient when observers retain Control.
        // Release COW snapshots, open locks and builders outside the gate;
        // Selected/Retired retain admission until their storage is destroyed.
        let mut owned = owned;
        if let Some(selected) = &mut owned.2 {
            // A discarded handoff never serves its tail: release the decoded
            // tail's governor charge even if a reader still shares it (#2124).
            selected.store.release_decoded_checkpoint_charges();
        }
        drop(owned);
        let mut state = self
            .control
            .state
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        state.phase = Phase::Idle;
        self.control.notify_all();
    }
}

impl Drop for Owner {
    fn drop(&mut self) {
        self.stop();
    }
}

fn run(
    control: Arc<Control>,
    scheduler: LocalQosScheduler,
    execution_scheduler: Arc<Scheduler>,
    pins: Arc<Mutex<ReaderPins>>,
    max_age: Duration,
) {
    static NEXT_KEY: AtomicU64 = AtomicU64::new(1);
    let scheduler_key = TaskKey::new(NEXT_KEY.fetch_add(1, Ordering::Relaxed));
    let reclamation_key = TaskKey::new(NEXT_KEY.fetch_add(1, Ordering::Relaxed));
    loop {
        let (mut source, pending, governor, task) = {
            let mut state = control
                .state
                .lock()
                .unwrap_or_else(|error| error.into_inner());
            loop {
                if state.stopping {
                    return;
                }
                #[cfg(all(test, feature = "background-maintenance", not(target_arch = "wasm32")))]
                if state.phase == Phase::Handoff
                    && let Some(probe) = state.idle_handoff_probe.take()
                {
                    // Fixture pause is outside both gates: read-side adoption
                    // remains executable while the automatic adopter waits.
                    drop(state);
                    probe.observe();
                    state = control
                        .state
                        .lock()
                        .unwrap_or_else(|error| error.into_inner());
                    continue;
                }
                if state.phase == Phase::Handoff
                    && let Some(frontend) = control.frontend_runtime.get().and_then(Weak::upgrade)
                {
                    let wake_epoch = control.handoff_wake_epoch.load(Ordering::Acquire);
                    match frontend.try_write(&control) {
                        Ok(Some(mut runtime)) => {
                            let retired_source = match control.adopt(&mut state, &mut runtime.store)
                            {
                                Ok(()) => {
                                    control.submit(&mut state, &runtime.store, &runtime.catalog)
                                }
                                Err(_) => {
                                    control.failed.store(true, Ordering::Release);
                                    state.stopping = true;
                                    None
                                }
                            };
                            drop(runtime);
                            drop(state);
                            drop(retired_source);
                            state = control
                                .state
                                .lock()
                                .unwrap_or_else(|error| error.into_inner());
                            continue;
                        }
                        Ok(None) => {
                            // Guard drop unparks after releasing the runtime.
                            // park/unpark preserves a notification arriving
                            // before the wait; reads never acquire Control.
                            #[cfg(all(
                                test,
                                feature = "background-maintenance",
                                not(target_arch = "wasm32")
                            ))]
                            let park_probe = state.handoff_park_probe.take();
                            drop(state);
                            #[cfg(all(
                                test,
                                feature = "background-maintenance",
                                not(target_arch = "wasm32")
                            ))]
                            if let Some(probe) = park_probe {
                                probe.observe();
                            }
                            if control.handoff_wake_epoch.load(Ordering::Acquire) == wake_epoch {
                                // No blocking operation occurs between the
                                // final epoch check and park: an unpark in
                                // that interval retains the thread token.
                                std::thread::park();
                            }
                            state = control
                                .state
                                .lock()
                                .unwrap_or_else(|error| error.into_inner());
                            continue;
                        }
                        Err(_) => {
                            control.failed.store(true, Ordering::Release);
                            state.stopping = true;
                            state.report.failed_attempts += 1;
                            control.notify_all();
                            continue;
                        }
                    }
                }
                if let Some(mut retired) = state.retired.take() {
                    let task = RuntimeTaskContext::default();
                    state.task = Some(task.clone());
                    let scope = if state.suspensions == 0 {
                        RetirementScope::Background
                    } else {
                        RetirementScope::CallerRequested
                    };
                    drop(state);
                    #[cfg(all(
                        test,
                        feature = "background-maintenance",
                        not(target_arch = "wasm32")
                    ))]
                    let probe = control
                        .state
                        .lock()
                        .unwrap_or_else(|error| error.into_inner())
                        .retirement_probe
                        .take();
                    #[cfg(all(
                        test,
                        feature = "background-maintenance",
                        not(target_arch = "wasm32")
                    ))]
                    if let Some(probe) = probe {
                        probe.observe();
                    }
                    let result = match scope {
                        RetirementScope::Background => {
                            let (returned, result) = reclamation::scheduled_reclaim(
                                &execution_scheduler,
                                reclamation_key,
                                retired,
                                Arc::clone(&pins),
                                &task,
                            );
                            retired = returned;
                            result
                        }
                        RetirementScope::CallerRequested => {
                            reclaim_retired_generations(&mut retired, &pins, &task)
                        }
                    };
                    state = control
                        .state
                        .lock()
                        .unwrap_or_else(|error| error.into_inner());
                    if result.is_err() {
                        control.failed.store(true, Ordering::Release);
                        state.stopping = true;
                        state.report.failed_attempts += 1;
                    }
                    state.phase = Phase::Releasing;
                    state.task = None;
                    control.notify_all();
                    #[cfg(all(
                        test,
                        feature = "background-maintenance",
                        not(target_arch = "wasm32")
                    ))]
                    let probe = state.retirement_drop_probe.take();
                    drop(state);
                    #[cfg(all(
                        test,
                        feature = "background-maintenance",
                        not(target_arch = "wasm32")
                    ))]
                    if let Some(probe) = probe {
                        probe.observe();
                    }
                    // Disk reclamation has finished. Old COW destruction must
                    // not extend the physical retirement phase. Synchronous
                    // maintenance still waits for complete resource release.
                    // Its admission stays owned until the final storage drop.
                    release_retired_state(retired);
                    state = control
                        .state
                        .lock()
                        .unwrap_or_else(|error| error.into_inner());
                    state.phase = Phase::Idle;
                    control.notify_all();
                    continue;
                }
                // A writer that declared a commit too large for the remaining
                // live-overlay headroom also makes the source due (#1479).
                let projection_due = projection_build_due(&state);
                let schema_due = schema_checkpoint_due(&state);
                let due = projection_due
                    || schema_due
                    || state.latest.as_ref().is_some_and(|source| {
                        due(source, max_age)
                            || state.debt.is_some_and(|debt| {
                                !debt.read_only
                                    && debt.commit_epoch > debt.checkpoint_commit_epoch
                                    && (soft_pressure(debt) || headroom_demand_short(&state))
                            })
                    });
                if state.phase == Phase::Idle
                    && state.suspensions == 0
                    && !state.sync_group_active
                    && !state.report.operation_retry_exhausted
                    // A memory backoff defers ordinary triggers. A writer
                    // fenced for headroom still gets its one attempt.
                    && (!memory_retry_pending(&state, control.frontend_now())
                        || (pressure_pending(&state) && needs_headroom(&state)))
                    && (due || state.pending.is_some())
                {
                    #[cfg(all(
                        test,
                        feature = "background-maintenance",
                        not(target_arch = "wasm32")
                    ))]
                    if let Some(probe) = state.idle_start_probe.take() {
                        drop(state);
                        probe.observe();
                        state = control
                            .state
                            .lock()
                            .unwrap_or_else(|error| error.into_inner());
                        continue;
                    }
                    // Refresh an idle, coalesced source before deriving its
                    // preparation allocation limit. No runtime lock is waited
                    // on while Control is held.
                    match control.refresh_source(&mut state) {
                        Ok(SourceRefresh::Current) => {}
                        Ok(SourceRefresh::Captured(retired)) => {
                            drop(state);
                            drop(retired);
                            state = control
                                .state
                                .lock()
                                .unwrap_or_else(|error| error.into_inner());
                            continue;
                        }
                        Ok(SourceRefresh::Busy) => {
                            state.attempts_started = state.attempts_started.wrapping_add(1);
                            state.report.deferred_attempts += 1;
                            control.notify_all();
                            state = control
                                .changed
                                .wait_timeout(state, RETRY_DELAY)
                                .unwrap_or_else(|error| error.into_inner())
                                .0;
                            continue;
                        }
                        Err(_) => {
                            control.failed.store(true, Ordering::Release);
                            state.stopping = true;
                            state.report.failed_attempts += 1;
                            control.notify_all();
                            continue;
                        }
                    }
                    // A pending foreground waiter gives this owner one attempt.
                    // Denial must release it instead of repeatedly waiting on
                    // an unavailable background reservation.
                    state.attempts_started = state.attempts_started.wrapping_add(1);
                    if projection_due {
                        state.projection_build_attempted =
                            Some(state.unserved_graph_indexes.clone());
                    }
                    if schema_due {
                        state.schema_checkpoint_attempted =
                            state.debt.map(|debt| debt.checkpoint_commit_epoch);
                    }
                    state.phase = Phase::Preparing;
                    state.report.preparing = true;
                    // Writers fenced until this drain starts re-evaluate now:
                    // they proceed, or wait for its capacity (#1933).
                    control.notify_all();
                    let task = RuntimeTaskContext::default();
                    state.task = Some(task.clone());
                    break (
                        state.latest.take().expect("due source exists"),
                        state.pending.take(),
                        state
                            .governor
                            .clone()
                            .expect("enabled owner has a governor"),
                        task,
                    );
                }
                #[cfg(all(test, feature = "background-maintenance", not(target_arch = "wasm32")))]
                if let Some(probe) = &state.owner_wait_probe {
                    let _ = probe.send(state.phase);
                }
                state = match next_work_delay(&state, max_age, control.frontend_now()) {
                    Some(delay) => {
                        control
                            .changed
                            .wait_timeout(state, delay)
                            .unwrap_or_else(|error| error.into_inner())
                            .0
                    }
                    None => control
                        .changed
                        .wait(state)
                        .unwrap_or_else(|error| error.into_inner()),
                };
            }
        };
        let mut preparation_report = {
            let state = control
                .state
                .lock()
                .unwrap_or_else(|error| error.into_inner());
            PreparationReport {
                progress: Some(control.work_progress.clone()),
                oversized_records: Some(control.oversized_records.clone()),
                staged_candidate_dir: Some(control.staged_candidate_dir.clone()),
                floor: checkpoint_floor(&state),
                #[cfg(test)]
                charge_ledger: state.charge_ledger.clone(),
                ..Default::default()
            }
        };
        let mut retry_delay = RETRY_DELAY;
        let attempt = match pending {
            Some(pending) if pending.candidate.can_continue_from(&source.store) => {
                Ok(Some((pending.candidate, pending.admission)))
            }
            Some(pending) => {
                // A manual source/generation change invalidates the private
                // prefix. Release its state off-gate before a new preparation.
                drop(pending);
                let (next_source, next_report, result) = scheduled_prepare(
                    &execution_scheduler,
                    scheduler_key,
                    source,
                    preparation_report,
                    &scheduler,
                    &governor,
                    &task,
                );
                source = next_source;
                preparation_report = next_report;
                result
            }
            None => {
                let (next_source, next_report, result) = scheduled_prepare(
                    &execution_scheduler,
                    scheduler_key,
                    source,
                    preparation_report,
                    &scheduler,
                    &governor,
                    &task,
                );
                source = next_source;
                preparation_report = next_report;
                result
            }
        };
        {
            let mut state = control
                .state
                .lock()
                .unwrap_or_else(|error| error.into_inner());
            state.report.planning_scans += preparation_report.planning_scans;
            state.report.planning_cache_hits += preparation_report.planning_cache_hits;
            state.report.preparation_admission_denial = preparation_report.admission_denial;
            state.report.preparation_memory_denial = preparation_report.memory_denial;
            if attempt.is_err() && preparation_report.memory_denied() {
                // `prepare` already released the round's frame, leases and
                // owner charge; only the WAL/delta source is kept (#2081).
                let now = control.frontend_now();
                retry_delay =
                    record_memory_denial(&mut state, preparation_report.memory_denied_bytes(), now);
            }
        }
        let (mut candidate, mut admission) = match attempt {
            Ok(Some(work)) => work,
            result => {
                let mut state = control
                    .state
                    .lock()
                    .unwrap_or_else(|error| error.into_inner());
                if result.is_err() {
                    if let (true, Err(error)) = (preparation_report.operation_failed, &result) {
                        let now = control.frontend_now();
                        record_operation_failure(&mut state, error, now);
                        state.report.failed_attempts += 1;
                    } else {
                        state.report.deferred_attempts += 1;
                    }
                    #[cfg(all(
                        test,
                        feature = "background-maintenance",
                        not(target_arch = "wasm32")
                    ))]
                    if let (Some(probe), Err(error)) = (&state.preparation_error_probe, &result) {
                        let _ = probe.send(error.to_string());
                    }
                }
                let keep_preparation = state.suspensions == 0
                    && !state.stopping
                    && !preparation_report.operation_failed;
                let mut discarded = None;
                if let Some(latest) = &mut state.latest {
                    if keep_preparation
                        && source.preparing.as_ref().is_some_and(|preparing| {
                            preparing.frame.can_continue_from(&latest.store)
                        })
                    {
                        discarded = latest.preparing.take();
                        latest.preparing = source.preparing.take();
                    } else {
                        discarded = source.preparing.take();
                    }
                } else {
                    if !keep_preparation {
                        discarded = source.preparing.take();
                    }
                    state.latest = Some(source);
                }
                if discarded.is_some() {
                    state.phase = Phase::Discarding;
                    control.notify_all();
                    drop(state);
                    drop(discarded);
                    state = control
                        .state
                        .lock()
                        .unwrap_or_else(|error| error.into_inner());
                }
                state.phase = Phase::Idle;
                state.task = None;
                state.report.preparing = false;
                control.notify_all();
                #[cfg(all(test, feature = "background-maintenance", not(target_arch = "wasm32")))]
                let probe = state.retry_wait_probe.take();
                #[cfg(all(test, feature = "background-maintenance", not(target_arch = "wasm32")))]
                if let Some(probe) = &probe {
                    let _ = probe.waiting.send(());
                }
                // A wake before a memory backoff expires returns to the idle
                // loop, which does not start another round until then.
                let (state, wake) = control
                    .changed
                    .wait_timeout(state, retry_delay)
                    .unwrap_or_else(|error| error.into_inner());
                #[cfg(all(test, feature = "background-maintenance", not(target_arch = "wasm32")))]
                if let Some(probe) = probe {
                    let _ = probe.woken.send(wake.timed_out());
                }
                let _ = wake;
                drop(state);
                continue;
            }
        };
        // Seal and mount each captured prefix while writes remain admitted.
        // A writer that advances during sealing supplies another suffix for
        // this same candidate; it never causes a database-sized base restart.
        let mut expected = None;
        let result = (|| -> std::result::Result<(), CheckpointOperationError<HawDBError>> {
            let mut publication_request = None;
            loop {
                #[cfg(all(test, feature = "background-maintenance", not(target_arch = "wasm32")))]
                {
                    let probe = control.lock()?.catch_up_probe.clone();
                    if let Some(probe) = probe {
                        probe.observe();
                    }
                }
                // Queue only before writers are asked to yield: once a
                // publication is requested, waiting here would stall them,
                // so a denial releases the round as before.
                let resumed = if publication_request.is_none() {
                    admission
                        .runtime
                        .resume_queued(task.clone(), checkpoint_admission_until())
                } else {
                    admission.runtime.try_resume(task.clone()).map_err(|error| {
                        RuntimeAdmissionWaitError::Refused {
                            error,
                            waited: None,
                        }
                    })
                };
                resumed.map_err(|error| {
                    let reason = match error {
                        RuntimeAdmissionWaitError::Refused { error, .. } => error,
                        RuntimeAdmissionWaitError::Stopped(reason) => {
                            return CheckpointOperationError::Work(CheckpointWorkError::Stopped(
                                reason,
                            ));
                        }
                    };
                    CheckpointOperationError::Work(match reason.code {
                        // Memory refusals release the candidate (#2081).
                        RuntimeAdmissionCode::MemorySaturated
                        | RuntimeAdmissionCode::MemoryPressure => {
                            CheckpointWorkError::Memory(RuntimeMemoryError::AdmissionDenied {
                                requested_bytes: reason.requested,
                                available_bytes: reason.available,
                                retryable: reason.retryable,
                            })
                        }
                        _ => CheckpointWorkError::Contended("checkpoint execution admission"),
                    })
                })?;
                let mut admitted_task = admission
                    .runtime
                    .task_context()
                    .expect("checkpoint execution is admitted")
                    .clone();
                let latest = {
                    let mut state = control.lock()?;
                    if state.stopping || state.suspensions != 0 {
                        return Err(CheckpointOperationError::Work(
                            CheckpointWorkError::Contended("checkpoint owner suspended"),
                        ));
                    }
                    if state.sync_group_active {
                        None
                    } else {
                        state.latest.take()
                    }
                };
                if let Some(latest) = latest {
                    source = latest;
                }
                // The candidate's decoded tail is this owner's working memory
                // until the frontend serves it; adoption releases it (#2124).
                let work = CheckpointWorkContext::new(
                    preparation_report.attributed(admitted_task.clone()),
                )
                .with_served_charges(candidate.served_charges())
                .with_scheduler(scheduler.clone())
                .with_progress_counter(control.work_progress.clone())
                // Catch-up units are one value, key or posting each: charge
                // them to local QoS in groups (#2163).
                .with_grouped_units(hawdb_storage::background::CHECKPOINT_UNITS_PER_GROUP);
                let caught_up_from = candidate.commit_epoch();
                let catch_up_started = Instant::now();
                let caught_up = candidate.catch_up_with_work_context(&source.store, &work);
                {
                    let elapsed = catch_up_started.elapsed();
                    let replayed = candidate.commit_epoch().saturating_sub(caught_up_from);
                    let mut state = control.lock()?;
                    state.report.catch_up_commits =
                        state.report.catch_up_commits.saturating_add(replayed);
                    state.report.catch_up_time = state.report.catch_up_time.saturating_add(elapsed);
                }
                caught_up?;
                candidate.finish_catch_up_with_work_context(&work)?;
                #[cfg(all(
                    test,
                    feature = "background-maintenance",
                    feature = "test-support",
                    not(target_arch = "wasm32")
                ))]
                {
                    let limit = control.lock()?.candidate_delta_limit_for_test;
                    if let Some(limit) = limit {
                        candidate.set_max_out_of_core_delta_bytes_for_test(Some(limit));
                    }
                }
                #[cfg(all(test, feature = "background-maintenance", not(target_arch = "wasm32")))]
                {
                    let probe = control.lock()?.prefix_seal_probe.clone();
                    if let Some(probe) = probe {
                        probe.observe(candidate.commit_epoch())?;
                    }
                }
                task.checkpoint().map_err(|reason| {
                    CheckpointOperationError::Work(CheckpointWorkError::Stopped(reason))
                })?;
                // Admission waits occur before the writer barrier. The final
                // barrier only compares a sealed identity and publishes it.
                #[cfg(all(test, feature = "background-maintenance", not(target_arch = "wasm32")))]
                let publication_io_probe = control.lock()?.publication_io_probe.take();
                let mut publication_wave = admitted_task
                    .acquire_io_wave(std::num::NonZeroUsize::MIN)
                    .map_err(|reason| {
                        CheckpointOperationError::Work(CheckpointWorkError::Io(reason))
                    })?;
                #[cfg(all(test, feature = "background-maintenance", not(target_arch = "wasm32")))]
                if let Some(probe) = publication_io_probe {
                    probe.observe();
                }
                // A writer can need execution/I/O while owning Control. Park
                // both before waiting, and stop fresh writers from repeatedly
                // taking the gate ahead of this already sealed candidate.
                let mut state = match control.state.try_lock() {
                    Ok(state) => state,
                    Err(TryLockError::WouldBlock) => {
                        drop(publication_wave.take());
                        admission.runtime.pause();
                        publication_request.get_or_insert_with(|| control.request_publication());
                        let mut state = control.lock()?;
                        state.report.deferred_attempts += 1;
                        state
                    }
                    Err(TryLockError::Poisoned(_)) => return Err(Control::poisoned().into()),
                };
                if state.last_identity != source.store.checkpoint_source_identity()
                    && state
                        .latest
                        .as_ref()
                        .and_then(|latest| latest.store.checkpoint_source_identity())
                        != state.last_identity
                {
                    publication_request.get_or_insert_with(|| control.request_publication());
                    match control.refresh_source(&mut state)? {
                        SourceRefresh::Current => {}
                        SourceRefresh::Captured(retired) => {
                            drop(state);
                            drop(publication_wave.take());
                            drop(retired);
                            continue;
                        }
                        SourceRefresh::Busy => {
                            drop(publication_wave.take());
                            admission.runtime.pause();
                            let (state, _) = control
                                .changed
                                .wait_timeout(state, RETRY_DELAY)
                                .map_err(|_| Control::poisoned())?;
                            drop(state);
                            continue;
                        }
                    }
                }
                state.phase = Phase::Draining;
                #[cfg(all(test, feature = "background-maintenance", not(target_arch = "wasm32")))]
                if let Some(probe) = state.publication_probe.take() {
                    drop(state);
                    probe.observe();
                    state = control.lock()?;
                }
                if state.sync_group_active {
                    // A foreground flush may need the same I/O pool. Never
                    // retain its capacity while waiting for that flush.
                    drop(publication_wave.take());
                    admission.runtime.pause();
                    while state.sync_group_active
                        && !state.stopping
                        && state.suspensions == 0
                        && task.checkpoint().is_ok()
                    {
                        state = control
                            .changed
                            .wait(state)
                            .unwrap_or_else(|error| error.into_inner());
                    }
                    state.phase = if publication_request.is_some() {
                        Phase::Draining
                    } else {
                        Phase::Preparing
                    };
                    control.notify_all();
                    drop(state);
                    continue;
                }
                if state.stopping || state.suspensions != 0 || task.checkpoint().is_err() {
                    return Err(CheckpointOperationError::Work(
                        CheckpointWorkError::Contended("checkpoint owner suspended"),
                    ));
                }
                if state.latest.as_ref().is_some_and(|latest| {
                    latest.store.checkpoint_source_identity()
                        != source.store.checkpoint_source_identity()
                }) {
                    let bounded_drain = publication_request.is_some()
                        && candidate.remaining_catch_up_bytes(
                            &state.latest.as_ref().expect("advanced source exists").store,
                        )? <= MAX_FINAL_DRAIN_BYTES;
                    let latest = state
                        .latest
                        .take()
                        .expect("validated advanced source exists");
                    state.phase = if bounded_drain {
                        Phase::Draining
                    } else {
                        Phase::Preparing
                    };
                    control.notify_all();
                    drop(state);
                    drop(publication_wave.take());
                    if !bounded_drain {
                        drop(publication_request.take());
                    }
                    source = latest;
                    continue;
                }
                if publication_wave.is_none() {
                    // Control is held now: denial must release the gate, not
                    // wait for a foreground or unrelated physical wave.
                    admission.runtime.try_resume(task.clone()).map_err(|_| {
                        CheckpointOperationError::Work(CheckpointWorkError::Contended(
                            "checkpoint publication execution admission",
                        ))
                    })?;
                    admitted_task = admission
                        .runtime
                        .task_context()
                        .expect("publication execution is admitted")
                        .clone();
                    publication_wave = match admitted_task
                        .try_acquire_io_wave(std::num::NonZeroUsize::MIN)
                        .map_err(|reason| {
                            CheckpointOperationError::Work(CheckpointWorkError::Io(reason))
                        })? {
                        hawdb_core::RuntimeIoWaveTryAcquire::Acquired(wave) => wave,
                        hawdb_core::RuntimeIoWaveTryAcquire::Pending => {
                            return Err(CheckpointOperationError::Work(
                                CheckpointWorkError::Contended(
                                    "checkpoint publication I/O admission",
                                ),
                            ));
                        }
                    };
                }
                if state.last_identity != source.store.checkpoint_source_identity() {
                    return Err(CheckpointOperationError::Work(
                        CheckpointWorkError::Contended(
                            "checkpoint source requires a fresh capture",
                        ),
                    ));
                }
                state.phase = Phase::Finalizing;
                let oldest = pins.lock().map_err(|_| Control::poisoned())?.oldest_epoch();
                expected = source.store.checkpoint_source_identity();
                let result = source
                    .store
                    .publish_checkpoint_candidate_deferred_reclamation(&mut candidate, oldest);
                drop(state);
                drop(publication_wave);
                return result
                    .map(|_| ())
                    .map_err(CheckpointOperationError::Operation);
            }
        })();
        if result.is_ok() {
            // The complete prefix is durable and no builder or publication
            // wave remains active. Frontend adoption needs retained memory,
            // not a CPU or background task slot while the App is idle.
            // Its unused up-front floor returns now, not after retirement.
            admission.runtime.pause();
            admission.runtime.release_unused_floor();
            let mut state = control
                .state
                .lock()
                .unwrap_or_else(|error| error.into_inner());
            #[cfg(test)]
            {
                state.completed_memory_report = Some(admission.runtime.memory_report());
            }
            state.selected = Some(Selected {
                store: source.store,
                expected: expected.expect("durable source identity"),
                candidate,
                admission,
            });
            state.phase = Phase::Handoff;
            state.report.preparing = false;
            state.report.waiting_for_handoff = true;
            state.report.completed_checkpoints += 1;
            clear_memory_stall(&mut state);
            state.memory_stall.last_completed_at = Some(SystemTime::now());
            control.handoff_ready.store(true, Ordering::Release);
            control.notify_all();
        } else {
            let exhausted = {
                let mut state = control
                    .state
                    .lock()
                    .unwrap_or_else(|error| error.into_inner());
                if let Err(CheckpointOperationError::Operation(error)) = &result
                    && delta_limit_refusal(&result).is_none()
                {
                    let now = control.frontend_now();
                    record_operation_failure(&mut state, error, now);
                }
                state.report.operation_retry_exhausted
            };
            if let Some(refusal) = delta_limit_refusal(&result) {
                // The caught-up delta would exceed `max_out_of_core_delta_bytes`
                // (#2124): at catch-up replay, or at publication. Rare, since
                // replay admission refuses each tail transaction that would
                // cross the limit and the frontend's own commits keep its
                // delta, a superset of the tail, below it. Like a memory
                // denial it is a resource refusal, not a fault: release the
                // round (hold nothing while queued), keep the WAL/delta, count
                // it into the stall and retry from scratch after the stall
                // backoff, instead of rerunning every RETRY_DELAY or opening
                // the operation-failure circuit.
                {
                    let mut state = control
                        .state
                        .lock()
                        .unwrap_or_else(|error| error.into_inner());
                    state.phase = Phase::Discarding;
                    state.report.preparing = false;
                    control.notify_all();
                }
                drop(candidate);
                drop(admission);
                reclaim_discarded_objects(&source.store, &task);
                let mut state = control
                    .state
                    .lock()
                    .unwrap_or_else(|error| error.into_inner());
                if state.latest.is_none() {
                    state.latest = Some(source);
                }
                state.phase = Phase::Idle;
                state.task = None;
                state.report.deferred_attempts += 1;
                let now = control.frontend_now();
                let delay = record_delta_limit_refusal(&mut state, refusal, now);
                control.notify_all();
                let (state, _) = control
                    .changed
                    .wait_timeout(state, delay)
                    .unwrap_or_else(|error| error.into_inner());
                drop(state);
                continue;
            }
            if let Some((denial, bytes)) = catch_up_memory_denial(&result) {
                // A prepared candidate refused memory during catch-up keeps
                // nothing either ("hold nothing while queued", #2081): its
                // leases and owner charge could otherwise refuse foreground
                // work indefinitely. Its private prepared generation files
                // are discarded; the WAL/delta stays and the next round
                // re-prepares from scratch.
                {
                    let mut state = control
                        .state
                        .lock()
                        .unwrap_or_else(|error| error.into_inner());
                    state.phase = Phase::Discarding;
                    state.report.preparing = false;
                    control.notify_all();
                }
                drop(candidate);
                drop(admission);
                // Its content-addressed objects are not overwritten by a
                // later preparation: reclaim them now, not at the next
                // publication, or a store that never publishes leaks them.
                reclaim_discarded_objects(&source.store, &task);
                let mut state = control
                    .state
                    .lock()
                    .unwrap_or_else(|error| error.into_inner());
                if state.latest.is_none() {
                    state.latest = Some(source);
                }
                state.phase = Phase::Idle;
                state.task = None;
                state.report.deferred_attempts += 1;
                state.report.preparation_memory_denial = Some(denial);
                let now = control.frontend_now();
                let delay = record_memory_denial(&mut state, bytes, now);
                control.notify_all();
                let (state, _) = control
                    .changed
                    .wait_timeout(state, delay)
                    .unwrap_or_else(|error| error.into_inner());
                drop(state);
                continue;
            }
            if !exhausted && candidate.can_continue_from(&source.store) {
                // All builders and physical publication waves have returned.
                // Retain the private candidate's memory while yielding CPU
                // and the background task slot before waiting for recovery.
                // A parked candidate holds no unused floor, nor pooled
                // catch-up slack (#2163).
                admission.runtime.pause();
                admission.runtime.release_unused_floor();
                candidate.served_charges().reclaim_slack();
                let mut state = control
                    .state
                    .lock()
                    .unwrap_or_else(|error| error.into_inner());
                if !state.stopping && state.suspensions == 0 {
                    state.pending = Some(Pending {
                        candidate,
                        admission,
                    });
                    if state.latest.is_none() {
                        state.latest = Some(source);
                    }
                    state.phase = Phase::Idle;
                    state.task = None;
                    state.report.preparing = false;
                    state.report.deferred_attempts += 1;
                    control.notify_all();
                    let (state, _) = control
                        .changed
                        .wait_timeout(state, RETRY_DELAY)
                        .unwrap_or_else(|error| error.into_inner());
                    drop(state);
                    continue;
                }
                drop(state);
            }
            // The cancelled attempt no longer owns a publication barrier.
            // Wake ordinary writers before database-sized private cleanup;
            // manual maintenance waits for Idle to reuse this generation.
            {
                let mut state = control
                    .state
                    .lock()
                    .unwrap_or_else(|error| error.into_inner());
                state.phase = Phase::Discarding;
                state.report.preparing = false;
                control.notify_all();
            }
            #[cfg(all(test, feature = "background-maintenance", not(target_arch = "wasm32")))]
            let discard_probe = control
                .state
                .lock()
                .unwrap_or_else(|error| error.into_inner())
                .discard_probe
                .take();
            #[cfg(all(test, feature = "background-maintenance", not(target_arch = "wasm32")))]
            if let Some(probe) = discard_probe {
                probe.observe();
            }
            drop(candidate);
            drop(admission);
            let mut state = control
                .state
                .lock()
                .unwrap_or_else(|error| error.into_inner());
            if state.latest.is_none() {
                state.latest = Some(source);
            }
            state.phase = Phase::Idle;
            state.task = None;
            state.report.preparing = false;
            state.report.failed_attempts += 1;
            control.notify_all();
            let (state, _) = control
                .changed
                .wait_timeout(state, RETRY_DELAY)
                .unwrap_or_else(|error| error.into_inner());
            drop(state);
        }
    }
}

/// Unstable diagnostics for benchmarks; no compatibility guarantee.
///
/// Time the calling thread spent at the automatic checkpoint's frontend
/// (#2163): diagnostic counters for attributing a slow commit. Read and
/// reset with [`take_automatic_checkpoint_thread_waits`].
#[doc(hidden)]
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct AutomaticCheckpointThreadWaits {
    /// Calls that acquired the publication barrier (including the capacity
    /// fence) or waited for live-overlay headroom.
    pub barrier_waits: u64,
    /// Time in those calls: waiting for the owner's state lock, the
    /// capacity fence, the publication gate and headroom drains.
    pub barrier: Duration,
    /// The part of `barrier` spent acquiring the owner's state lock on
    /// entry (held by the owner while it publishes or reports).
    pub barrier_lock: Duration,
    /// Adoptions of a published checkpoint this thread performed.
    pub adoptions: u64,
    /// Time adopting them (the frontend swaps to the new store).
    pub adoption: Duration,
}

thread_local! {
    static THREAD_WAITS: std::cell::Cell<AutomaticCheckpointThreadWaits> =
        const { std::cell::Cell::new(AutomaticCheckpointThreadWaits {
            barrier_waits: 0,
            barrier: Duration::ZERO,
            barrier_lock: Duration::ZERO,
            adoptions: 0,
            adoption: Duration::ZERO,
        }) };
}

/// Unstable diagnostics for benchmarks; no compatibility guarantee.
///
/// Returns and resets this thread's [`AutomaticCheckpointThreadWaits`].
#[doc(hidden)]
pub fn take_automatic_checkpoint_thread_waits() -> AutomaticCheckpointThreadWaits {
    THREAD_WAITS.with(|waits| waits.take())
}

#[derive(Clone, Copy)]
enum ThreadWaitKind {
    Barrier,
    BarrierLock,
    Adoption,
}

/// Adds its lifetime to this thread's waits of `kind`.
struct ThreadWaitTimer {
    kind: ThreadWaitKind,
    started: Instant,
}

impl ThreadWaitTimer {
    fn new(kind: ThreadWaitKind) -> Self {
        Self {
            kind,
            started: Instant::now(),
        }
    }
}

impl Drop for ThreadWaitTimer {
    fn drop(&mut self) {
        let elapsed = self.started.elapsed();
        THREAD_WAITS.with(|waits| {
            let mut current = waits.get();
            match self.kind {
                ThreadWaitKind::Barrier => {
                    current.barrier_waits += 1;
                    current.barrier += elapsed;
                }
                ThreadWaitKind::BarrierLock => current.barrier_lock += elapsed,
                ThreadWaitKind::Adoption => {
                    current.adoptions += 1;
                    current.adoption += elapsed;
                }
            }
            waits.set(current);
        });
    }
}

/// [`CAPACITY_WAIT_TOTAL_LIMIT`], or a test's shorter override.
fn capacity_wait_total_limit(state: &State) -> Duration {
    #[cfg(test)]
    if let Some(limit) = state.capacity_wait_total_for_test {
        return limit;
    }
    let _ = state;
    CAPACITY_WAIT_TOTAL_LIMIT
}

fn needs_headroom(state: &State) -> bool {
    headroom_limit(state).is_some()
}

/// The first limit [`needs_headroom`] finds reached.
fn headroom_limit(state: &State) -> Option<AutomaticCheckpointCapacityFence> {
    if let Some(fence) = headroom_demand_fence(state) {
        return Some(fence);
    }
    let debt = state.debt?;
    let reserve = debt
        .max_wal_record_bytes
        .and_then(|bytes| u64::try_from(bytes).ok());
    debt_limit(&debt, |limit| reserve.unwrap_or(limit))
        .or_else(|| live_overlay_limit(debt.relational_live.pairs()))
}

fn preparation_needs_capacity(state: &State) -> bool {
    capacity_fence_limit(state).is_some()
}

/// The first limit [`preparation_needs_capacity`] finds reached: what a
/// capacity fence reports as its cause (#2163).
fn capacity_fence_limit(state: &State) -> Option<AutomaticCheckpointCapacityFence> {
    if let Some(fence) = headroom_demand_fence(state) {
        return Some(fence);
    }
    let debt = state.debt?;
    // Timed backoff applies while the ordinary mutation path has room.
    // Keep a tenth of the configured capacity before its existing defer
    // threshold; near exhaustion, generation progress must free capacity.
    debt_limit(&debt, |limit| limit / 10)
        .or_else(|| live_overlay_limit(debt.relational_live.admission_pairs()))
}

/// The WAL or out-of-core delta limit whose debt is within `reserve` of the
/// defer threshold.
fn debt_limit(
    debt: &CheckpointDebtSnapshot,
    reserve: impl Fn(u64) -> u64,
) -> Option<AutomaticCheckpointCapacityFence> {
    [
        (
            AutomaticCheckpointLimit::WalBytes,
            debt.wal_bytes,
            debt.max_wal_bytes,
        ),
        (
            AutomaticCheckpointLimit::OutOfCoreDeltaBytes,
            debt.delta_bytes,
            debt.max_delta_bytes,
        ),
    ]
    .into_iter()
    .find_map(|(limit, used, max)| {
        let max = max?;
        near_limit(used, max, reserve(max)).then_some(AutomaticCheckpointCapacityFence {
            limit,
            used,
            max,
        })
    })
}

/// Relational live row/index overlays grow by whole commit captures, and only a
/// published checkpoint folds them into a new canonical base. Their cumulative
/// envelope rejects a commit before WAL append, so the frontend keeps the same
/// tenth-of-capacity reserve below the defer threshold as preparation capacity:
/// writers wait for the running drain instead of reaching that hard rejection.
///
/// Both headroom (which fences writers until an idle owner starts its drain)
/// and capacity waits during a running drain use the base-relative capture
/// debt, including the recovery delta: live admission charges it too. A
/// running drain's capture already holds the delta, but the drain can still
/// be abandoned (an explicit checkpoint, backup or compaction suspends the
/// owner), and its retry must capture the delta and every commit made
/// meanwhile in one bounded capture (#2065).
fn live_overlay_limit(pairs: [(u64, Option<u64>); 4]) -> Option<AutomaticCheckpointCapacityFence> {
    [
        AutomaticCheckpointLimit::RelationalRowEntries,
        AutomaticCheckpointLimit::RelationalRowBytes,
        AutomaticCheckpointLimit::RelationalIndexEntries,
        AutomaticCheckpointLimit::RelationalIndexBytes,
    ]
    .into_iter()
    .zip(pairs)
    .find_map(|(limit, (used, max))| {
        let max = max?;
        near_limit(used, max, max / 10).then_some(AutomaticCheckpointCapacityFence {
            limit,
            used,
            max,
        })
    })
}

#[cfg(all(test, feature = "background-maintenance", not(target_arch = "wasm32")))]
fn live_overlay_needs_capacity(pairs: [(u64, Option<u64>); 4]) -> bool {
    live_overlay_limit(pairs).is_some()
}

/// The waiting writer's declared commit does not fit beside what the serving
/// live overlay retains now. Only a drain empties that overlay, so this is
/// checkpoint pressure regardless of the soft ratio. An adopted drain makes
/// it false again; a commit that can never fit is never declared.
fn headroom_demand_short(state: &State) -> bool {
    headroom_demand_fence(state).is_some()
}

fn headroom_demand_fence(state: &State) -> Option<AutomaticCheckpointCapacityFence> {
    let (Some(debt), Some(demand)) = (state.debt, state.headroom_demand) else {
        return None;
    };
    let live = debt.relational_live;
    let [row_entries, row_bytes, index_entries, index_bytes] = live.admission_pairs();
    let (entries, bytes) = match demand.overlay {
        RelationalLiveOverlayKind::Row => (row_entries, row_bytes),
        RelationalLiveOverlayKind::Index => (index_entries, index_bytes),
    };
    let exceeds = |(retained, limit): (u64, Option<u64>), commit: usize| {
        let used = retained.saturating_add(u64::try_from(commit).unwrap_or(u64::MAX));
        limit
            .filter(|limit| used > *limit)
            .map(|max| AutomaticCheckpointCapacityFence {
                limit: AutomaticCheckpointLimit::HeadroomDemand,
                used,
                max,
            })
    };
    exceeds(entries, demand.commit_entries).or_else(|| exceeds(bytes, demand.commit_bytes))
}

fn near_limit(bytes: u64, limit: u64, reserve: u64) -> bool {
    let defer = (u128::from(limit)
        * u128::from(hawdb_storage::pressure::STORAGE_PRESSURE_DEFER_RATIO_PER_MILLION)
        / 1_000_000) as u64;
    bytes >= defer.saturating_sub(reserve)
}

fn pressure_pending(state: &State) -> bool {
    state.latest.is_some()
        && state.debt.is_some_and(|debt| {
            !debt.read_only
                && debt.commit_epoch > debt.checkpoint_commit_epoch
                && (soft_pressure(debt) || headroom_demand_short(state))
        })
}

fn soft_pressure(debt: CheckpointDebtSnapshot) -> bool {
    // Live-overlay occupancy schedules a drain at the shared soft ratio. A
    // published checkpoint empties the serving overlay, so the next trigger
    // needs another soft-ratio worth of commits (hysteresis by construction).
    [
        (debt.wal_bytes, debt.max_wal_bytes),
        (debt.delta_bytes, debt.max_delta_bytes),
    ]
    .into_iter()
    .chain(debt.relational_live.pairs())
    .any(|(bytes, limit)| {
        limit.is_some_and(|limit| {
            u128::from(bytes) * 1_000_000
                >= u128::from(limit)
                    * u128::from(hawdb_storage::pressure::STORAGE_PRESSURE_SOFT_RATIO_PER_MILLION)
        })
    })
}

/// Whether a checkpoint should build the persistent projection now rather
/// than wait for the age trigger: the frontend's last submit had
/// uncheckpointed commits (a new index is one) and graph property indexes the
/// projection does not serve, and the owner has not already checkpointed for
/// this exact set (#2019).
fn projection_build_due(state: &State) -> bool {
    !state.unserved_graph_indexes.is_empty()
        && state.projection_build_attempted.as_ref() != Some(&state.unserved_graph_indexes)
        && state
            .debt
            .is_some_and(|debt| !debt.read_only && debt.commit_epoch > debt.checkpoint_commit_epoch)
}

/// Whether a checkpoint should settle a pending relational schema checkpoint
/// now rather than leave it to the first commit that writes a row to the
/// changed table, which would otherwise run it synchronously (#2063). One
/// attempt per checkpoint base: a refused attempt does not spin (#1593).
fn schema_checkpoint_due(state: &State) -> bool {
    state.schema_checkpoint_pending
        && state.latest.is_some()
        && state.debt.is_some_and(|debt| {
            !debt.read_only
                && debt.commit_epoch > debt.checkpoint_commit_epoch
                && state.schema_checkpoint_attempted != Some(debt.checkpoint_commit_epoch)
        })
}

fn due(source: &Source, max_age: Duration) -> bool {
    source.store.checkpoint_debt_snapshot().is_some_and(|debt| {
        !debt.read_only
            && debt.commit_epoch > debt.checkpoint_commit_epoch
            && (soft_pressure(debt) || u128::from(debt.wal_age_millis) >= max_age.as_millis())
    })
}

fn next_work_delay(state: &State, max_age: Duration, now: Instant) -> Option<Duration> {
    if state.phase != Phase::Idle
        || state.suspensions != 0
        || state.sync_group_active
        || state.report.operation_retry_exhausted
    {
        return None;
    }
    // A memory backoff defers every trigger, including pending candidates,
    // projection builds and schema settlement, until it expires. A fenced
    // pressure writer notifies the owner, which then checks again.
    let backoff = state
        .memory_stall
        .retry_at
        .map(|at| at.saturating_duration_since(now))
        .filter(|delay| !delay.is_zero());
    let due = (|| {
        let debt = state.latest.as_ref()?.store.checkpoint_debt_snapshot()?;
        if debt.read_only || debt.commit_epoch <= debt.checkpoint_commit_epoch {
            return None;
        }
        Some(max_age.saturating_sub(Duration::from_millis(debt.wal_age_millis)))
    })();
    match (backoff, due) {
        (Some(backoff), due) => Some(due.map_or(backoff, |due| due.max(backoff))),
        (None, due) => due,
    }
}

type PreparationResult = Result<Option<(Box<CheckpointCandidate>, Admission)>>;

fn scheduled_prepare(
    executor: &Scheduler,
    key: TaskKey,
    source: Source,
    report: PreparationReport,
    qos: &LocalQosScheduler,
    governor: &RuntimeGovernor,
    task: &RuntimeTaskContext,
) -> (Source, PreparationReport, PreparationResult) {
    let work = Arc::new(Mutex::new(Some((source, report))));
    let submitted_work = Arc::clone(&work);
    let submitted_qos = qos.clone();
    let submitted_governor = governor.clone();
    let submitted_task = task.clone();
    let (sender, receiver) = std::sync::mpsc::sync_channel(1);
    let submission = executor.spawn_background(key, Priority::Normal, move || {
        let Some((mut source, mut report)) = submitted_work
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .take()
        else {
            return;
        };
        let result = prepare(
            &mut source,
            &submitted_qos,
            &submitted_governor,
            &submitted_task,
            &mut report,
        );
        let _ = sender.send((source, report, result));
    });
    if let Err(error) = submission {
        let (source, report) = work
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .take()
            .expect("refused work remains with its owner");
        return (
            source,
            report,
            Err(HawDBError::from_storage_error_with_context(
                error,
                "checkpoint scheduler refused preparation",
            )),
        );
    }
    loop {
        match receiver.recv_timeout(SCHEDULED_PREPARATION_POLL) {
            Ok((source, mut report, result)) => {
                if report.discard_cleanup_pending {
                    // Urgent refusal cleanup runs on the owner, never as an
                    // unbounded suffix of the preparation pool dispatch.
                    reclaim_discarded_objects(&source.store, task);
                    report.discard_cleanup_pending = false;
                }
                return (source, report, result);
            }
            Err(std::sync::mpsc::RecvTimeoutError::Disconnected) => {
                panic!("checkpoint scheduler lost its preparation task")
            }
            Err(std::sync::mpsc::RecvTimeoutError::Timeout) => {}
        }
        if let Err(reason) = task.checkpoint()
            && let Some((source, report)) = work
                .lock()
                .unwrap_or_else(|error| error.into_inner())
                .take()
        {
            // The queued closure sees the empty slot and never touches the
            // captured source after shutdown or manual suspension returns.
            return (source, report, Err(HawDBError::RuntimeTaskStopped(reason)));
        }
    }
}

fn prepare(
    source: &mut Source,
    scheduler: &LocalQosScheduler,
    governor: &RuntimeGovernor,
    task: &RuntimeTaskContext,
    report: &mut PreparationReport,
) -> PreparationResult {
    report.admission_denial = None;
    report.memory_denial = None;
    report.operation_failed = false;
    task.checkpoint().map_err(HawDBError::RuntimeTaskStopped)?;
    if !scheduler.policy().background_enabled {
        // Disabled background work is configuration, not transient load.
        return Err(HawDBError::CapabilityUnavailable {
            capability: hawdb_core::RuntimeCapability::BackgroundMaintenance,
        });
    }
    let resuming = source.preparing.is_some();
    let refusal = if resuming {
        source.store.checkpoint_resume_disk_capacity_refusal()
    } else {
        source.store.checkpoint_disk_capacity_refusal()
    };
    if let Some(error) = refusal {
        report.operation_failed = true;
        release_denied_preparation(source, report);
        return Err(error);
    }
    if resuming {
        report.planning_cache_hits += 1;
        return continue_preparation(source, scheduler, task, report);
    }
    if let Some(denial) = checkpoint_floor_denial(governor, report.floor) {
        // A round needs the floor up front; below capacity no round can
        // ever fit, so refuse before any planning work (#2081).
        report.admission_denial = Some(denial);
        return Err(denial.into());
    }
    let identity = source.store.checkpoint_source_identity();
    let cached = source
        .planned_memory
        .filter(|(planned_identity, _)| identity == Some(*planned_identity));
    let memory = if let Some((_, bytes)) = cached {
        // Only the completed scalar estimate survives denial. Admission must
        // still use current capacity, pressure and competing resource owners.
        report.planning_cache_hits += 1;
        bytes
    } else {
        // Planning borrows the captured source and keeps only scalar totals.
        // Its traversal is admitted in bounded units. The estimate limits
        // live allocation ownership; it is not an upfront reservation.
        let planning = governor
            .admit_waiting_beside(
                RuntimeWorkRequest::background_maintenance(PLANNING_MEMORY_BYTES)
                    .with_label(AUTOMATIC_CHECKPOINT_LABEL),
                task,
                checkpoint_admission_until(),
            )
            .map_err(|error| queued_admission_error(error, report))?;
        let work = report.track_progress(
            hawdb_storage::background::CheckpointWorkContext::new(
                report.attributed(planning.bind_task_context(task.clone())),
            )
            .with_scheduler(scheduler.clone()),
        );
        report.planning_scans += 1;
        let bytes = preparation_result(
            work.classify(|work| {
                source
                    .store
                    .checkpoint_candidate_admission_bytes_with_work_context(work)
            }),
            report,
        )?;
        source.planned_memory = identity.map(|identity| (identity, bytes));
        bytes
    };
    // The owner charge and the rest of the floor are admitted up front, so
    // other work cannot crowd out the round's fixed working memory once it
    // starts (#2081). Charges beyond the floor are admitted incrementally.
    let runtime = governor
        .admit_incremental_maintenance_with_floor_queued(
            RuntimeWorkRequest::background_maintenance(OWNER_MEMORY_BYTES)
                .with_io_wave_slots(1)
                .with_label(AUTOMATIC_CHECKPOINT_LABEL),
            report.floor.saturating_sub(OWNER_MEMORY_BYTES),
            memory,
            task.clone(),
            checkpoint_admission_until(),
        )
        .map_err(|error| queued_admission_error(error, report))?;
    let Some(mut frame) = source.store.begin_checkpoint_preparation(&source.catalog)? else {
        return Ok(None);
    };
    if let Some(slot) = &report.staged_candidate_dir {
        frame.attach_staging_slot(Arc::clone(slot));
    }
    source.preparing = Some(Preparing {
        frame: Box::new(frame),
        admission: Admission { runtime },
    });
    continue_preparation(source, scheduler, task, report)
}

fn continue_preparation(
    source: &mut Source,
    scheduler: &LocalQosScheduler,
    task: &RuntimeTaskContext,
    report: &mut PreparationReport,
) -> PreparationResult {
    let preparing = source
        .preparing
        .as_mut()
        .expect("source owns its preparation");
    if let Err(error) = preparing
        .admission
        .runtime
        .resume_queued(task.clone(), checkpoint_admission_until())
    {
        let error = queued_admission_error(error, report);
        release_denied_preparation(source, report);
        return Err(error);
    }
    let work = report.track_progress(
        CheckpointWorkContext::new(
            report.attributed(
                preparing
                    .admission
                    .runtime
                    .task_context()
                    .expect("preparation execution is admitted")
                    .clone(),
            ),
        )
        .with_scheduler(scheduler.clone()),
    );
    let result = preparation_result(
        work.classify(|work| preparing.frame.prepare_candidate_with_work_context(work)),
        report,
    );
    match result {
        Ok(Some(candidate)) => {
            let preparing = source.preparing.take().expect("completed preparation");
            Ok(Some((Box::new(candidate), preparing.admission)))
        }
        other => {
            preparing.admission.runtime.pause();
            release_denied_preparation(source, report);
            other.map(|_| None)
        }
    }
}

/// Failed preparation cleanup is urgent: do not queue it behind background
/// GC, or retain a worker after releasing the refused preparation admission.
/// Drive the same typed cursor directly, releasing the publication barrier at
/// cooperative boundaries so suspension/urgent publication can proceed.
fn reclaim_discarded_objects(store: &GraphStore, task: &RuntimeTaskContext) {
    use hawdb_storage::branch_reclamation::ReclamationStep;
    let Ok(mut context) = store.checkpoint_reclamation_context() else {
        return;
    };
    let work = CheckpointWorkContext::new(task.clone());
    let quantum = SchedulerConfig::default().quantum;
    loop {
        let started = Instant::now();
        let result =
            context.reclaim_discarded_objects_step(&work, &|| started.elapsed() >= quantum);
        drop(context.take_retired_working_state());
        match result {
            Ok(ReclamationStep::Yield) => {}
            Ok(ReclamationStep::Complete(())) | Err(_) => return,
        }
    }
}

/// Maps a queued owner admission failure: a refusal once the wait ended
/// keeps the existing denial accounting; a stop (owner stop or suspension)
/// is reported as such.
fn queued_admission_error(
    error: RuntimeAdmissionWaitError,
    report: &mut PreparationReport,
) -> HawDBError {
    match error {
        RuntimeAdmissionWaitError::Refused { error, .. } => {
            report.admission_denial = Some(error);
            HawDBError::from(error)
        }
        RuntimeAdmissionWaitError::Stopped(reason) => HawDBError::RuntimeTaskStopped(reason),
    }
}

/// A memory-refused round releases all of its working memory before the
/// owner defers: the paused frame, its retained-memory leases and the fixed
/// owner charge. Retrying a frame that keeps its memory can hold the governor
/// indefinitely and refuse foreground work (#2081). The WAL/delta and the
/// scalar planning estimate remain, so the next round re-prepares from
/// scratch. Other deferrals (execution slots, cancellation) keep the frame.
fn release_denied_preparation(source: &mut Source, report: &mut PreparationReport) {
    if (report.memory_denied() || report.operation_failed)
        && let Some(preparing) = source.preparing.take()
    {
        drop(preparing);
        // The owning thread completes urgent physical cleanup after this
        // preparation dispatch returns; it is not another long pool closure.
        report.discard_cleanup_pending = true;
    }
}

fn preparation_result<T>(
    result: std::result::Result<T, CheckpointOperationError<HawDBError>>,
    report: &mut PreparationReport,
) -> Result<T> {
    result.map_err(|error| match error {
        CheckpointOperationError::Work(error) => {
            if let CheckpointWorkError::Memory(RuntimeMemoryError::AdmissionDenied {
                requested_bytes,
                available_bytes,
                retryable,
            }) = &error
            {
                report.admission_denial = Some(RuntimeAdmissionError {
                    code: RuntimeAdmissionCode::MemorySaturated,
                    requested: *requested_bytes,
                    available: *available_bytes,
                    retryable: *retryable,
                });
            }
            if let CheckpointWorkError::Memory(reason) = &error {
                report.memory_denial = Some(*reason);
            }
            HawDBError::from_storage_error(error)
        }
        CheckpointOperationError::Operation(error) => {
            report.operation_failed = true;
            error
        }
    })
}

/// The memory refusal, and its requested bytes, that ended a catch-up.
fn catch_up_memory_denial(
    result: &std::result::Result<(), CheckpointOperationError<HawDBError>>,
) -> Option<(RuntimeMemoryError, Option<u64>)> {
    let Err(CheckpointOperationError::Work(CheckpointWorkError::Memory(denial))) = result else {
        return None;
    };
    match *denial {
        RuntimeMemoryError::AdmissionDenied {
            requested_bytes, ..
        }
        | RuntimeMemoryError::ReservationExceeded {
            requested_bytes, ..
        } => Some((*denial, Some(requested_bytes))),
        RuntimeMemoryError::Pressure => Some((*denial, None)),
        _ => None,
    }
}

fn record_operation_failure(state: &mut State, error: &HawDBError, now: Instant) {
    state.report.operation_failures += 1;
    state.report.last_operation_error = Some(error.to_string());
    state.report.last_operation_error_code = Some(error.code());
    state.operation_failures_in_generation =
        state.operation_failures_in_generation.saturating_add(1);
    let exhausted = state.operation_failures_in_generation >= MAX_OPERATION_FAILURES;
    if exhausted && !state.report.operation_retry_exhausted {
        // Each stop in one WAL generation doubles the wait before a writer
        // may re-arm it; a completed checkpoint resets the schedule.
        let delay = state.operation_rearm_delay.max(OPERATION_REARM_BASE_DELAY);
        state.operation_rearm_at = Some(now + delay);
        state.operation_rearm_delay = delay.saturating_mul(2).min(OPERATION_REARM_MAX_DELAY);
    }
    state.report.operation_retry_exhausted = exhausted;
}

/// The floor each round admits up front: [`CHECKPOINT_WORKING_MEMORY_FLOOR_BYTES`].
fn checkpoint_floor(state: &State) -> u64 {
    #[cfg(test)]
    if let Some(floor) = state.floor_for_test {
        return floor;
    }
    let _ = state;
    CHECKPOINT_WORKING_MEMORY_FLOOR_BYTES
}

/// The non-retryable denial of every round on `governor`: its memory
/// capacity is below the `floor` that a round admits up front (#2081).
fn checkpoint_floor_denial(
    governor: &RuntimeGovernor,
    floor: u64,
) -> Option<RuntimeAdmissionError> {
    // Capacity, not the availability-derived dynamic budget: the refusal
    // describes the configuration, which a busy host must not flip.
    let capacity = governor.snapshot().limits.memory_capacity_bytes;
    (capacity < floor).then_some(RuntimeAdmissionError {
        code: RuntimeAdmissionCode::MemorySaturated,
        requested: floor,
        available: capacity,
        retryable: false,
    })
}

/// Records one memory-refused preparation round and returns its retry delay.
fn record_memory_denial(state: &mut State, bytes: Option<u64>, now: Instant) -> Duration {
    let stall = &mut state.memory_stall;
    stall.denials = stall.denials.saturating_add(1);
    if bytes.is_some() {
        stall.last_denial_bytes = bytes;
    }
    advance_stall(state, now)
}

/// The refusal of a round whose caught-up resident delta would exceed
/// `max_out_of_core_delta_bytes`, at catch-up replay or at publication.
fn delta_limit_refusal(
    result: &std::result::Result<(), CheckpointOperationError<HawDBError>>,
) -> Option<&HawDBError> {
    match result {
        Err(CheckpointOperationError::Operation(
            error @ HawDBError::OutOfCoreDeltaLimitExceeded { .. },
        )) => Some(error),
        _ => None,
    }
}

/// Records one round refused over the delta limit and returns its retry
/// delay, the memory-denial backoff (#2124).
fn record_delta_limit_refusal(state: &mut State, error: &HawDBError, now: Instant) -> Duration {
    state.report.last_operation_error = Some(error.to_string());
    state.report.last_operation_error_code = Some(error.code());
    if let HawDBError::OutOfCoreDeltaLimitExceeded { limit, .. } = error {
        state.report.last_delta_limit_refusal = Some((**limit).clone());
    }
    let stall = &mut state.memory_stall;
    stall.delta_limit_refusals = stall.delta_limit_refusals.saturating_add(1);
    advance_stall(state, now)
}

/// Advances the shared stall clock and backoff after one refused round.
fn advance_stall(state: &mut State, now: Instant) -> Duration {
    let stall = &mut state.memory_stall;
    stall.retry_streak = stall.retry_streak.saturating_add(1);
    let first = *stall.first_denied_at.get_or_insert(now);
    if stall.denied_checkpoint_epoch.is_none() {
        stall.denied_checkpoint_epoch = state.debt.map(|debt| debt.checkpoint_commit_epoch);
    }
    if stall.stalled_since.is_none()
        && (stall.denials.saturating_add(stall.delta_limit_refusals) >= MEMORY_STALL_DENIALS
            || now.saturating_duration_since(first) >= MEMORY_STALL_AFTER)
    {
        stall.stalled_since = Some(SystemTime::now());
    }
    let delay = memory_retry_delay(stall.retry_streak);
    stall.retry_at = Some(now + delay);
    delay
}

/// A completed checkpoint ends the stall and its backoff.
fn clear_memory_stall(state: &mut State) {
    let stall = &mut state.memory_stall;
    stall.denials = 0;
    stall.delta_limit_refusals = 0;
    stall.first_denied_at = None;
    stall.stalled_since = None;
    stall.retry_streak = 0;
    stall.retry_at = None;
    stall.denied_checkpoint_epoch = None;
}

fn memory_retry_pending(state: &State, now: Instant) -> bool {
    state.memory_stall.retry_at.is_some_and(|at| at > now)
}

/// Grants an exhausted circuit exactly one more attempt. Only a writer that
/// needs checkpoint headroom calls this, after the backoff has expired, so a
/// persistent fault costs at most one attempt per backoff while writers wait,
/// and none while the database is idle.
fn rearm_operation_retry(state: &mut State) {
    state.operation_failures_in_generation = MAX_OPERATION_FAILURES - 1;
    state.report.operation_retry_exhausted = false;
    state.report.operation_retry_rearms += 1;
}

#[derive(Clone, Copy)]
enum RetirementScope {
    Background,
    // Explicit synchronous maintenance already has a host-owned admission
    // boundary and must remain usable when background work is unavailable.
    CallerRequested,
}

fn reclaim_retired_generations(
    retired: &mut Retired,
    pins: &Mutex<ReaderPins>,
    task: &RuntimeTaskContext,
) -> Result<()> {
    let pinned = pins
        .lock()
        .unwrap_or_else(|error| error.into_inner())
        .pinned_physical_generations();
    let work = hawdb_storage::background::CheckpointWorkContext::new(
        retired
            .admission
            .runtime
            .task_context()
            .cloned()
            .unwrap_or_else(|| task.clone()),
    );
    retired
        .candidate
        .reclaim_published_generations_with_context_and_work(&mut retired.selected, &pinned, &work)
}

fn release_retired_state(retired: Retired) {
    let Retired {
        old,
        selected,
        candidate,
        admission,
    } = retired;
    drop(old);
    drop(candidate);
    drop(selected);
    drop(admission);
}

#[cfg(all(test, feature = "background-maintenance", not(target_arch = "wasm32")))]
mod tests {
    mod branch_wal_reclamation;
    mod coalesced_capture;
    // Lowers a candidate's delta limit through a `hawdb-storage/test-support` hook.
    #[cfg(feature = "test-support")]
    mod delta_limit_refusal;
    mod discard;
    mod execution_progress;
    mod explicit_admission;
    mod handoff_execution;
    mod idle_handoff;
    mod memory_denial_release;
    mod memory_progress;
    mod object_reclamation;
    mod operation_retry;
    mod planning_recovery;
    mod planning_retry;
    mod preparation_resume;
    mod progress;
    mod publication_io;
    mod qos_units;
    mod read_access;
    mod read_gate;
    mod read_handoff;
    mod reclamation_scheduler;
    mod relational_live_overlay;
    mod relational_schema_pending;
    mod retirement_io;
    mod schema_checkpoint_settle;
    mod tail_release;
    mod tail_residency;
    mod working_memory_floor;

    use super::*;
    use crate::Database;
    use std::path::PathBuf;
    use std::time::Instant;

    struct Fixture(PathBuf);

    impl Fixture {
        fn new() -> Self {
            let root = std::env::temp_dir().join(format!(
                "hawdb-automatic-checkpoint-{}",
                hawdb_core::generate_uuidv7().unwrap()
            ));
            std::fs::create_dir(&root).unwrap();
            Self(root)
        }
    }

    impl Drop for Fixture {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }

    fn libtest_thread_argument() -> Option<std::ffi::OsString> {
        let mut arguments = std::env::args_os();
        while let Some(argument) = arguments.next() {
            if argument == "--test-threads" {
                return arguments.next();
            }
            if let Some(value) = argument
                .to_str()
                .and_then(|argument| argument.strip_prefix("--test-threads="))
            {
                return Some(value.into());
            }
        }
        None
    }

    fn wait_diagnostics(
        control: &Control,
        state: Option<&State>,
        started: Instant,
        initial_progress: u64,
    ) -> String {
        // Preparation statistics reach the public report after the attempt;
        // this counter also observes work inside an unfinished attempt.
        format!(
            "elapsed={:?}, phase={:?}, attempts_started={:?}, suspensions={:?}, \
             stopping={:?}, work_progress={initial_progress}->{}, failed={}, \
             handoff_ready={}, publication_requested={}, wake_epoch={}, \
             resources={:?}, libtest_threads_env={:?}, libtest_threads_argument={:?}",
            started.elapsed(),
            state.map(|state| state.phase),
            state.map(|state| state.attempts_started),
            state.map(|state| state.suspensions),
            state.map(|state| state.stopping),
            control.work_progress.load(Ordering::Relaxed),
            control.failed.load(Ordering::Acquire),
            control.handoff_ready.load(Ordering::Acquire),
            control.publication_requested.load(Ordering::Acquire),
            control.handoff_wake_epoch.load(Ordering::Acquire),
            hawdb_qos::RuntimeResourceSnapshot::detect(),
            std::env::var_os("RUST_TEST_THREADS"),
            libtest_thread_argument(),
        )
    }

    fn wait_for(db: &Database, predicate: impl Fn(AutomaticCheckpointReport) -> bool) {
        let control = db.runtime.checkpoint_control_for_test();
        let initial_progress = control.work_progress.load(Ordering::Relaxed);
        let started = Instant::now();
        let deadline = started + Duration::from_secs(15);
        loop {
            let report = db
                .automatic_checkpoint_report()
                .unwrap()
                .expect("persistent owner");
            if predicate(report.clone()) {
                return;
            }
            assert!(
                Instant::now() < deadline,
                "checkpoint owner did not progress: {report:?}; {}",
                {
                    // Release the diagnostic borrow before the assertion panics.
                    let state = control.state.try_lock().ok();
                    wait_diagnostics(&control, state.as_deref(), started, initial_progress)
                }
            );
            std::thread::sleep(Duration::from_millis(5));
        }
    }

    fn retirement_governor() -> RuntimeGovernor {
        let governor = RuntimeGovernor::new(
            hawdb_qos::RuntimeGovernorConfig {
                cpu_slot_limit: Some(std::num::NonZeroUsize::MIN),
                background_task_limit: Some(std::num::NonZeroUsize::MIN),
                memory_budget_bytes: Some(200 * 1024 * 1024),
                ..hawdb_qos::RuntimeGovernorConfig::shared_host()
            },
            hawdb_qos::RuntimeResourceSnapshot::from_parts(
                hawdb_qos::RuntimeResourceBudget::from_limits(
                    std::num::NonZeroUsize::MIN,
                    None,
                    None,
                ),
                hawdb_qos::RuntimeMemorySnapshot::from_limits(
                    Some(1 << 30),
                    Some(1 << 30),
                    None,
                    None,
                    None,
                ),
            ),
            hawdb_qos::IoConcurrencyBudget::new(2, 1),
        );
        governor.pin_resources();
        governor
    }

    fn governor(bytes: u64) -> RuntimeGovernor {
        let governor = RuntimeGovernor::detect(
            hawdb_qos::RuntimeGovernorConfig {
                memory_budget_bytes: Some(bytes),
                ..hawdb_qos::RuntimeGovernorConfig::shared_host()
            },
            hawdb_qos::IoConcurrencyBudget::new(4, 2),
        );
        governor.pin_resources();
        governor
    }

    #[test]
    fn superseded_source_remains_owned_until_publication_guard_is_released() {
        let fixture = Fixture::new();
        let mut catalog = Catalog::default();
        let mut store = GraphStore::open(&fixture.0, &mut catalog).unwrap();
        for id in 0..32 {
            store
                .create_node(
                    &mut catalog,
                    "Memory",
                    std::collections::BTreeMap::from([("id".into(), crate::Value::Int(id))]),
                )
                .unwrap();
        }
        let control = Control::default();
        let mut state = control.lock().unwrap();
        state.enabled = true;
        assert!(control.submit(&mut state, &store, &catalog).is_none());
        let old_identity = store.checkpoint_source_identity();
        let retired_count = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        state.latest.as_mut().unwrap().retirement_probe =
            Some(SourceRetirementProbe(retired_count.clone()));
        store
            .create_node(&mut catalog, "Memory", std::collections::BTreeMap::new())
            .unwrap();
        let retired = control.submit(&mut state, &store, &catalog).unwrap();
        assert_eq!(retired_count.load(Ordering::SeqCst), 0);
        assert_eq!(retired.store.checkpoint_source_identity(), old_identity);
        assert_eq!(retired.store.scan_nodes(None).count(), 32);
        assert_eq!(
            state
                .latest
                .as_ref()
                .unwrap()
                .store
                .checkpoint_source_identity(),
            store.checkpoint_source_identity()
        );
        drop(state);
        drop(retired);
        assert_eq!(retired_count.load(Ordering::SeqCst), 1);
    }

    #[test]
    fn sealed_prefixes_keep_writes_admitted_and_release_io_before_group_drain() {
        let fixture = Fixture::new();
        let mut catalog = Catalog::default();
        let mut store = GraphStore::open(&fixture.0, &mut catalog).unwrap();
        let properties =
            |id| std::collections::BTreeMap::from([("id".into(), crate::Value::Int(id))]);
        store
            .create_node(&mut catalog, "Memory", properties(1))
            .unwrap();
        let control = Arc::new(Control::default());
        let (sealed_tx, sealed_rx) = std::sync::mpsc::channel();
        let (resume_tx, resume_rx) = std::sync::mpsc::channel();
        control.lock().unwrap().prefix_seal_probe = Some(Arc::new(PrefixSealProbe {
            sealed: sealed_tx,
            resume: Mutex::new(resume_rx),
        }));
        let config = DatabaseConfig {
            automatic_checkpoint_max_age: Duration::from_millis(20),
            ..DatabaseConfig::default()
        };
        let governor = RuntimeGovernor::detect(
            hawdb_qos::RuntimeGovernorConfig {
                memory_budget_bytes: Some(512 * 1024 * 1024),
                ..hawdb_qos::RuntimeGovernorConfig::shared_host()
            },
            hawdb_qos::IoConcurrencyBudget::new(1, 1),
        );
        governor.pin_resources();
        let mut owner = Owner::start(
            Arc::clone(&control),
            &store,
            &catalog,
            Arc::new(Mutex::new(ReaderPins::default())),
            &config,
            LocalQosScheduler::new(hawdb_qos::LocalQosPolicy::default()),
            Some(governor.clone()),
        )
        .unwrap()
        .unwrap();
        assert_eq!(sealed_rx.recv_timeout(Duration::from_secs(15)).unwrap(), 1);
        let base = fixture.0.join("checkpoint.1.hawdb");
        let base_bytes = std::fs::read(&base).unwrap();
        {
            let mut state = control.lock_frontend().unwrap();
            assert_eq!(state.phase, Phase::Preparing);
            assert!(store.begin_wal_sync_group().unwrap());
            store
                .create_node(&mut catalog, "Memory", properties(2))
                .unwrap();
            let retired = control.submit(&mut state, &store, &catalog);
            assert!(state.sync_group_active);
            drop(state);
            drop(retired);
        }
        resume_tx.send(()).unwrap();
        let deadline = Instant::now() + Duration::from_secs(15);
        loop {
            let state = control.lock().unwrap();
            if state.phase == Phase::Draining && state.sync_group_active {
                assert_eq!(governor.snapshot().active_background_io_slots, 0);
                break;
            }
            drop(state);
            assert!(
                Instant::now() < deadline,
                "worker did not drain the actual sync group"
            );
            std::thread::sleep(Duration::from_millis(5));
        }
        {
            let _foreground_io = governor
                .try_admit(RuntimeWorkRequest::io(
                    hawdb_qos::RuntimeWorkPriority::Foreground,
                    1,
                    0,
                ))
                .unwrap();
            let mut state = control.lock_frontend().unwrap();
            store.finish_wal_sync_group().unwrap();
            let retired = control.submit(&mut state, &store, &catalog);
            drop(state);
            drop(retired);
        }
        assert_eq!(sealed_rx.recv_timeout(Duration::from_secs(15)).unwrap(), 2);
        {
            let mut state = control.lock_frontend().unwrap();
            assert_eq!(state.phase, Phase::Preparing);
            store
                .create_node(&mut catalog, "Memory", properties(3))
                .unwrap();
            let retired = control.submit(&mut state, &store, &catalog);
            drop(state);
            drop(retired);
        }
        resume_tx.send(()).unwrap();
        assert_eq!(sealed_rx.recv_timeout(Duration::from_secs(15)).unwrap(), 3);
        assert_eq!(std::fs::read(&base).unwrap(), base_bytes);
        control.lock().unwrap().prefix_seal_probe = None;
        resume_tx.send(()).unwrap();
        let deadline = Instant::now() + Duration::from_secs(15);
        loop {
            let state = control.lock().unwrap();
            if state.selected.is_some() {
                assert_eq!(state.report.completed_checkpoints, 1);
                break;
            }
            drop(state);
            assert!(
                Instant::now() < deadline,
                "worker did not select the sealed prefix"
            );
            std::thread::sleep(Duration::from_millis(5));
        }
        let mut state = control.lock_frontend().unwrap();
        control.adopt(&mut state, &mut store).unwrap();
        assert_eq!(store.commit_epoch(), 3);
        assert_eq!(store.node_count_for_label(None), 3);
        let retired = control.submit(&mut state, &store, &catalog);
        drop(state);
        drop(retired);
        owner.stop();
        assert_eq!(governor.snapshot().active_background_tasks, 0);
        assert_eq!(governor.snapshot().active_background_io_slots, 0);
        assert_eq!(governor.snapshot().active_cpu_slots, 0);
        // Adoption released the decoded tail's charge: the adopted store
        // serves those values as resident delta, which the delta limit
        // bounds, not the governor (#2124).
        assert_eq!(governor.snapshot().admitted_memory_bytes, 0);
        assert_eq!(store.commit_epoch(), 3);
        assert_eq!(store.node_count_for_label(None), 3);
        drop(owner);
        drop(control);
        drop(store);
        assert_eq!(governor.snapshot().admitted_memory_bytes, 0);
        let recovered = GraphStore::open(&fixture.0, &mut catalog).unwrap();
        assert_eq!(recovered.commit_epoch(), 3);
        for id in 0..3 {
            assert_eq!(
                recovered
                    .node_owned(hawdb_storage::NodeId(id))
                    .unwrap()
                    .unwrap()
                    .properties
                    .get("id"),
                Some(&crate::Value::Int(id as i64 + 1))
            );
        }
    }

    #[test]
    fn shutdown_releases_selected_checkpoint_before_control_drop() {
        assert_shutdown_releases_owned_sources(true);
    }

    #[test]
    fn shutdown_releases_parked_source_before_control_drop() {
        assert_shutdown_releases_owned_sources(false);
    }

    fn assert_shutdown_releases_owned_sources(select: bool) {
        let fixture = Fixture::new();
        let mut catalog = Catalog::default();
        let mut store = GraphStore::open(&fixture.0, &mut catalog).unwrap();
        store
            .create_node(
                &mut catalog,
                "Memory",
                std::collections::BTreeMap::from([("id".into(), crate::Value::Int(41))]),
            )
            .unwrap();
        let control = Arc::new(Control::default());
        let governor = governor(if select { 512 * 1024 * 1024 } else { 1 });
        let config = DatabaseConfig {
            automatic_checkpoint_max_age: Duration::from_millis(20),
            ..DatabaseConfig::default()
        };
        let mut owner = Owner::start(
            Arc::clone(&control),
            &store,
            &catalog,
            Arc::new(Mutex::new(ReaderPins::default())),
            &config,
            LocalQosScheduler::new(hawdb_qos::LocalQosPolicy::default()),
            Some(governor.clone()),
        )
        .unwrap()
        .unwrap();
        let deadline = Instant::now() + Duration::from_secs(15);
        loop {
            let state = control.lock().unwrap();
            if if select {
                state.selected.is_some()
            } else {
                state.report.deferred_attempts > 0
            } {
                if select {
                    assert_eq!(state.report.completed_checkpoints, 1);
                    assert!(governor.snapshot().admitted_memory_bytes > 0);
                } else {
                    assert!(state.latest.is_some());
                }
                break;
            }
            drop(state);
            assert!(
                Instant::now() < deadline,
                "owner did not reach the shutdown boundary"
            );
            std::thread::sleep(Duration::from_millis(5));
        }
        owner.stop();
        assert_eq!(governor.snapshot().active_background_tasks, 0);
        assert_eq!(governor.snapshot().active_background_io_slots, 0);
        assert_eq!(governor.snapshot().admitted_memory_bytes, 0);
        let state = control.lock().unwrap();
        assert!(state.latest.is_none());
        assert!(state.selected.is_none());
        assert!(state.retired.is_none());
        assert!(state.task.is_none());
        drop(state);
        if select {
            // The discarded handoff already selected disk authority. An old
            // frontend must never be allowed to append to its previous WAL.
            assert!(control.ensure_healthy().is_err());
        }
        drop(store);
        // Keeping the observer/control alive must not retain the open lock or
        // require writable recovery before a read-only open can see the data.
        let readonly = GraphStore::open_read_only_with_durability(
            &fixture.0,
            &mut catalog,
            crate::DurabilityPolicy::default(),
            hawdb_storage::config::RecoveryMode::Strict,
        )
        .unwrap();
        assert_eq!(readonly.commit_epoch(), 1);
        assert_eq!(readonly.node_count_for_label(None), 1);
        assert_eq!(
            readonly
                .node_owned(hawdb_storage::NodeId(0))
                .unwrap()
                .unwrap()
                .properties
                .get("id"),
            Some(&crate::Value::Int(41))
        );
        drop(readonly);
        let recovered = GraphStore::open(&fixture.0, &mut catalog).unwrap();
        assert_eq!(recovered.commit_epoch(), 1);
        assert_eq!(recovered.node_count_for_label(None), 1);
        drop(recovered);
        drop(owner);
        drop(control);
    }

    #[test]
    fn plain_database_idle_age_checkpoints_without_a_host_loop() {
        let fixture = Fixture::new();
        let config = DatabaseConfig {
            automatic_checkpoint_max_age: Duration::from_millis(20),
            ..DatabaseConfig::default()
        };
        let mut db = Database::open_with_config(&fixture.0, config).unwrap();
        db.query("CREATE (:Memory {id: 'automatic-one'})").unwrap();
        let first_epoch = db.commit_epoch().unwrap();
        wait_for(&db, |report| report.completed_checkpoints >= 1);
        assert_eq!(
            db.query("MATCH (n:Memory) RETURN n.id").unwrap().rows.len(),
            1
        );
        assert!(
            db.storage_reclamation_watermark()
                .unwrap()
                .checkpoint_commit_epoch
                .unwrap()
                >= first_epoch
        );
        db.query("CREATE (:Memory {id: 'automatic-two'})").unwrap();
        wait_for(&db, |report| report.completed_checkpoints >= 2);
        assert_eq!(
            db.query("MATCH (n:Memory) RETURN n.id").unwrap().rows.len(),
            2
        );
        drop(db);
        let mut reopened = Database::open(&fixture.0).unwrap();
        assert_eq!(
            reopened
                .query("MATCH (n:Memory) RETURN n.id")
                .unwrap()
                .rows
                .len(),
            2
        );
    }

    #[test]
    fn manual_checkpoint_adopts_a_selected_job_and_resumes_automatic_work() {
        let fixture = Fixture::new();
        let config = DatabaseConfig {
            automatic_checkpoint_max_age: Duration::from_millis(20),
            ..DatabaseConfig::default()
        };
        let mut db = Database::open_with_config(&fixture.0, config).unwrap();
        db.query("CREATE (:Memory {id: 'before-manual'})").unwrap();
        wait_for(&db, |report| report.completed_checkpoints >= 1);
        db.checkpoint().unwrap();
        assert!(
            !db.automatic_checkpoint_report()
                .unwrap()
                .unwrap()
                .waiting_for_handoff
        );
        db.query("CREATE (:Memory {id: 'after-manual'})").unwrap();
        wait_for(&db, |report| report.completed_checkpoints >= 2);
        assert_eq!(
            db.query("MATCH (n:Memory) RETURN n.id").unwrap().rows.len(),
            2
        );
    }

    #[test]
    fn denied_governor_recovers_without_another_write_or_host_checkpoint() {
        let fixture = Fixture::new();
        let config = DatabaseConfig {
            automatic_checkpoint_max_age: Duration::from_millis(20),
            ..DatabaseConfig::default()
        };
        let mut db = Database::open_with_config(&fixture.0, config).unwrap();
        db.set_runtime_governor(governor(1));
        let control = db.runtime.checkpoint_control_for_test();
        let (error_sender, errors) = std::sync::mpsc::channel();
        control.lock().unwrap().preparation_error_probe = Some(error_sender);
        db.query("CREATE (:Memory {id: 'admission-retry'})")
            .unwrap();
        wait_for(&db, |report| report.deferred_attempts > 0);
        // The denial is the typed governor refusal, not a storage error (#1926).
        let error = errors.recv_timeout(Duration::from_secs(15)).unwrap();
        assert!(
            error.starts_with("execution error: runtime admission memory_saturated"),
            "{error}"
        );
        control.lock().unwrap().preparation_error_probe = None;
        assert!(!db.storage_handle_poisoned().unwrap());
        assert_eq!(
            db.automatic_checkpoint_report()
                .unwrap()
                .unwrap()
                .completed_checkpoints,
            0
        );
        let restored = governor(512 * 1024 * 1024);
        db.set_runtime_governor(restored.clone());
        wait_for(&db, |report| report.completed_checkpoints >= 1);
        assert_eq!(
            db.query("MATCH (n:Memory) RETURN n.id").unwrap().rows.len(),
            1
        );
        let suspension = db.runtime.suspend_automatic_checkpoint().unwrap();
        assert_eq!(restored.snapshot().admitted_memory_bytes, 0);
        drop(suspension);
    }

    #[test]
    fn branch_reclamation_releases_parked_source_and_rearms_age_without_a_write() {
        let fixture = Fixture::new();
        let config = DatabaseConfig {
            automatic_checkpoint_max_age: Duration::from_millis(20),
            ..DatabaseConfig::default()
        };
        let mut db = Database::open_with_config(&fixture.0, config).unwrap();
        db.set_runtime_governor(governor(1));
        db.query("CREATE (:Memory {id: 'reclamation-age'})")
            .unwrap();
        wait_for(&db, |report| report.deferred_attempts > 0);
        let report = db
            .reclaim_branch_storage(crate::BranchReclamationLimits::default())
            .unwrap();
        assert!(!report.deferred_for_active_leases);
        // Wake the existing owner without a mutable frontend access that
        // could accidentally repair a missing post-reclamation source.
        db.runtime
            .set_automatic_governor(governor(512 * 1024 * 1024))
            .unwrap();
        wait_for(&db, |report| report.completed_checkpoints >= 1);
        assert_eq!(
            db.query("MATCH (n:Memory) RETURN n.id").unwrap().rows,
            vec![std::collections::BTreeMap::from([(
                "n.id".into(),
                crate::Value::String("reclamation-age".into()),
            )])]
        );
    }

    #[test]
    fn delta_pressure_uses_the_exact_soft_boundary_without_wal_or_age_pressure() {
        for (text_bytes, expected) in [(34, false), (35, true), (36, true)] {
            let fixture = Fixture::new();
            let mut catalog = Catalog::default();
            let mut store = GraphStore::open_with_durability_and_replay_config(
                &fixture.0,
                &mut catalog,
                hawdb_storage::config::DurabilityPolicy::default(),
                hawdb_storage::config::WalReplayConfig {
                    residency_mode: hawdb_storage::config::StorageResidencyMode::OutOfCore,
                    max_out_of_core_delta_bytes: Some(10_000),
                    ..hawdb_storage::config::WalReplayConfig::default()
                },
            )
            .unwrap();
            store
                .create_node(&mut catalog, "Memory", std::collections::BTreeMap::new())
                .unwrap();
            store.checkpoint(&catalog).unwrap();
            for _ in 0..192 {
                store
                    .create_node(&mut catalog, "Memory", std::collections::BTreeMap::new())
                    .unwrap();
            }
            store
                .create_node(
                    &mut catalog,
                    "Memory",
                    std::collections::BTreeMap::from([(
                        "p".into(),
                        crate::Value::String("x".repeat(text_bytes)),
                    )]),
                )
                .unwrap();
            let debt = store.checkpoint_debt_snapshot().unwrap();
            assert_eq!(debt.delta_bytes, 6965 + text_bytes as u64);
            assert_eq!(debt.max_delta_bytes, Some(10_000));
            assert!(u128::from(debt.wal_bytes) * 10 < u128::from(debt.max_wal_bytes.unwrap()) * 7);
            assert_eq!(
                due(
                    &Source::capture(&store, &catalog),
                    Duration::from_secs(3600)
                ),
                expected
            );
        }
    }

    #[test]
    fn delta_pressure_sustains_generations_and_preserves_all_values_after_reopen() {
        let fixture = Fixture::new();
        let config = DatabaseConfig {
            automatic_checkpoint_max_age: Duration::from_secs(3600),
            storage_residency_mode: hawdb_storage::config::StorageResidencyMode::OutOfCore,
            max_out_of_core_delta_bytes: Some(16 * 1024),
            ..DatabaseConfig::default()
        };
        let mut db = Database::open_with_config(&fixture.0, config).unwrap();
        // Establish the initial canonical base before the sustained workload.
        db.checkpoint().unwrap();
        for id in 0..320 {
            db.query_with_params(
                "CREATE (:Memory {id: $id, body: $body})",
                &std::collections::BTreeMap::from([
                    ("id".into(), crate::Value::Int(id)),
                    ("body".into(), crate::Value::String("b".repeat(512))),
                ]),
            )
            .unwrap();
        }
        let report = db.automatic_checkpoint_report().unwrap().unwrap();
        assert!(
            report.completed_checkpoints >= 2,
            "delta pressure must rotate generations: {report:?}"
        );
        let expected = db
            .query("MATCH (n:Memory) RETURN n.id AS id, n.body AS body ORDER BY id")
            .unwrap()
            .rows;
        assert_eq!(expected.len(), 320);
        for (id, row) in expected.iter().enumerate() {
            assert_eq!(row.get("id"), Some(&crate::Value::Int(id as i64)));
            assert_eq!(
                row.get("body"),
                Some(&crate::Value::String("b".repeat(512)))
            );
        }
        drop(db);
        let mut reopened = Database::open(&fixture.0).unwrap();
        assert_eq!(
            reopened
                .query("MATCH (n:Memory) RETURN n.id AS id, n.body AS body ORDER BY id")
                .unwrap()
                .rows,
            expected
        );
    }

    #[test]
    fn soft_wal_pressure_sustains_multiple_generations_without_host_checkpoints() {
        let fixture = Fixture::new();
        let config = DatabaseConfig {
            automatic_checkpoint_max_age: Duration::from_secs(3600),
            max_wal_replay_bytes: Some(64 * 1024),
            max_wal_record_bytes: Some(4 * 1024),
            ..DatabaseConfig::default()
        };
        let mut db = Database::open_with_config(&fixture.0, config).unwrap();
        for id in 0..320 {
            let parameters = std::collections::BTreeMap::from([
                ("id".into(), crate::Value::Int(id)),
                ("body".into(), crate::Value::String("b".repeat(512))),
            ]);
            db.query_with_params("CREATE (:Memory {id: $id, body: $body})", &parameters)
                .unwrap();
        }
        let report = db.automatic_checkpoint_report().unwrap().unwrap();
        assert!(
            report.completed_checkpoints >= 2,
            "byte threshold must rotate WAL: {report:?}"
        );
        assert_eq!(
            db.query("MATCH (n:Memory) RETURN n.id").unwrap().rows.len(),
            320
        );
        drop(db);
        let mut reopened = Database::open(&fixture.0).unwrap();
        assert_eq!(
            reopened
                .query("MATCH (n:Memory) RETURN n.id")
                .unwrap()
                .rows
                .len(),
            320
        );
    }

    #[test]
    fn concurrent_database_uses_the_same_idle_owner_and_keeps_old_reads() {
        let fixture = Fixture::new();
        let config = DatabaseConfig {
            automatic_checkpoint_max_age: Duration::from_millis(20),
            ..DatabaseConfig::default()
        };
        let db = Database::open_with_config(&fixture.0, config)
            .unwrap()
            .into_concurrent();
        db.query("CREATE (:Memory {id: 'concurrent-one'})").unwrap();
        let mut old = db.begin_read_transaction().unwrap();
        let deadline = Instant::now() + Duration::from_secs(15);
        while db
            .automatic_checkpoint_report()
            .unwrap()
            .unwrap()
            .completed_checkpoints
            == 0
        {
            assert!(
                Instant::now() < deadline,
                "concurrent idle owner must progress"
            );
            std::thread::sleep(Duration::from_millis(5));
        }
        db.query("CREATE (:Memory {id: 'concurrent-two'})").unwrap();
        assert_eq!(
            old.query("MATCH (n:Memory) RETURN n.id")
                .unwrap()
                .rows
                .len(),
            1
        );
        assert_eq!(
            db.query("MATCH (n:Memory) RETURN n.id").unwrap().rows.len(),
            2
        );
        drop(old);
        drop(db);
        let mut reopened = Database::open(&fixture.0).unwrap();
        assert_eq!(
            reopened
                .query("MATCH (n:Memory) RETURN n.id")
                .unwrap()
                .rows
                .len(),
            2
        );
    }

    #[test]
    #[cfg(feature = "tokio-runtime")]
    fn native_tokio_idle_checkpoint_uses_the_host_governor() {
        let fixture = Fixture::new();
        let options =
            crate::HawDBEmbeddedOpenOptions::new(&fixture.0).with_config(DatabaseConfig {
                automatic_checkpoint_max_age: Duration::from_millis(20),
                ..DatabaseConfig::default()
            });
        let embedded = crate::HawDBTokioEmbedded::open_owned(options).unwrap();
        embedded
            .runtime()
            .block_on(embedded.query(
                "CREATE (:Memory {id: 'tokio-idle'})",
                RuntimeTaskContext::default(),
            ))
            .unwrap()
            .unwrap();
        let deadline = Instant::now() + Duration::from_secs(15);
        loop {
            let report = embedded
                .with_embedded(|host| host.database().automatic_checkpoint_report())
                .unwrap()
                .unwrap();
            if report.completed_checkpoints > 0 {
                break;
            }
            assert!(
                Instant::now() < deadline,
                "Tokio host owner must progress: {report:?}"
            );
            std::thread::sleep(Duration::from_millis(5));
        }
        let output = embedded
            .runtime()
            .block_on(embedded.query(
                "MATCH (n:Memory) RETURN n.id",
                RuntimeTaskContext::default(),
            ))
            .unwrap()
            .unwrap();
        assert_eq!(output.rows.len(), 1);
        drop(embedded);
        let mut reopened = Database::open(&fixture.0).unwrap();
        assert_eq!(
            reopened
                .query("MATCH (n:Memory) RETURN n.id")
                .unwrap()
                .rows
                .len(),
            1
        );
    }

    #[test]
    fn in_memory_and_read_only_handles_create_no_worker() {
        assert!(Database::new()
            .automatic_checkpoint_report()
            .unwrap()
            .is_none());
        let fixture = Fixture::new();
        let mut db = Database::open(&fixture.0).unwrap();
        db.query("CREATE (:Memory {id: 'read-only'})").unwrap();
        db.checkpoint().unwrap();
        drop(db);
        let mut read_only = Database::open_with_config(
            &fixture.0,
            DatabaseConfig {
                read_only: true,
                recovery_mode: crate::RecoveryMode::Strict,
                automatic_checkpoint_max_age: Duration::ZERO,
                ..DatabaseConfig::default()
            },
        )
        .unwrap();
        assert_eq!(
            read_only
                .query("MATCH (n:Memory) RETURN n.id")
                .unwrap()
                .rows
                .len(),
            1
        );
        assert!(read_only.automatic_checkpoint_report().unwrap().is_none());
    }

    #[test]
    fn report_staged_candidate_tracks_exact_owned_directory_not_preparing_phase() {
        let control = Control::default();
        control.lock().unwrap().enabled = true;

        // Entering Phase::Preparing before any staging directory is created
        // must NOT claim ownership of an unrelated `.checkpoint.*.prepare` dir.
        control.lock().unwrap().phase = Phase::Preparing;
        let before_dir = control.report().unwrap().unwrap();
        assert!(!before_dir.staged_candidate);
        assert_eq!(before_dir.staged_candidate_dir, None);

        // Once the owner holds a specific staged directory, report() exposes
        // its exact path across phases (including off-lock Discarding) until cleared.
        let owned_dir = std::path::PathBuf::from("/tmp/hawdb-owner/.checkpoint.10.prepare");
        *control.staged_candidate_dir.lock().unwrap() = Some(owned_dir.clone());
        for phase in [
            Phase::Preparing,
            Phase::Draining,
            Phase::Finalizing,
            Phase::Discarding,
            Phase::Handoff,
            Phase::Retiring,
        ] {
            control.lock().unwrap().phase = phase;
            let report = control.report().unwrap().unwrap();
            assert!(report.staged_candidate, "missing custody in {phase:?}");
            assert_eq!(report.staged_candidate_dir.as_ref(), Some(&owned_dir));
        }
        *control.staged_candidate_dir.lock().unwrap() = None;
        let cleared = control.report().unwrap().unwrap();
        assert!(!cleared.staged_candidate);
        assert_eq!(cleared.staged_candidate_dir, None);

        // Verify live Database::automatic_checkpoint_report clears
        // staged_candidate_dir once an explicit checkpoint settles.
        let fixture = Fixture::new();
        let mut db = Database::open_with_config(
            &fixture.0,
            DatabaseConfig {
                automatic_checkpoint_max_age: Duration::from_secs(60),
                ..DatabaseConfig::default()
            },
        )
        .unwrap();
        db.query("CREATE (:Memory {id: 'staged-candidate'})")
            .unwrap();
        db.checkpoint().unwrap();
        let report = db.automatic_checkpoint_report().unwrap().unwrap();
        assert!(!report.staged_candidate);
        assert_eq!(report.staged_candidate_dir, None);
    }

    mod headroom;
    mod manual;
    mod resume;
}
