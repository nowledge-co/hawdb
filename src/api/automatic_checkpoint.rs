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
#[path = "automatic_checkpoint/row_dir_migration.rs"]
mod row_dir_migration;

mod policy;
mod preparation;
#[cfg(all(test, feature = "background-maintenance", not(target_arch = "wasm32")))]
mod probes;
mod report;
use super::{Catalog, DatabaseConfig, GraphStore, LocalQosScheduler, ReaderPins};
use crate::error::{HawDBError, Result};
use hawdb_core::{RuntimeMemoryError, RuntimeTaskContext};
use hawdb_qos::{
    RuntimeAdmissionCode, RuntimeAdmissionError, RuntimeAdmissionWaitError, RuntimeGovernor,
    RuntimeMaintenanceWork, RuntimeTelemetryEvent, RuntimeTelemetryEventKind, RuntimeTelemetrySink,
    RuntimeWorkKind, RuntimeWorkPriority, RuntimeWorkRequest,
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
use policy::*;
use preparation::*;
#[cfg(all(test, feature = "background-maintenance", not(target_arch = "wasm32")))]
pub(super) use probes::HandoffPauseForTest;
#[cfg(all(test, feature = "background-maintenance", not(target_arch = "wasm32")))]
use probes::*;
use report::*;
pub use report::{
    AutomaticCheckpointBacklog, AutomaticCheckpointCapacityFence, AutomaticCheckpointLimit,
    AutomaticCheckpointReport, AutomaticCheckpointStall,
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
    catalog: Box<Catalog>,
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
            catalog: Box::new(catalog.clone()),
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
    // Off-gate bounded background migration of legacy SKRPGM02..=05 row-page
    // directories; manual work and shutdown wait for Idle.
    MigratingRowDir,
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
    /// Set by the cooperative background row-page directory migrator once
    /// staged `SKRPDB01` blocks are complete for the current legacy snapshot,
    /// waking the owner to publish `SKRPGM06` atomically without a rebuild.
    row_dir_cutover_due: bool,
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
    #[cfg(all(test, feature = "background-maintenance", not(target_arch = "wasm32")))]
    row_dir_relock_probe: Option<Arc<OwnerPauseProbe>>,
    #[cfg(all(test, feature = "background-maintenance", not(target_arch = "wasm32")))]
    row_dir_probes: u64,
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
    /// Replaces `UNBOUNDED_DRAIN_RECHECK` (#2108).
    #[cfg(test)]
    drain_recheck_interval_for_test: Option<Duration>,
    /// The owner admission's memory report at the latest completion.
    #[cfg(test)]
    completed_memory_report: Option<hawdb_qos::RuntimeMaintenanceMemoryReport>,
}

#[derive(Debug, Default)]
pub(super) struct Control {
    #[cfg(test)]
    frontend_clock: Mutex<Option<Instant>>,
    telemetry: Mutex<Option<Arc<dyn RuntimeTelemetrySink>>>,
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
/// capacity waits when it is earlier than their own limit (#1933), and
/// bounds non-capacity publication fences alongside the default
/// [`HEADROOM_DRAIN_WAIT_LIMIT`] (#2104).
#[derive(Clone, Copy, Default)]
pub(super) struct FrontendWait<'a> {
    task: Option<&'a RuntimeTaskContext>,
    /// The bound of a drain request's whole wait, fences included (see
    /// [`HeadroomDrainWait`]); past it the wait returns `BranchBusy`.
    bound: Option<hawdb_core::time::Instant>,
    /// Skips the timed `PREPARATION_BACKOFF_LIMIT` pause during
    /// `Phase::Preparing` while keeping publication, capacity, and finalizing
    /// fences intact. Used by `begin_transaction` so OLTP callers do not pay
    /// the 10 ms backoff twice (at both begin and commit, #1637).
    skip_preparation_backoff: bool,
}

impl<'a> FrontendWait<'a> {
    pub(super) fn new(task: Option<&'a RuntimeTaskContext>) -> Self {
        Self {
            task,
            bound: None,
            skip_preparation_backoff: false,
        }
    }

    pub(super) fn without_preparation_backoff(mut self) -> Self {
        self.skip_preparation_backoff = true;
        self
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

    fn is_unbounded(&self) -> bool {
        matches!(
            self.task
                .and_then(RuntimeTaskContext::explicit_admission_wait),
            Some(hawdb_core::RuntimeAdmissionWait::Unbounded)
        )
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
/// - otherwise a liveness-bounded wait while an active drain advances
///   progress ([`HEADROOM_DRAIN_WAIT_LIMIT`], 5 s per progress tick, up to
///   [`CAPACITY_WAIT_TOTAL_LIMIT`], 30 s) and [`HEADROOM_DRAIN_WAIT_LIMIT`]
///   (5 s) across deferred/stalled retries without active progress.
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

    /// Whether the caller explicitly asked to wait without a time bound.
    fn is_unbounded(&self) -> bool {
        matches!(
            self.policy(),
            Some(hawdb_core::RuntimeAdmissionWait::Unbounded)
        ) && self.wait.caller_deadline().is_none()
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

fn headroom_drain_wait_target(state: &State, backoff_active: bool) -> &'static str {
    if state.suspensions > 0 {
        "suspended"
    } else if backoff_active {
        "deferred_backoff"
    } else {
        match state.phase {
            Phase::Idle => "idle",
            Phase::Preparing => "preparing",
            Phase::Draining => "draining",
            Phase::Finalizing => "finalizing",
            Phase::Discarding => "discarding",
            Phase::Handoff => "handoff",
            Phase::Retiring => "retiring",
            Phase::Releasing => "releasing",
            Phase::MigratingRowDir => "migrating_row_dir",
        }
    }
}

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

    /// Attaches or clears the host telemetry sink used for drain-wait progress
    /// events (#2108), independent of whether a `RuntimeGovernor` is set.
    pub(super) fn set_telemetry_sink(&self, telemetry: Option<Arc<dyn RuntimeTelemetrySink>>) {
        *self
            .telemetry
            .lock()
            .unwrap_or_else(|error| error.into_inner()) = telemetry;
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
        let explicit_bound = drain.wait.caller_deadline();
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
        // Pass only an explicit caller deadline as a hard wall-clock bound so
        // default callers inherit `wait_frontend`'s progress-renewable liveness
        // window (#2163, #3084) while an active checkpoint advances.
        let waited = self.wait_frontend(
            state,
            FrontendWait {
                bound: explicit_bound,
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
                    // runs. Within an explicit longer caller bound (or an
                    // explicit `Unbounded` wait), the retry that follows waits
                    // for it again; nothing was applied.
                    HawDBError::BranchBusy {
                        resource: AUTOMATIC_CHECKPOINT_CAPACITY,
                        ..
                    } => {
                        drain.wait.check()?;
                        let exhausted = drain.refuses()
                            || match explicit_bound {
                                Some(bound) => bound <= hawdb_core::time::Instant::now(),
                                None => !drain.is_unbounded(),
                            };
                        if exhausted {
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
            let recheck = {
                #[cfg(test)]
                {
                    state
                        .drain_recheck_interval_for_test
                        .unwrap_or(UNBOUNDED_DRAIN_RECHECK)
                }
                #[cfg(not(test))]
                {
                    UNBOUNDED_DRAIN_RECHECK
                }
            };
            let remaining = match bound {
                Some(bound) => {
                    let remaining =
                        bound.saturating_duration_since(hawdb_core::time::Instant::now());
                    if remaining.is_zero() {
                        return Err(drain.busy());
                    }
                    remaining.min(recheck)
                }
                // Re-check the owner's stall even when nothing notifies.
                None => recheck,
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
            let (next_state, wait_result) = self
                .changed
                .wait_timeout(state, timeout)
                .map_err(|_| Self::poisoned())?;
            state = next_state;
            if wait_result.timed_out()
                && let Some((sink, event)) =
                    self.headroom_drain_wait_telemetry(&state, (completed, attempts), bound, drain)
            {
                // Never invoke host telemetry callbacks while holding the
                // owner mutex (#2108).
                drop(state);
                sink.record_runtime(event);
                state = self.lock()?;
            }
        }
    }

    /// Builds a [`RuntimeTelemetryEventKind::HeadroomDrainWait`] event when a
    /// recheck interval elapsed and the wait is still continuing (#2108).
    /// Returns `None` if no sink is configured or the wait is about to exit.
    fn headroom_drain_wait_telemetry(
        &self,
        state: &State,
        (completed, attempts): (u64, u64),
        bound: Option<hawdb_core::time::Instant>,
        drain: &HeadroomDrainWait<'_>,
    ) -> Option<(Arc<dyn RuntimeTelemetrySink>, RuntimeTelemetryEvent)> {
        if drain.wait.check().is_err()
            || self.failed.load(Ordering::Acquire)
            || (bound.is_none() && state.memory_stall.stalled_since.is_some())
            || !state.enabled
            || state.stopping
            || state.report.completed_checkpoints != completed
        {
            return None;
        }
        let now = self.frontend_now();
        let backoff_active = state.memory_stall.retry_at.is_some_and(|at| at > now);
        if state.attempts_started != attempts && !backoff_active && state.suspensions == 0 {
            return None;
        }
        let deadline_remaining_micros = match bound {
            Some(bound) => {
                let remaining = bound.saturating_duration_since(hawdb_core::time::Instant::now());
                if remaining.is_zero() {
                    return None;
                }
                Some(remaining.as_micros().min(u128::from(u64::MAX)) as u64)
            }
            None => None,
        };
        let sink = self
            .telemetry
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .clone()?;
        let elapsed_micros = drain
            .waited()
            .unwrap_or_default()
            .as_micros()
            .min(u128::from(u64::MAX)) as u64;
        let wait_target = headroom_drain_wait_target(state, backoff_active);
        Some((
            sink,
            RuntimeTelemetryEvent {
                kind: RuntimeTelemetryEventKind::HeadroomDrainWait,
                priority: Some(RuntimeWorkPriority::Foreground),
                work_kind: Some(RuntimeWorkKind::Mutation),
                admission_code: None,
                retryable: Some(true),
                elapsed_micros,
                wait_target: Some(wait_target),
                wait_deadline_remaining_micros: deadline_remaining_micros,
            },
        ))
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

    /// Whether a synchronous drain is allowed when no background owner is enabled
    /// (for example `BackgroundMaintenance` capability disabled or built
    /// without `background-maintenance`), excluding stopped, suspended, failed,
    /// or floor-denied owners.
    pub(super) fn can_sync_drain_when_unowned(&self) -> bool {
        if self.failed.load(Ordering::Acquire) {
            return false;
        }
        let (governor, floor) = match self.lock() {
            Ok(state) if !state.enabled && !state.stopping && state.suspensions == 0 => {
                (state.governor.clone(), checkpoint_floor(&state))
            }
            _ => return false,
        };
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
        // Real time, unlike the policy clock: when a non-capacity publication
        // fence wait began and its default bound (#2104), aligned with
        // `HeadroomDrainWait` (caller wait deadline, unbounded only when
        // explicitly requested without a task deadline, else
        // `HEADROOM_DRAIN_WAIT_LIMIT`).
        let mut fence_started = None;
        let mut fence_deadline = None;
        let mut fence_progress = None;
        let mut fence_total_deadline = None;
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
            let preparation_remaining = if !wait.skip_preparation_backoff
                && state.phase == Phase::Preparing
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
            let waits_for_fence = must_fence && !waits_for_capacity && rearm_remaining.is_none();
            let mut fence_remaining = None;
            let fence_limit = if waits_for_fence {
                let started = *fence_started.get_or_insert_with(hawdb_core::time::Instant::now);
                let limit = wait.bound.or(caller_deadline).or_else(|| {
                    (!wait.is_unbounded()).then(|| {
                        // A liveness bound, matching capacity fences (#2163):
                        // while the owner advances `work_progress` during an
                        // active drain/publication, renew the default 5 s
                        // window up to `capacity_wait_total_limit`. A stalled
                        // drain still exits after `HEADROOM_DRAIN_WAIT_LIMIT`.
                        let now = hawdb_core::time::Instant::now();
                        let progress = self.work_progress.load(Ordering::Acquire);
                        let total = *fence_total_deadline.get_or_insert_with(|| {
                            started
                                .checked_add(capacity_wait_total_limit(&state))
                                .unwrap_or(started)
                        });
                        let renewed_limit = || {
                            now.checked_add(HEADROOM_DRAIN_WAIT_LIMIT)
                                .unwrap_or(now)
                                .min(total)
                        };
                        match fence_progress {
                            Some(observed) if observed != progress => {
                                fence_deadline = Some(renewed_limit());
                            }
                            _ => {}
                        }
                        fence_progress = Some(progress);
                        let deadline = *fence_deadline.get_or_insert_with(renewed_limit);
                        fence_remaining = Some(
                            deadline
                                .saturating_duration_since(now)
                                .min(CAPACITY_PROGRESS_POLL),
                        );
                        deadline
                    })
                });
                if let Some(limit) = limit
                    && hawdb_core::time::Instant::now() >= limit
                {
                    self.ensure_healthy()?;
                    // A task's own deadline reports `RuntimeTaskStopped`, not
                    // `BranchBusy`.
                    wait.check()?;
                    return Err(HawDBError::branch_busy_after(
                        AUTOMATIC_CHECKPOINT_CAPACITY,
                        Some(started.elapsed()),
                    ));
                }
                limit
            } else {
                None
            };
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
                capacity_remaining.or(rearm_remaining).or(fence_remaining)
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
            // deadline, a non-capacity publication fence ends at `fence_limit`
            // (aligned with `HeadroomDrainWait`, #2104), and every other wait
            // at its task deadline, where the check above stops it.
            let caller_limit = if must_fence {
                if capacity_remaining.is_some() || rearm_remaining.is_some() {
                    caller_deadline
                } else {
                    fence_limit
                }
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
        let reclamation = match selected_store.checkpoint_reclamation_context() {
            Ok(context) => Box::new(context),
            Err(error) => {
                selected_store.release_decoded_checkpoint_charges();
                state.phase = Phase::Idle;
                state.stopping = true;
                state.report.waiting_for_handoff = false;
                state.report.failed_attempts += 1;
                self.failed.store(true, Ordering::Release);
                self.notify_all();
                return Err(error);
            }
        };
        let old = match store.adopt_selected_checkpoint_boxed(selected_store, selected.expected) {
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

    #[cfg(all(test, feature = "background-maintenance", not(target_arch = "wasm32")))]
    pub(super) fn set_row_dir_cutover_due_for_test(&self, due: bool) {
        self.state
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .row_dir_cutover_due = due;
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
        state.row_dir_cutover_due = false;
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
        state.row_dir_cutover_due = false;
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
        let owned = self.take_stopped_resources();
        // Joining the worker is insufficient when observers retain Control.
        // Release COW snapshots, open locks and builders outside the gate;
        // Selected/Retired retain admission until their storage is destroyed.
        Self::discard_stopped_resources(owned);
        let mut state = self
            .control
            .state
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        state.phase = Phase::Idle;
        self.control.notify_all();
    }

    #[inline(never)]
    fn take_stopped_resources(&mut self) -> Box<StoppedOwnerResources> {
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
        let owned = Box::new(StoppedOwnerResources {
            latest: state.latest.take().map(Box::new),
            pending: state.pending.take().map(Box::new),
            selected: selected.map(Box::new),
            retired: state.retired.take().map(Box::new),
            task: state.task.take().map(Box::new),
        });
        state.phase = Phase::Discarding;
        state.report.preparing = false;
        state.report.waiting_for_handoff = false;
        self.control.notify_all();
        owned
    }

    #[inline(never)]
    fn discard_stopped_resources(mut owned: Box<StoppedOwnerResources>) {
        if let Some(selected) = owned.selected.as_mut() {
            // A discarded handoff never serves its tail: release the decoded
            // tail's governor charge even if a reader still shares it (#2124).
            selected.store.release_decoded_checkpoint_charges();
        }
        drop(owned);
    }
}

struct StoppedOwnerResources {
    #[allow(dead_code)]
    latest: Option<Box<Source>>,
    #[allow(dead_code)]
    pending: Option<Box<Pending>>,
    selected: Option<Box<Selected>>,
    #[allow(dead_code)]
    retired: Option<Box<Retired>>,
    #[allow(dead_code)]
    task: Option<Box<RuntimeTaskContext>>,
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
    let row_dir_migration_key = TaskKey::new(NEXT_KEY.fetch_add(1, Ordering::Relaxed));
    let mut row_dir_custody = row_dir_migration::MigrationCustody::default();
    loop {
        let (mut source, pending, governor, task) = {
            let mut state = control
                .state
                .lock()
                .unwrap_or_else(|error| error.into_inner());
            loop {
                if state.stopping {
                    row_dir_custody.release_pin();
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
                let cutover_due = state.row_dir_cutover_due && state.latest.is_some();
                let due = projection_due
                    || schema_due
                    || cutover_due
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
                    if cutover_due {
                        state.row_dir_cutover_due = false;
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
                if state.phase == Phase::Idle
                    && state.suspensions == 0
                    && !state.sync_group_active
                    && !state.report.operation_retry_exhausted
                    && !row_dir_custody.is_done()
                    // A staged directory waits for its cutover checkpoint,
                    // which a backoff may defer; there is nothing to probe.
                    && !state.row_dir_cutover_due
                    && let (Some(governor), Some(latest)) =
                        (state.governor.clone(), state.latest.take())
                {
                    let task = RuntimeTaskContext::default();
                    state.phase = Phase::MigratingRowDir;
                    #[cfg(all(
                        test,
                        feature = "background-maintenance",
                        not(target_arch = "wasm32")
                    ))]
                    {
                        state.row_dir_probes += 1;
                    }
                    state.task = Some(task.clone());
                    control.notify_all();
                    drop(state);
                    let outcome = row_dir_migration::scheduled_step(
                        &execution_scheduler,
                        row_dir_migration_key,
                        &latest.store,
                        &governor,
                        &pins,
                        &task,
                        &mut row_dir_custody,
                    );
                    state = control
                        .state
                        .lock()
                        .unwrap_or_else(|error| error.into_inner());
                    state.phase = Phase::Idle;
                    state.task = None;
                    let discarded = if state.stopping || state.suspensions > 0 {
                        row_dir_custody.release_pin();
                        state.row_dir_cutover_due = false;
                        Some(latest)
                    } else if state.latest.is_none() {
                        state.latest = Some(latest);
                        None
                    } else {
                        Some(latest)
                    };
                    control.notify_all();
                    if state.stopping || state.suspensions > 0 {
                        drop(state);
                        drop(discarded);
                        state = control
                            .state
                            .lock()
                            .unwrap_or_else(|error| error.into_inner());
                        continue;
                    }
                    let retry_delay = match outcome {
                        row_dir_migration::MigrationOutcome::Continue => Some(RETRY_DELAY),
                        row_dir_migration::MigrationOutcome::Deferred => {
                            row_dir_custody.record_error_on_report(&mut state.report);
                            Some(row_dir_custody.retry_delay())
                        }
                        row_dir_migration::MigrationOutcome::Abandoned => {
                            row_dir_custody.record_error_on_report(&mut state.report);
                            None
                        }
                        row_dir_migration::MigrationOutcome::NotNeeded
                        | row_dir_migration::MigrationOutcome::Ready => None,
                    };
                    if matches!(outcome, row_dir_migration::MigrationOutcome::Ready) {
                        state.row_dir_cutover_due = true;
                        drop(state);
                        drop(discarded);
                        state = control
                            .state
                            .lock()
                            .unwrap_or_else(|error| error.into_inner());
                        continue;
                    }
                    #[cfg(all(
                        test,
                        feature = "background-maintenance",
                        not(target_arch = "wasm32")
                    ))]
                    let relock_probe = state.row_dir_relock_probe.take();
                    drop(state);
                    drop(discarded);
                    #[cfg(all(
                        test,
                        feature = "background-maintenance",
                        not(target_arch = "wasm32")
                    ))]
                    if let Some(probe) = relock_probe {
                        probe.observe();
                    }
                    state = control
                        .state
                        .lock()
                        .unwrap_or_else(|error| error.into_inner());
                    // `stop` may have notified while the lock was released, so
                    // never wait before checking it. Every other condition is
                    // re-evaluated from the top of the loop.
                    if let Some(delay) = retry_delay
                        && !state.stopping
                    {
                        state = control
                            .changed
                            .wait_timeout(state, delay)
                            .unwrap_or_else(|error| error.into_inner())
                            .0;
                    }
                    continue;
                } else if state.suspensions > 0 {
                    row_dir_custody.release_pin();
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
                // `stop` may already have notified while discarding unlocked.
                let delay = if state.stopping {
                    Duration::ZERO
                } else {
                    retry_delay
                };
                let (state, wake) = control
                    .changed
                    .wait_timeout(state, delay)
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
                // `stop` may have notified while releasing unlocked.
                if !state.stopping {
                    drop(
                        control
                            .changed
                            .wait_timeout(state, delay)
                            .unwrap_or_else(|error| error.into_inner()),
                    );
                }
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
                // `stop` may have notified while releasing unlocked.
                if !state.stopping {
                    drop(
                        control
                            .changed
                            .wait_timeout(state, delay)
                            .unwrap_or_else(|error| error.into_inner()),
                    );
                }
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
            if !state.stopping {
                drop(
                    control
                        .changed
                        .wait_timeout(state, RETRY_DELAY)
                        .unwrap_or_else(|error| error.into_inner()),
                );
            }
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

#[cfg(all(test, feature = "background-maintenance", not(target_arch = "wasm32")))]
mod tests;
