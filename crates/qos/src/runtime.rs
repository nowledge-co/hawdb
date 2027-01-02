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

#![forbid(unsafe_code)]

use crate::process_memory::{
    ProcessMemoryAdmissionCode, ProcessMemoryPolicy, ProcessMemoryPolicyNotifier,
    ProcessMemoryPolicySnapshot, ProcessMemoryReservation,
};
use crate::resource::RuntimeResourceDetector;
use crate::{IoConcurrencyBudget, RuntimeMemoryPressure, RuntimeResourceSnapshot};
use hawdb_core::time::{Duration, Instant};
pub use hawdb_core::{RuntimeAdmissionCode, RuntimeAdmissionError};
use hawdb_core::{
    RuntimeAdmissionWait, RuntimeCancellationReason, RuntimeIoWaveController, RuntimeIoWaveError,
    RuntimeIoWavePermit, RuntimeMemoryReservation, RuntimeTaskContext,
};
use std::collections::VecDeque;
use std::error::Error;
use std::fmt::{self, Debug, Display, Formatter};
use std::future::poll_fn;
use std::num::NonZeroUsize;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Condvar, Mutex, OnceLock, RwLock};
use std::task::{Poll, Waker};

const PER_MILLION: u64 = 1_000_000;
const SHARED_HOST_MEMORY_FRACTION_PER_MILLION: u32 = 250_000;
const MOBILE_MEMORY_FRACTION_PER_MILLION: u32 = 500_000;
const SHARED_HOST_FALLBACK_MEMORY_BUDGET_BYTES: u64 = 256 * 1024 * 1024;
const MOBILE_FALLBACK_MEMORY_BUDGET_BYTES: u64 = 64 * 1024 * 1024;
const SHARED_HOST_RESULT_BUDGET_BYTES: u64 = 16 * 1024 * 1024;
const MOBILE_RESULT_BUDGET_BYTES: u64 = 2 * 1024 * 1024;
const IO_WAVE_WAIT_POLL_INTERVAL: Duration = Duration::from_millis(5);
const BACKGROUND_ADMISSION_AGING: Duration = Duration::from_millis(100);
const FEEDBACK_ADMISSION_AGING: Duration = Duration::from_secs(1);
/// Upper bound on one park of a synchronous admission waiter. Waiters are
/// woken by the admission signal; this only bounds how stale a host resource
/// sample or an un-signalled capacity change can leave a parked thread.
/// Unit tests use a long interval so that a lost wake-up shows as a stall.
const BLOCKING_ADMISSION_RECHECK_INTERVAL: Duration = if cfg!(test) {
    Duration::from_secs(60)
} else {
    ADMISSION_HOST_REFRESH_INTERVAL
};
/// Most frequent host re-sample taken on the synchronous admission path of a
/// host-detected governor; the Tokio adapter's default refresh interval.
const ADMISSION_HOST_REFRESH_INTERVAL: Duration = Duration::from_secs(1);

#[cfg(test)]
mod active_background_tests;
#[cfg(test)]
mod blocking_admission_tests;
#[cfg(test)]
mod host_refresh_tests;
mod maintenance;
mod memory_target;
#[cfg(test)]
mod progress_floor_tests;
mod retained_memory;
mod working_memory;
pub use maintenance::{RuntimeMaintenanceMemoryReport, RuntimeMaintenanceWork};
pub use retained_memory::RuntimeRetainedMemory;
mod retained_result;
pub use retained_result::{
    RuntimeRetainedResult, RuntimeRetainedResultError, RuntimeRetainedResultResource,
    RuntimeRetainedResultSnapshot,
};

/// Defined in `hawdb-core` so task contexts can carry it; re-exported here.
pub use hawdb_core::RuntimeWorkPriority;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RuntimeWorkKind {
    Query,
    Mutation,
    Maintenance,
    BlockingCpu,
    Io,
    Control,
}

impl RuntimeWorkKind {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Query => "query",
            Self::Mutation => "mutation",
            Self::Maintenance => "maintenance",
            Self::BlockingCpu => "blocking_cpu",
            Self::Io => "io",
            Self::Control => "control",
        }
    }
}

/// Selects when an admitted operation occupies its declared I/O slots.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RuntimeIoReservationScope {
    /// Reserve capacity for the complete task when the storage path has no wave boundary.
    Task,
    /// Validate at task admission, then reserve capacity only around physical read waves.
    Wave,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RuntimeWorkRequest {
    pub priority: RuntimeWorkPriority,
    pub kind: RuntimeWorkKind,
    pub cpu_slots: usize,
    pub memory_bytes: u64,
    /// Separately charged memory that this caller must retain while waiting.
    /// Included only in hard-capacity checks, never charged a second time.
    pub retained_memory_bytes: u64,
    pub io_slots: usize,
    pub io_reservation_scope: RuntimeIoReservationScope,
    pub result_bytes: u64,
    pub blocking: bool,
    /// What the work is, for [`RuntimeGovernor::active_background_tasks`]
    /// (`automatic_checkpoint`, `search_compaction`, ...). `None` reports the
    /// kind's name. It never affects admission.
    pub label: Option<&'static str>,
}

/// A capacity below this is too small to shrink a request into: the
/// reservation would stop bounding the memory the work actually uses.
pub const MIN_FITTED_CAPACITY_BYTES: u64 = 8 << 20;

impl RuntimeWorkRequest {
    pub const fn new(priority: RuntimeWorkPriority, kind: RuntimeWorkKind) -> Self {
        Self {
            priority,
            kind,
            cpu_slots: 0,
            memory_bytes: 0,
            retained_memory_bytes: 0,
            io_slots: 0,
            io_reservation_scope: RuntimeIoReservationScope::Task,
            result_bytes: 0,
            blocking: false,
            label: None,
        }
    }

    pub const fn query(
        priority: RuntimeWorkPriority,
        memory_bytes: u64,
        result_bytes: u64,
    ) -> Self {
        Self {
            priority,
            kind: RuntimeWorkKind::Query,
            cpu_slots: 1,
            memory_bytes,
            retained_memory_bytes: 0,
            io_slots: 0,
            io_reservation_scope: RuntimeIoReservationScope::Task,
            result_bytes,
            blocking: true,
            label: None,
        }
    }

    pub const fn foreground_query(memory_bytes: u64, result_bytes: u64) -> Self {
        Self::query(RuntimeWorkPriority::Foreground, memory_bytes, result_bytes)
    }

    pub const fn mutation(priority: RuntimeWorkPriority, memory_bytes: u64) -> Self {
        Self {
            priority,
            kind: RuntimeWorkKind::Mutation,
            cpu_slots: 1,
            memory_bytes,
            retained_memory_bytes: 0,
            io_slots: 0,
            io_reservation_scope: RuntimeIoReservationScope::Task,
            result_bytes: 0,
            blocking: true,
            label: None,
        }
    }

    pub const fn foreground_mutation(memory_bytes: u64) -> Self {
        Self::mutation(RuntimeWorkPriority::Foreground, memory_bytes)
    }

    pub const fn background_maintenance(memory_bytes: u64) -> Self {
        Self {
            priority: RuntimeWorkPriority::Background,
            kind: RuntimeWorkKind::Maintenance,
            cpu_slots: 1,
            memory_bytes,
            retained_memory_bytes: 0,
            io_slots: 0,
            io_reservation_scope: RuntimeIoReservationScope::Task,
            result_bytes: 0,
            blocking: false,
            label: None,
        }
    }

    pub const fn blocking_cpu(priority: RuntimeWorkPriority, memory_bytes: u64) -> Self {
        Self {
            priority,
            kind: RuntimeWorkKind::BlockingCpu,
            cpu_slots: 1,
            memory_bytes,
            retained_memory_bytes: 0,
            io_slots: 0,
            io_reservation_scope: RuntimeIoReservationScope::Task,
            result_bytes: 0,
            blocking: true,
            label: None,
        }
    }

    pub const fn io(priority: RuntimeWorkPriority, io_slots: usize, memory_bytes: u64) -> Self {
        Self {
            priority,
            kind: RuntimeWorkKind::Io,
            cpu_slots: 0,
            memory_bytes,
            retained_memory_bytes: 0,
            io_slots,
            io_reservation_scope: RuntimeIoReservationScope::Task,
            result_bytes: 0,
            blocking: false,
            label: None,
        }
    }

    pub const fn with_cpu_slots(mut self, cpu_slots: usize) -> Self {
        self.cpu_slots = cpu_slots;
        self
    }

    pub const fn with_kind(mut self, kind: RuntimeWorkKind) -> Self {
        self.kind = kind;
        self
    }

    pub const fn with_memory_bytes(mut self, memory_bytes: u64) -> Self {
        self.memory_bytes = memory_bytes;
        self
    }

    /// Declares an existing reservation that cannot be released during admission.
    /// This prevents waiting forever when retained state plus new work cannot fit.
    pub const fn with_retained_memory_bytes(mut self, bytes: u64) -> Self {
        self.retained_memory_bytes = bytes;
        self
    }

    pub const fn with_io_slots(mut self, io_slots: usize) -> Self {
        self.io_slots = io_slots;
        self
    }

    /// Declares the maximum wave width without holding the slots for the full task.
    pub const fn with_io_wave_slots(mut self, io_slots: usize) -> Self {
        self.io_slots = io_slots;
        self.io_reservation_scope = RuntimeIoReservationScope::Wave;
        self
    }

    pub const fn with_result_bytes(mut self, result_bytes: u64) -> Self {
        self.result_bytes = result_bytes;
        self
    }

    /// Labels the work for [`RuntimeGovernor::active_background_tasks`].
    pub const fn with_label(mut self, label: &'static str) -> Self {
        self.label = Some(label);
        self
    }

    /// The label, or the kind's name when none was set.
    pub const fn label_or_kind(&self) -> &'static str {
        match self.label {
            Some(label) => label,
            None => self.kind.as_str(),
        }
    }

    pub const fn with_blocking(mut self, blocking: bool) -> Self {
        self.blocking = blocking;
        self
    }

    /// Shrinks the memory and result reservation of a request that could never
    /// fit `capacity` so it takes the normal admission path (admitted when
    /// idle, retryable when busy) instead of being refused as non-retryable.
    /// A shrunk request keeps at most half of the room left after retained
    /// memory, so one Foreground and one Background request can still be
    /// admitted together; of that half the result reservation keeps at most a
    /// quarter and the working memory the rest. A request that fits, a
    /// request whose retained memory alone exceeds `capacity`, and any
    /// request against a capacity below [`MIN_FITTED_CAPACITY_BYTES`], where a
    /// shrunk reservation would no longer bound real work, are returned
    /// unchanged.
    #[must_use]
    pub fn fitted_to_memory_capacity(mut self, capacity: u64) -> Self {
        if !self.exceeds_memory_capacity(capacity)
            || self.retained_memory_bytes > capacity
            || capacity < MIN_FITTED_CAPACITY_BYTES
        {
            return self;
        }
        let room = capacity.saturating_sub(self.retained_memory_bytes) / 2;
        let result = self.result_bytes.min(room / 4);
        let memory = self.memory_bytes.min(room.saturating_sub(result));
        if (self.result_bytes > 0 && result == 0) || (self.memory_bytes > 0 && memory == 0) {
            return self;
        }
        self.result_bytes = result;
        self.memory_bytes = memory;
        self
    }

    fn minimum_memory_capacity_bytes(self) -> u64 {
        self.reserved_memory_bytes()
            .saturating_add(self.retained_memory_bytes)
    }

    fn exceeds_memory_capacity(self, capacity: u64) -> bool {
        self.retained_memory_bytes > capacity
            || self.reserved_memory_bytes() > capacity.saturating_sub(self.retained_memory_bytes)
    }

    fn reserved_memory_bytes(self) -> u64 {
        self.memory_bytes.saturating_add(self.result_bytes)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RuntimeGovernorConfig {
    pub cpu_slot_limit: Option<NonZeroUsize>,
    pub foreground_task_limit: Option<NonZeroUsize>,
    pub background_task_limit: Option<NonZeroUsize>,
    pub blocking_task_limit: Option<NonZeroUsize>,
    /// Budget for the working memory of running tasks and what they retain
    /// (results, checkpoint floors, a private checkpoint candidate). Resident
    /// storage state is not admitted here: the out-of-core delta, including
    /// a checkpoint catch-up tail once a store serves it, is bounded by the
    /// storage's `max_out_of_core_delta_bytes` instead, so a process holds at
    /// most this budget plus that limit (#2124).
    ///
    /// Under dynamic budgets (`None`, using host/cgroup probing), a published
    /// resident search-projection generation is implicitly accounted for by
    /// the host memory sample. Under a fixed budget (`Some(...)`) or when
    /// resource probing is disabled/pinned (`resources_pinned == true`), the
    /// published resident index itself is not charged here; only superseded
    /// generations still pinned by live readers are charged. Hosts running
    /// large resident search projections should prefer dynamic budgets so
    /// admission observes the resident index footprint (#1855).
    pub memory_budget_bytes: Option<u64>,
    pub memory_fraction_per_million: u32,
    pub fallback_memory_budget_bytes: u64,
    pub result_budget_bytes: u64,
    /// Aggregate live retained-result handles across this governor's consumers.
    pub retained_result_handle_limit: NonZeroUsize,
}

impl RuntimeGovernorConfig {
    pub const fn shared_host() -> Self {
        Self {
            cpu_slot_limit: None,
            foreground_task_limit: None,
            background_task_limit: None,
            blocking_task_limit: None,
            memory_budget_bytes: None,
            memory_fraction_per_million: SHARED_HOST_MEMORY_FRACTION_PER_MILLION,
            fallback_memory_budget_bytes: SHARED_HOST_FALLBACK_MEMORY_BUDGET_BYTES,
            result_budget_bytes: SHARED_HOST_RESULT_BUDGET_BYTES,
            retained_result_handle_limit: NonZeroUsize::new(1024).unwrap(),
        }
    }

    pub const fn mobile_embedded() -> Self {
        Self {
            cpu_slot_limit: NonZeroUsize::new(2),
            foreground_task_limit: NonZeroUsize::new(2),
            background_task_limit: NonZeroUsize::new(1),
            blocking_task_limit: NonZeroUsize::new(1),
            memory_budget_bytes: None,
            memory_fraction_per_million: MOBILE_MEMORY_FRACTION_PER_MILLION,
            fallback_memory_budget_bytes: MOBILE_FALLBACK_MEMORY_BUDGET_BYTES,
            result_budget_bytes: MOBILE_RESULT_BUDGET_BYTES,
            retained_result_handle_limit: NonZeroUsize::new(256).unwrap(),
        }
    }
}

impl Default for RuntimeGovernorConfig {
    fn default() -> Self {
        Self::shared_host()
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RuntimeGovernorLimits {
    pub configured_cpu_slots: NonZeroUsize,
    pub effective_cpu_slots: NonZeroUsize,
    pub foreground_task_limit: NonZeroUsize,
    pub background_task_limit: NonZeroUsize,
    pub blocking_task_limit: NonZeroUsize,
    pub foreground_io_depth: NonZeroUsize,
    pub background_io_depth: NonZeroUsize,
    pub memory_capacity_bytes: u64,
    pub memory_budget_bytes: u64,
    pub result_budget_bytes: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RuntimeTelemetryEventKind {
    Admitted,
    AdmissionWait,
    AdmissionRejected,
    Completed,
    Cancelled,
    DeadlineExceeded,
    ResourcesAdjusted,
    HeadroomDrainWait,
    ResidentGenerationCharged,
}

impl RuntimeTelemetryEventKind {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Admitted => "admitted",
            Self::AdmissionWait => "admission_wait",
            Self::AdmissionRejected => "admission_rejected",
            Self::Completed => "completed",
            Self::Cancelled => "cancelled",
            Self::DeadlineExceeded => "deadline_exceeded",
            Self::ResourcesAdjusted => "resources_adjusted",
            Self::HeadroomDrainWait => "headroom_drain_wait",
            Self::ResidentGenerationCharged => "resident_generation_charged",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RuntimeTelemetryEvent {
    pub kind: RuntimeTelemetryEventKind,
    pub priority: Option<RuntimeWorkPriority>,
    pub work_kind: Option<RuntimeWorkKind>,
    pub admission_code: Option<RuntimeAdmissionCode>,
    pub retryable: Option<bool>,
    pub elapsed_micros: u64,
    /// Owner phase or wait state for [`RuntimeTelemetryEventKind::HeadroomDrainWait`]
    /// (for example `"preparing"`, `"deferred_backoff"`, `"handoff"`, or `"suspended"`).
    pub wait_target: Option<&'static str>,
    /// Remaining microseconds until the caller's wait deadline for
    /// [`RuntimeTelemetryEventKind::HeadroomDrainWait`], or `None` when unbounded
    /// or not applicable.
    pub wait_deadline_remaining_micros: Option<u64>,
}

pub trait RuntimeTelemetrySink: Debug + Send + Sync {
    fn record_runtime(&self, event: RuntimeTelemetryEvent);
}

/// One admitted Background-pool task, from
/// [`RuntimeGovernor::active_background_tasks`].
#[non_exhaustive]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ActiveBackgroundTask {
    /// The request's label (`automatic_checkpoint`, `search_compaction`,
    /// `search_delta`, ...), or its kind's name when unlabeled.
    pub label: &'static str,
    pub kind: RuntimeWorkKind,
    /// When the permit was admitted (monotonic).
    pub started_at: Instant,
    /// How long it has held the permit when the list was taken.
    pub elapsed: Duration,
}

#[derive(Debug, Clone, Copy)]
struct ActiveBackgroundEntry {
    id: u64,
    kind: RuntimeWorkKind,
    label: &'static str,
    started_at: Instant,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RuntimeGovernorSnapshot {
    pub resources: RuntimeResourceSnapshot,
    pub limits: RuntimeGovernorLimits,
    pub active_foreground_tasks: usize,
    pub active_background_tasks: usize,
    pub active_blocking_tasks: usize,
    pub active_cpu_slots: usize,
    pub active_foreground_io_slots: usize,
    pub active_background_io_slots: usize,
    /// Memory admitted to running tasks and what they retain (results,
    /// checkpoint floors, a private checkpoint candidate). It does not include
    /// resident storage state: since #2124 a checkpoint's caught-up tail
    /// leaves it once a store serves that data, and from then on shows only
    /// in the storage pressure snapshot's `delta_bytes`, like
    /// foreground-written delta.
    pub admitted_memory_bytes: u64,
    /// Gauge: bytes currently charged via
    /// [`RuntimeRetainedMemory::charge_resident`] for superseded resident
    /// generations kept alive by live readers (#1855).
    pub superseded_resident_bytes: u64,
    /// Gauge: active [`RuntimeRetainedMemory`] owners currently holding
    /// non-zero superseded resident generation bytes (#1855).
    pub superseded_resident_generations: usize,
    /// Counter: cumulative non-zero
    /// [`RuntimeRetainedMemory::charge_resident`] operations recorded by this
    /// governor (#1855).
    pub superseded_resident_charges: u64,
    pub queued_admission_waiters: usize,
    /// Gauge: queued admission waiters ranked in the Foreground class (#2022).
    pub queued_foreground_waiters: usize,
    /// Gauge: queued admission waiters ranked in the Background class (#2022).
    pub queued_background_waiters: usize,
    pub admissions: u64,
    pub admission_waits: u64,
    /// Counter: Foreground-ranked admission waits recorded (#2022).
    pub foreground_admission_waits: u64,
    /// Counter: Background-ranked admission waits recorded (#2022).
    pub background_admission_waits: u64,
    /// Counter: cumulative microseconds waited by Foreground-ranked callers (#2022).
    pub foreground_admission_wait_micros_total: u64,
    /// Counter: cumulative microseconds waited by Background-ranked callers (#2022).
    pub background_admission_wait_micros_total: u64,
    /// High-water mark: longest Foreground-ranked wait in microseconds (#2022).
    pub foreground_admission_wait_micros_max: u64,
    /// High-water mark: longest Background-ranked wait in microseconds (#2022).
    pub background_admission_wait_micros_max: u64,
    pub admission_rejections: u64,
    pub retryable_admission_rejections: u64,
    pub completions: u64,
    pub cancellations: u64,
    pub deadline_exceeded: u64,
    pub pressure_adjustments: u64,
    pub overcommitted: bool,
    pub resources_pinned: bool,
}

#[derive(Debug, Clone)]
pub struct RuntimeGovernor {
    inner: Arc<RuntimeGovernorInner>,
}

#[derive(Debug)]
struct RuntimeGovernorInner {
    config: RuntimeGovernorConfig,
    storage_io: IoConcurrencyBudget,
    /// Immutable host-owned RSS policy, readable without locking `state`.
    process_memory_policy: Option<ProcessMemoryPolicy>,
    state: Mutex<RuntimeGovernorState>,
    io_available: Condvar,
    resource_detector: Mutex<Option<RuntimeResourceDetector>>,
    /// Present only for governors built by `detect*`: admission keeps their
    /// host snapshot fresh. Caller-supplied snapshots (`new*`) never get one.
    host_refresh: Option<HostRefreshGate>,
    telemetry: RwLock<Option<Arc<dyn RuntimeTelemetrySink>>>,
    /// Fast-path gate avoiding `telemetry` RwLock acquisition when no sink is set.
    has_telemetry: AtomicBool,
    /// Lock-free memory admission and target signal (#2163, #2194):
    /// - bits 0..=1: pressure shift (0 = Normal/Unknown, 1 = Elevated, 2 = Critical)
    /// - bit 2: `process_memory_policy.is_some()`
    /// - bits 3..63: monotonic epoch counting memory refusals and pressure changes
    memory_admission: AtomicU64,
    /// Lock-free count mirroring `state.admission_waiters.len()`.
    queued_waiters: AtomicUsize,
}

/// Bits 0..=1 of [`RuntimeGovernorInner::memory_admission`].
const MEMORY_ADMISSION_PRESSURE_MASK: u64 = 0b11;
const MEMORY_ADMISSION_PRESSURE_CRITICAL: u64 = 2;
/// Bit 2 of [`RuntimeGovernorInner::memory_admission`].
const MEMORY_ADMISSION_HAS_POLICY: u64 = 0b100;
/// One step of the epoch in [`RuntimeGovernorInner::memory_admission`].
const MEMORY_ADMISSION_EPOCH: u64 = 8;

/// Rate gate for re-sampling the host from admission, checked without taking
/// the governor state lock.
#[derive(Debug)]
struct HostRefreshGate {
    origin: Instant,
    interval_nanos: u64,
    /// Nanoseconds after `origin` of the latest host sample or claim.
    last_sample_nanos: AtomicU64,
}

impl HostRefreshGate {
    /// The governor sampled the host while it was being built.
    fn new(interval: Duration) -> Self {
        Self {
            origin: Instant::now(),
            interval_nanos: duration_nanos(interval),
            last_sample_nanos: AtomicU64::new(0),
        }
    }

    fn now_nanos(&self) -> u64 {
        duration_nanos(self.origin.elapsed())
    }

    /// Claims the next host sample once the interval has passed since the
    /// latest one. Concurrent admissions race for a single claim.
    fn try_claim(&self) -> bool {
        let now = self.now_nanos();
        let last = self.last_sample_nanos.load(Ordering::Acquire);
        now.saturating_sub(last) >= self.interval_nanos
            && self
                .last_sample_nanos
                .compare_exchange(last, now.max(last), Ordering::AcqRel, Ordering::Acquire)
                .is_ok()
    }

    /// Records a sample taken outside admission, such as an explicit or
    /// Tokio-adapter refresh, so admission does not repeat it at once.
    fn record_sample(&self) {
        self.last_sample_nanos
            .fetch_max(self.now_nanos(), Ordering::AcqRel);
    }
}

fn duration_nanos(duration: Duration) -> u64 {
    u64::try_from(duration.as_nanos()).unwrap_or(u64::MAX)
}

#[derive(Debug)]
struct RuntimeGovernorState {
    resources: RuntimeResourceSnapshot,
    resources_pinned: bool,
    limits: RuntimeGovernorLimits,
    active_foreground_tasks: usize,
    active_background_tasks: usize,
    active_blocking_tasks: usize,
    active_cpu_slots: usize,
    active_foreground_io_slots: usize,
    active_background_io_slots: usize,
    admitted_memory_bytes: u64,
    superseded_resident_bytes: u64,
    superseded_resident_generations: usize,
    superseded_resident_charges: u64,
    retained_results: RuntimeRetainedResultSnapshot,
    next_admission_waiter_id: u64,
    /// Background-pool permits currently admitted (small: bounded by the
    /// Background task limit), for `active_background_tasks`.
    active_background: Vec<ActiveBackgroundEntry>,
    next_background_task_id: u64,
    admission_waiters: VecDeque<RuntimeAdmissionQueueEntry>,
    foreground_preempts_queued_background: bool,
    admissions: u64,
    admission_waits: u64,
    foreground_admission_waits: u64,
    background_admission_waits: u64,
    foreground_admission_wait_micros_total: u64,
    background_admission_wait_micros_total: u64,
    foreground_admission_wait_micros_max: u64,
    background_admission_wait_micros_max: u64,
    admission_rejections: u64,
    retryable_admission_rejections: u64,
    completions: u64,
    cancellations: u64,
    deadline_exceeded: u64,
    pressure_adjustments: u64,
}

#[derive(Clone)]
struct AdmissionFeedback(Arc<dyn Fn() -> usize + Send + Sync>);

impl std::fmt::Debug for AdmissionFeedback {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("AdmissionFeedback(..)")
    }
}

#[derive(Debug)]
struct RuntimeAdmissionQueueEntry {
    id: u64,
    /// Resource pool of the waiter's requests.
    priority: RuntimeWorkPriority,
    /// Queue order: selection, aging and immediate preemption use the rank.
    rank: RuntimeWorkPriority,
    interactive: bool,
    interactive_overtaken: bool,
    feedback: Option<AdmissionFeedback>,
    enqueued_at: Instant,
    signal: Arc<RuntimeAdmissionSignal>,
    /// A Foreground waiter that a Background waiter was admitted ahead of.
    /// It yields to aged Background waiters at most once (#1947).
    overtaken: bool,
    /// The request of this waiter's latest attempt; `None` before its first.
    last_request: Option<RuntimeWorkRequest>,
}

#[derive(Debug, Default)]
pub(crate) struct RuntimeAdmissionSignal {
    generation: AtomicU64,
    waker: Mutex<Option<Waker>>,
}

impl RuntimeAdmissionSignal {
    pub(crate) fn generation(&self) -> u64 {
        self.generation.load(Ordering::Acquire)
    }

    pub(crate) fn notify(&self) {
        self.generation.fetch_add(1, Ordering::AcqRel);
        let waker = self
            .waker
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .take();
        if let Some(waker) = waker {
            waker.wake();
        }
    }

    pub(crate) fn poll_after(
        &self,
        observed: u64,
        context: &mut std::task::Context<'_>,
    ) -> Poll<()> {
        if self.generation.load(Ordering::Acquire) != observed {
            return Poll::Ready(());
        }
        let mut waker = self
            .waker
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if self.generation.load(Ordering::Acquire) != observed {
            return Poll::Ready(());
        }
        if waker
            .as_ref()
            .is_none_or(|registered| !registered.will_wake(context.waker()))
        {
            *waker = Some(context.waker().clone());
        }
        Poll::Pending
    }
}

#[derive(Debug)]
pub struct RuntimeAdmissionWaiter {
    governor: Arc<RuntimeGovernorInner>,
    id: u64,
    priority: RuntimeWorkPriority,
    rank: RuntimeWorkPriority,
    interactive: bool,
    feedback: bool,
    enqueued_at: Instant,
    signal: Arc<RuntimeAdmissionSignal>,
    observed_generation: u64,
    /// Cleared when removed on admission or non-retryable refusal so `Drop`
    /// skips reacquiring the global state mutex.
    queued: AtomicBool,
}

impl RuntimeAdmissionWaiter {
    pub fn priority(&self) -> RuntimeWorkPriority {
        self.priority
    }

    /// Where this waiter ranks in the queue; never above its pool priority.
    pub fn rank(&self) -> RuntimeWorkPriority {
        self.rank
    }

    /// Returns the one-shot deadline at which aging may change this waiter's
    /// admission order.
    pub fn next_priority_change_at(&self) -> Option<Instant> {
        if self.interactive {
            return None;
        }
        let now = Instant::now();
        let interactive_deadline = self.enqueued_at.checked_add(BACKGROUND_ADMISSION_AGING);
        let feedback_deadlines = (1..=2).filter_map(|interval| {
            self.feedback
                .then(|| {
                    self.enqueued_at
                        .checked_add(FEEDBACK_ADMISSION_AGING * interval)
                })
                .flatten()
        });
        interactive_deadline
            .into_iter()
            .chain(feedback_deadlines)
            .find(|deadline| *deadline > now)
    }

    /// Waits until admission order or resource availability may have changed.
    pub async fn notified(&mut self) {
        let observed = self.observed_generation;
        poll_fn(|context| self.signal.poll_after(observed, context)).await;
        self.observed_generation = self.signal.generation.load(Ordering::Acquire);
    }
}

impl Drop for RuntimeAdmissionWaiter {
    fn drop(&mut self) {
        if !self.queued.load(Ordering::Acquire) {
            return;
        }
        let next = {
            let mut state = mutex_lock(&self.governor.state);
            remove_admission_waiter(&mut state, &self.governor.queued_waiters, self.id)
                .then(|| selected_admission_signal_if_waiting(&state))
                .flatten()
        };
        if let Some(next) = next {
            next.notify();
        }
    }
}

/// Why [`RuntimeGovernor::admit_waiting`] returned without a permit.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RuntimeAdmissionWaitError {
    /// The request was refused: non-retryably, or retryably once the
    /// caller's admission wait ended. `waited` is how long it was queued,
    /// `None` when it was refused on its first attempt.
    Refused {
        error: RuntimeAdmissionError,
        waited: Option<Duration>,
    },
    /// The task was cancelled or its own deadline passed while queued.
    Stopped(RuntimeCancellationReason),
}

impl Display for RuntimeAdmissionWaitError {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> fmt::Result {
        match self {
            Self::Refused { error, waited } => {
                Display::fmt(error, formatter)?;
                match waited {
                    Some(waited) => write!(formatter, ", after {} ms queued", waited.as_millis()),
                    None => Ok(()),
                }
            }
            Self::Stopped(reason) => write!(formatter, "runtime admission wait stopped: {reason}"),
        }
    }
}

impl Error for RuntimeAdmissionWaitError {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        match self {
            Self::Refused { error, .. } => Some(error),
            Self::Stopped(reason) => Some(reason),
        }
    }
}

/// A refused wait is the typed, retryable `RuntimeAdmissionRefused` carrying
/// how long it queued; a stopped wait is `RuntimeTaskStopped`.
impl From<RuntimeAdmissionWaitError> for hawdb_core::HawDBError {
    fn from(error: RuntimeAdmissionWaitError) -> Self {
        match error {
            RuntimeAdmissionWaitError::Refused { error, waited } => {
                Self::RuntimeAdmissionRefused(error.refusal().with_waited(waited))
            }
            RuntimeAdmissionWaitError::Stopped(reason) => Self::RuntimeTaskStopped(reason),
        }
    }
}

/// Wakes a thread parked in [`RuntimeGovernor::admit_waiting`].
struct ThreadUnparker(std::thread::Thread);

impl std::task::Wake for ThreadUnparker {
    fn wake(self: Arc<Self>) {
        self.0.unpark();
    }

    fn wake_by_ref(self: &Arc<Self>) {
        self.0.unpark();
    }
}

#[derive(Debug)]
pub struct RuntimePermit {
    governor: Arc<RuntimeGovernorInner>,
    request: RuntimeWorkRequest,
    executor_thread_limit: NonZeroUsize,
    io_wave_controller: OnceLock<Arc<dyn RuntimeIoWaveController>>,
    process_memory_reservation: Option<ProcessMemoryReservation>,
    memory_controller: Option<Arc<working_memory::GovernorMemoryController>>,
    maintenance_memory: Option<Arc<working_memory::GovernorMemoryController>>,
    memory_target: OnceLock<Arc<memory_target::GovernorMemoryTarget>>,
    /// This permit's entry in the governor's active Background tasks.
    background_task: Option<u64>,
    released: bool,
}

#[derive(Debug)]
struct ZeroSlotIoWaveController;

impl RuntimeIoWaveController for ZeroSlotIoWaveController {
    fn try_acquire(
        &self,
        slots: NonZeroUsize,
        _context: &RuntimeTaskContext,
    ) -> Result<Option<Box<dyn RuntimeIoWavePermit>>, RuntimeIoWaveError> {
        Err(RuntimeIoWaveError::ReservationExceeded {
            requested_slots: slots.get(),
            reserved_slots: 0,
        })
    }

    fn acquire(
        &self,
        slots: NonZeroUsize,
        _context: &RuntimeTaskContext,
    ) -> Result<Box<dyn RuntimeIoWavePermit>, RuntimeIoWaveError> {
        Err(RuntimeIoWaveError::ReservationExceeded {
            requested_slots: slots.get(),
            reserved_slots: 0,
        })
    }
}

fn zero_slot_io_wave_controller() -> Arc<dyn RuntimeIoWaveController> {
    static CONTROLLER: OnceLock<Arc<dyn RuntimeIoWaveController>> = OnceLock::new();
    Arc::clone(CONTROLLER.get_or_init(|| Arc::new(ZeroSlotIoWaveController)))
}

#[derive(Debug)]
struct GovernorIoWaveController {
    governor: Arc<RuntimeGovernorInner>,
    priority: RuntimeWorkPriority,
    reserved_slots: usize,
    reservation_scope: RuntimeIoReservationScope,
    task_reservation: Option<Arc<TaskIoReservation>>,
}

#[derive(Debug)]
struct GovernorIoWavePermit {
    governor: Arc<RuntimeGovernorInner>,
    priority: RuntimeWorkPriority,
    slots: usize,
}

#[derive(Debug)]
struct TaskIoReservation {
    active_slots: Mutex<usize>,
    available: Condvar,
}

#[derive(Debug)]
struct TaskReservedIoWavePermit {
    reservation: Arc<TaskIoReservation>,
    slots: usize,
}

impl RuntimeGovernor {
    /// Whether both handles charge the same live budget, even when distinct
    /// governors have identical limits and usage.
    pub fn same_instance(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.inner, &other.inner)
    }

    pub fn new(
        config: RuntimeGovernorConfig,
        resources: RuntimeResourceSnapshot,
        storage_io: IoConcurrencyBudget,
    ) -> Self {
        Self::new_inner(config, resources, storage_io, None)
    }

    /// Creates a governor governed by a host-owned, shareable RSS policy.
    ///
    /// The host must update the policy at its selected refresh cadence before
    /// admission. This constructor does not capture RSS or create a polling
    /// task, so callers retain ownership of process-wide sampling policy.
    pub fn new_with_process_memory_policy(
        config: RuntimeGovernorConfig,
        resources: RuntimeResourceSnapshot,
        storage_io: IoConcurrencyBudget,
        process_memory_policy: ProcessMemoryPolicy,
    ) -> Self {
        Self::new_inner(config, resources, storage_io, Some(process_memory_policy))
    }

    fn new_inner(
        config: RuntimeGovernorConfig,
        resources: RuntimeResourceSnapshot,
        storage_io: IoConcurrencyBudget,
        process_memory_policy: Option<ProcessMemoryPolicy>,
    ) -> Self {
        Self::with_host(config, resources, storage_io, process_memory_policy, None)
    }

    fn with_host(
        config: RuntimeGovernorConfig,
        resources: RuntimeResourceSnapshot,
        storage_io: IoConcurrencyBudget,
        process_memory_policy: Option<ProcessMemoryPolicy>,
        host: Option<(RuntimeResourceDetector, Duration)>,
    ) -> Self {
        let (resource_detector, host_refresh) = match host {
            Some((detector, interval)) => (Some(detector), Some(HostRefreshGate::new(interval))),
            None => (None, None),
        };
        let limits = derive_limits(config, resources, storage_io, 0);
        let initial_memory_admission = memory_admission_pressure_bits(resources.memory.pressure)
            | if process_memory_policy.is_some() {
                MEMORY_ADMISSION_HAS_POLICY
            } else {
                0
            };
        let governor = Self {
            inner: Arc::new(RuntimeGovernorInner {
                config,
                storage_io,
                process_memory_policy: process_memory_policy.clone(),
                state: Mutex::new(RuntimeGovernorState {
                    resources,
                    resources_pinned: false,
                    limits,
                    active_foreground_tasks: 0,
                    active_background_tasks: 0,
                    active_blocking_tasks: 0,
                    active_cpu_slots: 0,
                    active_foreground_io_slots: 0,
                    active_background_io_slots: 0,
                    admitted_memory_bytes: 0,
                    superseded_resident_bytes: 0,
                    superseded_resident_generations: 0,
                    superseded_resident_charges: 0,
                    retained_results: RuntimeRetainedResultSnapshot::default(),
                    next_admission_waiter_id: 1,
                    active_background: Vec::new(),
                    next_background_task_id: 1,
                    admission_waiters: VecDeque::new(),
                    foreground_preempts_queued_background: false,
                    admissions: 0,
                    admission_waits: 0,
                    foreground_admission_waits: 0,
                    background_admission_waits: 0,
                    foreground_admission_wait_micros_total: 0,
                    background_admission_wait_micros_total: 0,
                    foreground_admission_wait_micros_max: 0,
                    background_admission_wait_micros_max: 0,
                    admission_rejections: 0,
                    retryable_admission_rejections: 0,
                    completions: 0,
                    cancellations: 0,
                    deadline_exceeded: 0,
                    pressure_adjustments: 0,
                }),
                io_available: Condvar::new(),
                resource_detector: Mutex::new(resource_detector),
                host_refresh,
                telemetry: RwLock::new(None),
                has_telemetry: AtomicBool::new(false),
                memory_admission: AtomicU64::new(initial_memory_admission),
                queued_waiters: AtomicUsize::new(0),
            }),
        };
        if let Some(process_memory_policy) = process_memory_policy {
            let notifier: Arc<dyn ProcessMemoryPolicyNotifier> = governor.inner.clone();
            process_memory_policy.register_notifier(Arc::downgrade(&notifier));
        }
        governor
    }

    /// Detects host resources and keeps them fresh: unless pinned, admission
    /// re-samples the host at most once per second, so memory pressure that
    /// starts or clears after construction is seen without an explicit
    /// `refresh_from_host`.
    pub fn detect(config: RuntimeGovernorConfig, storage_io: IoConcurrencyBudget) -> Self {
        Self::detect_inner(
            config,
            storage_io,
            None,
            RuntimeResourceDetector::new(),
            ADMISSION_HOST_REFRESH_INTERVAL,
        )
    }

    /// Like `detect`, with a caller-owned RSS policy attached. Admission
    /// re-samples host resources, never process RSS.
    pub fn detect_with_process_memory_policy(
        config: RuntimeGovernorConfig,
        storage_io: IoConcurrencyBudget,
        process_memory_policy: ProcessMemoryPolicy,
    ) -> Self {
        Self::detect_inner(
            config,
            storage_io,
            Some(process_memory_policy),
            RuntimeResourceDetector::new(),
            ADMISSION_HOST_REFRESH_INTERVAL,
        )
    }

    fn detect_inner(
        config: RuntimeGovernorConfig,
        storage_io: IoConcurrencyBudget,
        process_memory_policy: Option<ProcessMemoryPolicy>,
        mut detector: RuntimeResourceDetector,
        refresh_interval: Duration,
    ) -> Self {
        let resources = detector.detect();
        Self::with_host(
            config,
            resources,
            storage_io,
            process_memory_policy,
            Some((detector, refresh_interval)),
        )
    }

    /// Lets immediate (non-queued) Foreground requests take free capacity
    /// ahead of queued Background waiters even after those have aged.
    ///
    /// Off by default: a Background waiter queued for 100 ms then blocks every
    /// later immediate request with a retryable `QueuedAhead` until it is
    /// admitted, so a stream of small requests cannot starve it. A host whose
    /// immediate Foreground requests (user operations) must never be refused
    /// because Background work is queued can enable this. Queued Background
    /// work (for example a replay writer that waits) is then admitted only
    /// when capacity is free of immediate Foreground work; it still precedes
    /// every immediate Background request and, once aged, Foreground waiters.
    pub fn set_foreground_preempts_queued_background(&self, enabled: bool) {
        mutex_lock(&self.inner.state).foreground_preempts_queued_background = enabled;
    }

    pub fn set_telemetry_sink(&self, telemetry: Option<Arc<dyn RuntimeTelemetrySink>>) {
        let mut guard = write_lock(&self.inner.telemetry);
        let present = telemetry.is_some();
        *guard = telemetry;
        self.inner.has_telemetry.store(present, Ordering::Release);
    }

    /// Returns the immutable configured result memory budget without locking.
    pub fn result_budget_bytes(&self) -> u64 {
        self.inner.config.result_budget_bytes
    }

    pub fn try_admit(
        &self,
        request: RuntimeWorkRequest,
    ) -> Result<RuntimePermit, RuntimeAdmissionError> {
        self.try_admit_inner(None, request, request.priority)
    }

    /// Like [`Self::try_admit`] for a request whose queue rank is lower than
    /// its pool priority (#1947): a Background-ranked immediate request never
    /// preempts a queued Background-ranked waiter.
    pub fn try_admit_ranked(
        &self,
        request: RuntimeWorkRequest,
        rank: RuntimeWorkPriority,
    ) -> Result<RuntimePermit, RuntimeAdmissionError> {
        self.try_admit_inner(None, request, request.priority.lowered_by(rank))
    }

    /// The queue rank a task's admission takes: `priority` lowered by the
    /// context's queue priority and its admission priority.
    pub fn effective_queue_rank(
        priority: RuntimeWorkPriority,
        context: &RuntimeTaskContext,
    ) -> RuntimeWorkPriority {
        priority
            .lowered_by(context.admission_queue_priority())
            .lowered_by(context.admission_priority())
    }

    /// Joins the priority-aware admission queue before attempting admission.
    pub fn admission_waiter(&self, priority: RuntimeWorkPriority) -> RuntimeAdmissionWaiter {
        self.admission_waiter_ranked(priority, priority)
    }

    /// Joins the queue at `rank` while admitting requests from the `priority`
    /// resource pool (#1947). The rank is never above the pool priority. A
    /// Foreground-pool request ranked `Background` is ordered like Background
    /// work but never holds the Background pool that maintenance needs.
    pub fn admission_waiter_ranked(
        &self,
        priority: RuntimeWorkPriority,
        rank: RuntimeWorkPriority,
    ) -> RuntimeAdmissionWaiter {
        self.admission_waiter_with_interactive(priority, rank, false, None)
    }

    /// Joins the existing foreground resource pool with an interactive queue
    /// preference. Older ordinary foreground work can still age ahead.
    #[doc(hidden)]
    pub fn admission_waiter_interactive(
        &self,
        priority: RuntimeWorkPriority,
        rank: RuntimeWorkPriority,
    ) -> RuntimeAdmissionWaiter {
        self.admission_waiter_with_interactive(priority, rank, true, None)
    }

    /// Orders ordinary foreground waiters using live scheduler feedback.
    #[doc(hidden)]
    pub fn admission_waiter_feedback(
        &self,
        priority: RuntimeWorkPriority,
        rank: RuntimeWorkPriority,
        feedback: Arc<dyn Fn() -> usize + Send + Sync>,
    ) -> RuntimeAdmissionWaiter {
        self.admission_waiter_with_interactive(
            priority,
            rank,
            false,
            Some(AdmissionFeedback(feedback)),
        )
    }

    fn admission_waiter_with_interactive(
        &self,
        priority: RuntimeWorkPriority,
        rank: RuntimeWorkPriority,
        interactive: bool,
        feedback: Option<AdmissionFeedback>,
    ) -> RuntimeAdmissionWaiter {
        let rank = priority.lowered_by(rank);
        let interactive = interactive && rank == RuntimeWorkPriority::Foreground;
        let feedback = (rank == RuntimeWorkPriority::Foreground)
            .then_some(feedback)
            .flatten();
        let signal = Arc::new(RuntimeAdmissionSignal::default());
        let enqueued_at = Instant::now();
        let id = {
            let mut state = mutex_lock(&self.inner.state);
            let id = state.next_admission_waiter_id;
            state.next_admission_waiter_id = state.next_admission_waiter_id.wrapping_add(1).max(1);
            state
                .admission_waiters
                .push_back(RuntimeAdmissionQueueEntry {
                    id,
                    priority,
                    rank,
                    interactive,
                    interactive_overtaken: false,
                    feedback: feedback.clone(),
                    enqueued_at,
                    signal: Arc::clone(&signal),
                    overtaken: false,
                    last_request: None,
                });
            self.inner
                .queued_waiters
                .store(state.admission_waiters.len(), Ordering::Release);
            id
        };
        RuntimeAdmissionWaiter {
            governor: Arc::clone(&self.inner),
            id,
            priority,
            rank,
            interactive,
            feedback: feedback.is_some(),
            enqueued_at,
            signal,
            observed_generation: 0,
            queued: AtomicBool::new(true),
        }
    }

    /// Attempts admission for the currently selected queued waiter.
    ///
    /// Re-negotiated requests must preserve the priority used to create the waiter.
    pub fn try_admit_waiter(
        &self,
        waiter: &RuntimeAdmissionWaiter,
        request: RuntimeWorkRequest,
    ) -> Result<RuntimePermit, RuntimeAdmissionError> {
        if !Arc::ptr_eq(&self.inner, &waiter.governor) {
            return Err(admission_error_value(
                RuntimeAdmissionCode::QueuedAhead,
                1,
                0,
                false,
            ));
        }
        self.try_admit_inner(Some(waiter), request, waiter.rank)
    }

    fn try_admit_inner(
        &self,
        waiter: Option<&RuntimeAdmissionWaiter>,
        request: RuntimeWorkRequest,
        rank: RuntimeWorkPriority,
    ) -> Result<RuntimePermit, RuntimeAdmissionError> {
        self.try_admit_core(waiter, request, rank, false, true)
            .expect("recording mode always yields a result")
    }

    /// Uncontended immediate fast path for `admit_waiting_inner`. Returns `None`
    /// without recording a retryable rejection when the caller should fall back
    /// to enqueuing a waiter, preserving exact counters, telemetry, and fairness.
    fn try_admit_fast_for_waiting(
        &self,
        request: RuntimeWorkRequest,
        rank: RuntimeWorkPriority,
        beside: bool,
    ) -> Option<Result<RuntimePermit, RuntimeAdmissionError>> {
        self.try_admit_core(None, request, rank, !beside, false)
    }

    fn try_admit_core(
        &self,
        waiter: Option<&RuntimeAdmissionWaiter>,
        request: RuntimeWorkRequest,
        rank: RuntimeWorkPriority,
        require_empty_queue: bool,
        record_retryable_rejection: bool,
    ) -> Option<Result<RuntimePermit, RuntimeAdmissionError>> {
        self.refresh_from_host_if_due();
        let (result, next) = {
            let mut state = mutex_lock(&self.inner.state);
            if require_empty_queue && !state.admission_waiters.is_empty() {
                return None;
            }
            if let Some(waiter) = waiter
                && let Some(entry) = state
                    .admission_waiters
                    .iter_mut()
                    .find(|entry| entry.id == waiter.id)
            {
                entry.last_request = Some(request);
            }
            let queue_error = admission_queue_error(
                &state,
                self.inner.process_memory_policy.as_ref(),
                waiter,
                request,
                rank,
            );
            let resource_error = admission_error(&state, request);
            let process_memory_capacity_error = self
                .inner
                .process_memory_policy
                .as_ref()
                .filter(|policy| request.exceeds_memory_capacity(policy.resident_limit_bytes()))
                .map(|policy| {
                    admission_error_value(
                        RuntimeAdmissionCode::MemorySaturated,
                        request.minimum_memory_capacity_bytes(),
                        policy.resident_limit_bytes(),
                        false,
                    )
                });
            let mut error = resource_error
                .filter(|error| !error.is_retryable())
                .or(process_memory_capacity_error)
                .or(queue_error)
                .or(resource_error);
            let mut process_memory_reservation = None;
            if error.is_none()
                && let Some(process_memory_policy) = &self.inner.process_memory_policy
            {
                match process_memory_policy.try_reserve(request.reserved_memory_bytes()) {
                    Ok(reservation) => process_memory_reservation = Some(reservation),
                    Err(process_memory_error) => {
                        error = Some(RuntimeAdmissionError {
                            code: match process_memory_error.code {
                                ProcessMemoryAdmissionCode::SampleUnavailable => {
                                    RuntimeAdmissionCode::MemoryPressure
                                }
                                ProcessMemoryAdmissionCode::ResidentLimitExceeded => {
                                    RuntimeAdmissionCode::MemorySaturated
                                }
                            },
                            requested: process_memory_error.requested,
                            available: process_memory_error.available,
                            retryable: process_memory_error.retryable,
                        });
                    }
                }
            }
            match error {
                Some(error) => {
                    if error.is_retryable() && !record_retryable_rejection {
                        return None;
                    }
                    if matches!(
                        error.code,
                        RuntimeAdmissionCode::MemorySaturated
                            | RuntimeAdmissionCode::MemoryPressure
                    ) {
                        self.inner.note_memory_refusal();
                    }
                    if error.is_retryable() {
                        state.retryable_admission_rejections =
                            state.retryable_admission_rejections.saturating_add(1);
                    } else {
                        state.admission_rejections = state.admission_rejections.saturating_add(1);
                    }
                    if !error.is_retryable()
                        && let Some(waiter) = waiter
                    {
                        remove_admission_waiter(&mut state, &self.inner.queued_waiters, waiter.id);
                        waiter.queued.store(false, Ordering::Release);
                    }
                    let next = (!error.is_retryable())
                        .then(|| selected_admission_signal_if_waiting(&state))
                        .flatten();
                    (Err(error), next)
                }
                None => {
                    if let Some(waiter) = waiter {
                        remove_admission_waiter(&mut state, &self.inner.queued_waiters, waiter.id);
                        waiter.queued.store(false, Ordering::Release);
                        if waiter.rank == RuntimeWorkPriority::Foreground
                            && !waiter.interactive
                            && Instant::now().saturating_duration_since(waiter.enqueued_at)
                                >= BACKGROUND_ADMISSION_AGING
                        {
                            for entry in &mut state.admission_waiters {
                                if entry.interactive {
                                    entry.interactive_overtaken = true;
                                }
                            }
                        }
                        // A queued Background waiter is admitted only when
                        // selected, so every Foreground waiter still queued
                        // was just overtaken by an aged Background waiter.
                        if waiter.rank == RuntimeWorkPriority::Background {
                            for entry in &mut state.admission_waiters {
                                if entry.rank == RuntimeWorkPriority::Foreground {
                                    entry.overtaken = true;
                                }
                            }
                        }
                    }
                    let executor_thread_limit = state.limits.effective_cpu_slots;
                    reserve(&mut state, request);
                    state.admissions = state.admissions.saturating_add(1);
                    let background_task = (request.priority == RuntimeWorkPriority::Background)
                        .then(|| {
                            let id = state.next_background_task_id;
                            state.next_background_task_id = id.wrapping_add(1);
                            state.active_background.push(ActiveBackgroundEntry {
                                id,
                                kind: request.kind,
                                label: request.label_or_kind(),
                                started_at: Instant::now(),
                            });
                            id
                        });
                    let governor = Arc::clone(&self.inner);
                    let (memory_controller, process_memory_reservation) = if request.priority
                        == RuntimeWorkPriority::Background
                        && request.kind == RuntimeWorkKind::Maintenance
                    {
                        (
                            Some(Arc::new(working_memory::GovernorMemoryController::new(
                                governor.clone(),
                                request,
                                process_memory_reservation,
                            ))),
                            None,
                        )
                    } else {
                        (None, process_memory_reservation)
                    };
                    (
                        Ok(RuntimePermit {
                            governor,
                            request,
                            executor_thread_limit,
                            memory_target: OnceLock::new(),
                            io_wave_controller: OnceLock::new(),
                            process_memory_reservation,
                            memory_controller,
                            maintenance_memory: None,
                            background_task,
                            released: false,
                        }),
                        waiter
                            .is_some()
                            .then(|| selected_admission_signal_if_waiting(&state))
                            .flatten(),
                    )
                }
            }
        };
        if let Some(next) = next {
            next.notify();
        }
        match &result {
            Ok(_) => self.inner.record(RuntimeTelemetryEvent {
                kind: RuntimeTelemetryEventKind::Admitted,
                priority: Some(request.priority),
                work_kind: Some(request.kind),
                admission_code: None,
                retryable: None,
                elapsed_micros: 0,
                wait_target: None,
                wait_deadline_remaining_micros: None,
            }),
            Err(error) => self.inner.record(RuntimeTelemetryEvent {
                kind: RuntimeTelemetryEventKind::AdmissionRejected,
                priority: Some(request.priority),
                work_kind: Some(request.kind),
                admission_code: Some(error.code),
                retryable: Some(error.retryable),
                elapsed_micros: 0,
                wait_target: None,
                wait_deadline_remaining_micros: None,
            }),
        }
        Some(result)
    }

    /// Admits `request` for a synchronous caller, waiting in the
    /// priority-ordered admission queue instead of refusing at once.
    ///
    /// This is the blocking counterpart of the Tokio adapter's admission loop.
    /// The calling thread parks between attempts and is woken by the queue's
    /// admission signal (a permit release, a departing waiter, a memory policy
    /// change), by `context` cancellation, at the background aging boundary,
    /// or at a bounded re-check interval. It returns
    /// [`RuntimeAdmissionWaitError::Refused`] with the last retryable refusal
    /// and the time spent queued once `wait_until` passes (`None` waits
    /// without an admission deadline), a non-retryable refusal at once, and
    /// [`RuntimeAdmissionWaitError::Stopped`] when `context` is cancelled or
    /// its own deadline passes. Each granted admission is recorded, with its
    /// queued time, in the context's admission trace, if any. Callers must not
    /// hold locks that a permit holder needs to finish while they wait here.
    pub fn admit_waiting(
        &self,
        request: RuntimeWorkRequest,
        context: &RuntimeTaskContext,
        wait_until: Option<Instant>,
    ) -> Result<RuntimePermit, RuntimeAdmissionWaitError> {
        self.admit_waiting_inner(request, context, wait_until, false)
    }

    /// [`Self::admit_waiting`] whose every attempt may also take capacity
    /// the way an immediate request does: past a selected waiter it does not
    /// compete with (#1947). Its own queue entry still makes immediate
    /// requests that compete with it yield (`queued_ahead`) once it is
    /// selected, and it stays FIFO behind earlier waiters short of the same
    /// resource. For maintenance that previously retried immediately and must
    /// keep progressing beside waiters short of capacity it never uses (the
    /// automatic checkpoint owner).
    pub fn admit_waiting_beside(
        &self,
        request: RuntimeWorkRequest,
        context: &RuntimeTaskContext,
        wait_until: Option<Instant>,
    ) -> Result<RuntimePermit, RuntimeAdmissionWaitError> {
        self.admit_waiting_inner(request, context, wait_until, true)
    }

    fn admit_waiting_inner(
        &self,
        request: RuntimeWorkRequest,
        context: &RuntimeTaskContext,
        wait_until: Option<Instant>,
        beside: bool,
    ) -> Result<RuntimePermit, RuntimeAdmissionWaitError> {
        if let Err(reason) = context.checkpoint() {
            self.record_cancellation(reason);
            return Err(RuntimeAdmissionWaitError::Stopped(reason));
        }
        let rank = Self::effective_queue_rank(request.priority, context);
        if let Some(attempt) = self.try_admit_fast_for_waiting(request, rank, beside) {
            return match attempt {
                Ok(permit) => {
                    context.record_admission(Duration::ZERO);
                    Ok(permit)
                }
                Err(error) => Err(RuntimeAdmissionWaitError::Refused {
                    error,
                    waited: None,
                }),
            };
        }
        let started = Instant::now();
        let waker = Waker::from(Arc::new(ThreadUnparker(std::thread::current())));
        let mut task = std::task::Context::from_waker(&waker);
        let mut waiter = self.admission_waiter_ranked(request.priority, rank);
        let mut waited: Option<(Instant, RuntimeAdmissionCode)> = None;
        // Records a completed wait and returns how long the caller queued.
        let finish = |waited: Option<(Instant, RuntimeAdmissionCode)>| {
            waited.map(|(_, code)| {
                let queued = started.elapsed();
                let elapsed = u64::try_from(queued.as_micros()).unwrap_or(u64::MAX);
                self.record_admission_wait_ranked(request, waiter.rank, code, elapsed);
                queued
            })
        };
        loop {
            if let Err(reason) = context.checkpoint() {
                finish(waited);
                self.record_cancellation(reason);
                return Err(RuntimeAdmissionWaitError::Stopped(reason));
            }
            let attempt = match self.try_admit_waiter(&waiter, request) {
                Err(error)
                    if beside
                        && error.is_retryable()
                        && error.code == RuntimeAdmissionCode::QueuedAhead =>
                {
                    // Not selected: proceed like an immediate request when
                    // that does not compete with the selected waiter.
                    self.try_admit_inner(None, request, waiter.rank)
                        .map_err(|immediate| {
                            if immediate.is_retryable() {
                                error
                            } else {
                                immediate
                            }
                        })
                }
                attempt => attempt,
            };
            let refusal = match attempt {
                Ok(permit) => {
                    context.record_admission(finish(waited).unwrap_or_default());
                    return Ok(permit);
                }
                Err(error) if !error.is_retryable() => {
                    let waited = finish(waited);
                    return Err(RuntimeAdmissionWaitError::Refused { error, waited });
                }
                Err(error) => error,
            };
            waited.get_or_insert((Instant::now(), refusal.code));
            let now = Instant::now();
            if wait_until.is_some_and(|deadline| now >= deadline) {
                let waited = finish(waited);
                return Err(RuntimeAdmissionWaitError::Refused {
                    error: refusal,
                    waited,
                });
            }
            let wake_at = [
                wait_until,
                context.deadline(),
                waiter.next_priority_change_at(),
                now.checked_add(BLOCKING_ADMISSION_RECHECK_INTERVAL),
            ]
            .into_iter()
            .flatten()
            .min();
            {
                // Register with both wake sources before parking. A signal
                // raised after the refusal above advanced the generation past
                // the observed value, so `poll_after` is ready and the thread
                // retries instead of parking: no wake-up is lost.
                let mut cancelled = std::pin::pin!(context.cancellation().cancelled());
                let cancelled = std::future::Future::poll(cancelled.as_mut(), &mut task).is_ready();
                if !cancelled
                    && waiter
                        .signal
                        .poll_after(waiter.observed_generation, &mut task)
                        .is_pending()
                {
                    match wake_at {
                        Some(wake_at) => std::thread::park_timeout(
                            wake_at.saturating_duration_since(Instant::now()),
                        ),
                        None => std::thread::park(),
                    }
                }
            }
            waiter.observed_generation = waiter.signal.generation.load(Ordering::Acquire);
        }
    }

    pub fn record_admission_wait(
        &self,
        request: RuntimeWorkRequest,
        code: RuntimeAdmissionCode,
        elapsed_micros: u64,
    ) {
        self.record_admission_wait_ranked(request, request.priority, code, elapsed_micros);
    }

    fn record_admission_wait_ranked(
        &self,
        request: RuntimeWorkRequest,
        rank: RuntimeWorkPriority,
        code: RuntimeAdmissionCode,
        elapsed_micros: u64,
    ) {
        {
            let mut state = mutex_lock(&self.inner.state);
            state.admission_waits = state.admission_waits.saturating_add(1);
            match rank {
                RuntimeWorkPriority::Foreground => {
                    state.foreground_admission_waits =
                        state.foreground_admission_waits.saturating_add(1);
                    state.foreground_admission_wait_micros_total = state
                        .foreground_admission_wait_micros_total
                        .saturating_add(elapsed_micros);
                    state.foreground_admission_wait_micros_max = state
                        .foreground_admission_wait_micros_max
                        .max(elapsed_micros);
                }
                RuntimeWorkPriority::Background => {
                    state.background_admission_waits =
                        state.background_admission_waits.saturating_add(1);
                    state.background_admission_wait_micros_total = state
                        .background_admission_wait_micros_total
                        .saturating_add(elapsed_micros);
                    state.background_admission_wait_micros_max = state
                        .background_admission_wait_micros_max
                        .max(elapsed_micros);
                }
            }
        }
        self.inner.record(RuntimeTelemetryEvent {
            kind: RuntimeTelemetryEventKind::AdmissionWait,
            priority: Some(request.priority),
            work_kind: Some(request.kind),
            admission_code: Some(code),
            retryable: Some(true),
            elapsed_micros,
            wait_target: None,
            wait_deadline_remaining_micros: None,
        });
    }

    pub fn record_cancellation(&self, reason: RuntimeCancellationReason) {
        {
            let mut state = mutex_lock(&self.inner.state);
            match reason {
                RuntimeCancellationReason::Cancelled
                | RuntimeCancellationReason::ResourceExhausted => {
                    state.cancellations = state.cancellations.saturating_add(1);
                }
                RuntimeCancellationReason::DeadlineExceeded => {
                    state.deadline_exceeded = state.deadline_exceeded.saturating_add(1);
                }
            }
        }
        self.inner.record(RuntimeTelemetryEvent {
            kind: match reason {
                RuntimeCancellationReason::Cancelled
                | RuntimeCancellationReason::ResourceExhausted => {
                    RuntimeTelemetryEventKind::Cancelled
                }
                RuntimeCancellationReason::DeadlineExceeded => {
                    RuntimeTelemetryEventKind::DeadlineExceeded
                }
            },
            priority: None,
            work_kind: None,
            admission_code: None,
            retryable: None,
            elapsed_micros: 0,
            wait_target: None,
            wait_deadline_remaining_micros: None,
        });
    }

    /// Pin the current resource snapshot: later `refresh_from_host` calls
    /// become no-ops so a caller-supplied snapshot cannot be clobbered by
    /// periodic background detection. Explicit `update_resources` calls
    /// still apply and keep the pin.
    pub fn pin_resources(&self) {
        mutex_lock(&self.inner.state).resources_pinned = true;
    }

    /// Keeps a host-detected governor's snapshot fresh for admission without
    /// a Tokio adapter or explicit refresh: synchronous callers that retry a
    /// `memory_pressure` refusal unchanged see recovery, and new pressure is
    /// seen too. The host is sampled outside the state lock.
    fn refresh_from_host_if_due(&self) {
        if self
            .inner
            .host_refresh
            .as_ref()
            .is_some_and(HostRefreshGate::try_claim)
        {
            self.refresh_from_host();
        }
    }

    /// Refreshes host/cgroup resources only on governors created with
    /// automatic host probing (`detect*`) and not pinned. Governors built
    /// with an explicit snapshot (`new*`) are left untouched (#1855).
    pub fn refresh_from_host_if_enabled(&self) -> bool {
        if self.inner.host_refresh.is_none() {
            return false;
        }
        self.refresh_from_host()
    }

    pub fn refresh_from_host(&self) -> bool {
        if mutex_lock(&self.inner.state).resources_pinned {
            return false;
        }
        if let Some(gate) = &self.inner.host_refresh {
            gate.record_sample();
        }
        let resources = mutex_lock(&self.inner.resource_detector)
            .get_or_insert_with(RuntimeResourceDetector::new)
            .detect();
        if mutex_lock(&self.inner.state).resources_pinned {
            return false;
        }
        self.update_resources(resources)
    }

    pub fn update_resources(&self, resources: RuntimeResourceSnapshot) -> bool {
        let (changed, next) = {
            let mut state = mutex_lock(&self.inner.state);
            let limits = derive_limits(
                self.inner.config,
                resources,
                self.inner.storage_io,
                state.admitted_memory_bytes,
            );
            let changed = state.resources != resources || state.limits != limits;
            if state.resources.memory.pressure != resources.memory.pressure {
                self.inner.note_memory_pressure(resources.memory.pressure);
            }
            state.resources = resources;
            state.limits = limits;
            if changed {
                state.pressure_adjustments = state.pressure_adjustments.saturating_add(1);
            }
            let next = changed
                .then(|| selected_admission_signal_if_waiting(&state))
                .flatten();
            (changed, next)
        };
        if changed {
            self.inner.record(RuntimeTelemetryEvent {
                kind: RuntimeTelemetryEventKind::ResourcesAdjusted,
                priority: None,
                work_kind: None,
                admission_code: None,
                retryable: None,
                elapsed_micros: 0,
                wait_target: None,
                wait_deadline_remaining_micros: None,
            });
            if let Some(next) = next {
                next.notify();
            }
        }
        changed
    }

    /// The Background-pool tasks admitted right now, oldest first: who holds
    /// the Background slots. Read-only; it never affects admission. A paused
    /// maintenance owner holds no permit and is not listed.
    pub fn active_background_tasks(&self) -> Vec<ActiveBackgroundTask> {
        let now = Instant::now();
        let mut tasks = {
            let state = mutex_lock(&self.inner.state);
            state
                .active_background
                .iter()
                .map(|entry| ActiveBackgroundTask {
                    label: entry.label,
                    kind: entry.kind,
                    started_at: entry.started_at,
                    elapsed: now.saturating_duration_since(entry.started_at),
                })
                .collect::<Vec<_>>()
        };
        tasks.sort_by_key(|task| task.started_at);
        tasks
    }

    pub fn snapshot(&self) -> RuntimeGovernorSnapshot {
        let state = mutex_lock(&self.inner.state);
        let mut queued_foreground_waiters = 0usize;
        let mut queued_background_waiters = 0usize;
        for entry in &state.admission_waiters {
            match entry.rank {
                RuntimeWorkPriority::Foreground => queued_foreground_waiters += 1,
                RuntimeWorkPriority::Background => queued_background_waiters += 1,
            }
        }
        RuntimeGovernorSnapshot {
            resources: state.resources,
            limits: state.limits,
            active_foreground_tasks: state.active_foreground_tasks,
            active_background_tasks: state.active_background_tasks,
            active_blocking_tasks: state.active_blocking_tasks,
            active_cpu_slots: state.active_cpu_slots,
            active_foreground_io_slots: state.active_foreground_io_slots,
            active_background_io_slots: state.active_background_io_slots,
            admitted_memory_bytes: state.admitted_memory_bytes,
            superseded_resident_bytes: state.superseded_resident_bytes,
            superseded_resident_generations: state.superseded_resident_generations,
            superseded_resident_charges: state.superseded_resident_charges,
            queued_admission_waiters: state.admission_waiters.len(),
            queued_foreground_waiters,
            queued_background_waiters,
            admissions: state.admissions,
            admission_waits: state.admission_waits,
            foreground_admission_waits: state.foreground_admission_waits,
            background_admission_waits: state.background_admission_waits,
            foreground_admission_wait_micros_total: state.foreground_admission_wait_micros_total,
            background_admission_wait_micros_total: state.background_admission_wait_micros_total,
            foreground_admission_wait_micros_max: state.foreground_admission_wait_micros_max,
            background_admission_wait_micros_max: state.background_admission_wait_micros_max,
            admission_rejections: state.admission_rejections,
            retryable_admission_rejections: state.retryable_admission_rejections,
            completions: state.completions,
            cancellations: state.cancellations,
            deadline_exceeded: state.deadline_exceeded,
            pressure_adjustments: state.pressure_adjustments,
            overcommitted: is_overcommitted(&state),
            resources_pinned: state.resources_pinned,
        }
    }

    /// Lock-free check for whether any caller is currently queued waiting
    /// on this governor's admission queue.
    pub fn has_queued_waiters(&self) -> bool {
        self.inner.queued_waiters.load(Ordering::Acquire) > 0
    }

    /// Returns whether any queued waiter currently contends on execution
    /// capacity (`Background` task slot, blocking task slot, CPU slots, or
    /// task-scoped I/O slots) represented by `held`. Memory-only waiters that
    /// dropping a zero-memory execution permit would not unblock return `false`.
    pub fn has_execution_contended_waiter(&self, held: RuntimeWorkRequest) -> bool {
        if !self.has_queued_waiters() {
            return false;
        }
        let state = mutex_lock(&self.inner.state);
        state
            .admission_waiters
            .iter()
            .any(|waiter| waiter_contends_on_execution_capacity(&state, waiter, held))
    }

    /// Returns the current state of the attached host-owned RSS policy.
    pub fn process_memory_policy_snapshot(&self) -> Option<ProcessMemoryPolicySnapshot> {
        self.inner
            .process_memory_policy
            .as_ref()
            .map(ProcessMemoryPolicy::snapshot)
    }
}

impl RuntimePermit {
    /// Retain the originating scheduler for fresh admission after this operation
    /// closes. A governor handle itself reserves no execution resources.
    #[doc(hidden)]
    pub fn governor(&self) -> RuntimeGovernor {
        RuntimeGovernor {
            inner: Arc::clone(&self.governor),
        }
    }

    pub fn request(&self) -> RuntimeWorkRequest {
        self.request
    }

    /// Carries the admitted CPU, memory, and I/O ceilings into the execution tree.
    pub fn bind_task_context(&self, context: RuntimeTaskContext) -> RuntimeTaskContext {
        let permit_reservation = match &self.maintenance_memory {
            Some(controller) => {
                RuntimeMemoryReservation::new(controller.ceiling(), self.request.result_bytes)
            }
            None => {
                RuntimeMemoryReservation::new(self.request.memory_bytes, self.request.result_bytes)
            }
        };
        let execution_reservation = context
            .memory_reservation()
            .map_or(permit_reservation, |parent_reservation| {
                permit_reservation.intersect(parent_reservation)
            });
        let memory_target =
            Arc::clone(self.memory_target.get_or_init(|| {
                Arc::new(memory_target::GovernorMemoryTarget::new(&self.governor))
            }));
        let context = self
            .bind_cpu_and_io(context)
            .with_memory_reservation(execution_reservation)
            .with_memory_target(memory_target);
        match self
            .memory_controller
            .as_ref()
            .or(self.maintenance_memory.as_ref())
        {
            Some(controller) => context.with_memory_controller(Arc::new(
                working_memory::GovernorMemoryBinding(controller.clone()),
            )),
            None => context,
        }
    }

    /// An elastic owner supplies its own memory target and reservation.
    pub(crate) fn bind_cpu_and_io(&self, context: RuntimeTaskContext) -> RuntimeTaskContext {
        let io_wave_controller = if self.request.io_slots == 0 {
            zero_slot_io_wave_controller()
        } else {
            Arc::clone(self.io_wave_controller.get_or_init(|| {
                let task_reservation = (self.request.io_reservation_scope
                    == RuntimeIoReservationScope::Task)
                    .then(|| {
                        Arc::new(TaskIoReservation {
                            active_slots: Mutex::new(0),
                            available: Condvar::new(),
                        })
                    });
                Arc::new(GovernorIoWaveController {
                    governor: Arc::clone(&self.governor),
                    priority: self.request.priority,
                    reserved_slots: self.request.io_slots,
                    reservation_scope: self.request.io_reservation_scope,
                    task_reservation,
                })
            }))
        };
        context
            .with_admitted_parallelism(
                NonZeroUsize::new(self.request.cpu_slots).unwrap_or(NonZeroUsize::MIN),
            )
            .with_executor_thread_limit(self.executor_thread_limit)
            .with_io_wave_controller(io_wave_controller)
    }

    pub fn release(mut self) {
        self.release_inner();
    }

    fn release_inner(&mut self) {
        if self.released {
            return;
        }
        if let Some(process_memory_reservation) = self.process_memory_reservation.take() {
            process_memory_reservation.release();
        }
        let mut request = self.request;
        if let Some(controller) = &self.memory_controller {
            controller.close();
            request.memory_bytes = 0;
            request.result_bytes = 0;
        }
        let next = {
            let mut state = mutex_lock(&self.governor.state);
            release(&mut state, request);
            state.completions = state.completions.saturating_add(1);
            if let Some(id) = self.background_task.take()
                && let Some(index) = state
                    .active_background
                    .iter()
                    .position(|entry| entry.id == id)
            {
                state.active_background.swap_remove(index);
            }
            selected_admission_signal_if_waiting(&state)
        };
        if let Some(next) = next {
            next.notify();
        }
        if self.request.io_reservation_scope == RuntimeIoReservationScope::Task
            && self.request.io_slots > 0
        {
            self.governor.io_available.notify_all();
        }
        self.governor.record(RuntimeTelemetryEvent {
            kind: RuntimeTelemetryEventKind::Completed,
            priority: Some(self.request.priority),
            work_kind: Some(self.request.kind),
            admission_code: None,
            retryable: None,
            elapsed_micros: 0,
            wait_target: None,
            wait_deadline_remaining_micros: None,
        });
        self.released = true;
    }
}

impl RuntimeIoWaveController for GovernorIoWaveController {
    fn try_acquire(
        &self,
        slots: NonZeroUsize,
        context: &RuntimeTaskContext,
    ) -> Result<Option<Box<dyn RuntimeIoWavePermit>>, RuntimeIoWaveError> {
        let slots = slots.get();
        if slots > self.reserved_slots {
            return Err(RuntimeIoWaveError::ReservationExceeded {
                requested_slots: slots,
                reserved_slots: self.reserved_slots,
            });
        }
        context.checkpoint().map_err(RuntimeIoWaveError::Stopped)?;
        if self.reservation_scope == RuntimeIoReservationScope::Task {
            let task_reservation = self
                .task_reservation
                .as_ref()
                .expect("task-scoped I/O controller owns a task reservation");
            let mut active_slots = mutex_lock(&task_reservation.active_slots);
            if slots > self.reserved_slots.saturating_sub(*active_slots) {
                return Ok(None);
            }
            *active_slots = active_slots.saturating_add(slots);
            return Ok(Some(Box::new(TaskReservedIoWavePermit {
                reservation: Arc::clone(task_reservation),
                slots,
            })));
        }

        let mut state = mutex_lock(&self.governor.state);
        if !try_reserve_io_wave(&mut state, self.priority, slots) {
            return Ok(None);
        }
        Ok(Some(Box::new(GovernorIoWavePermit {
            governor: Arc::clone(&self.governor),
            priority: self.priority,
            slots,
        })))
    }

    fn acquire(
        &self,
        slots: NonZeroUsize,
        context: &RuntimeTaskContext,
    ) -> Result<Box<dyn RuntimeIoWavePermit>, RuntimeIoWaveError> {
        let slots = slots.get();
        if slots > self.reserved_slots {
            return Err(RuntimeIoWaveError::ReservationExceeded {
                requested_slots: slots,
                reserved_slots: self.reserved_slots,
            });
        }
        context.checkpoint().map_err(RuntimeIoWaveError::Stopped)?;
        if self.reservation_scope == RuntimeIoReservationScope::Task {
            let task_reservation = self
                .task_reservation
                .as_ref()
                .expect("task-scoped I/O controller owns a task reservation");
            loop {
                context.checkpoint().map_err(RuntimeIoWaveError::Stopped)?;
                let mut active_slots = mutex_lock(&task_reservation.active_slots);
                if slots <= self.reserved_slots.saturating_sub(*active_slots) {
                    *active_slots = active_slots.saturating_add(slots);
                    return Ok(Box::new(TaskReservedIoWavePermit {
                        reservation: Arc::clone(task_reservation),
                        slots,
                    }));
                }
                let wait = context
                    .remaining()
                    .map(|remaining| remaining.min(IO_WAVE_WAIT_POLL_INTERVAL))
                    .unwrap_or(IO_WAVE_WAIT_POLL_INTERVAL);
                drop(
                    task_reservation
                        .available
                        .wait_timeout(active_slots, wait)
                        .unwrap_or_else(|poisoned| poisoned.into_inner()),
                );
            }
        }

        loop {
            context.checkpoint().map_err(RuntimeIoWaveError::Stopped)?;
            let mut state = mutex_lock(&self.governor.state);
            if try_reserve_io_wave(&mut state, self.priority, slots) {
                return Ok(Box::new(GovernorIoWavePermit {
                    governor: Arc::clone(&self.governor),
                    priority: self.priority,
                    slots,
                }));
            }
            let wait = context
                .remaining()
                .map(|remaining| remaining.min(IO_WAVE_WAIT_POLL_INTERVAL))
                .unwrap_or(IO_WAVE_WAIT_POLL_INTERVAL);
            drop(
                self.governor
                    .io_available
                    .wait_timeout(state, wait)
                    .unwrap_or_else(|poisoned| poisoned.into_inner()),
            );
        }
    }
}

impl Drop for GovernorIoWavePermit {
    fn drop(&mut self) {
        {
            let mut state = mutex_lock(&self.governor.state);
            release_io_wave(&mut state, self.priority, self.slots);
        }
        self.governor.io_available.notify_all();
    }
}

impl Drop for TaskReservedIoWavePermit {
    fn drop(&mut self) {
        {
            let mut active_slots = mutex_lock(&self.reservation.active_slots);
            *active_slots = active_slots.saturating_sub(self.slots);
        }
        self.reservation.available.notify_all();
    }
}

impl Drop for RuntimePermit {
    fn drop(&mut self) {
        self.release_inner();
    }
}

fn memory_admission_pressure_bits(pressure: RuntimeMemoryPressure) -> u64 {
    match pressure {
        RuntimeMemoryPressure::Critical => MEMORY_ADMISSION_PRESSURE_CRITICAL,
        RuntimeMemoryPressure::Elevated => 1,
        RuntimeMemoryPressure::Normal | RuntimeMemoryPressure::Unknown => 0,
    }
}

impl RuntimeGovernorInner {
    /// The pooled-admission signal: `(critical, epoch)`, one atomic load.
    pub(super) fn memory_admission(&self) -> (bool, u64) {
        let signal = self.memory_admission.load(Ordering::Acquire);
        (
            (signal & MEMORY_ADMISSION_PRESSURE_MASK) == MEMORY_ADMISSION_PRESSURE_CRITICAL,
            signal / MEMORY_ADMISSION_EPOCH,
        )
    }

    /// Lock-free memory target hint: `(pressure_shift, has_process_memory_policy)`.
    pub(super) fn memory_target_hint(&self) -> (u32, bool) {
        let signal = self.memory_admission.load(Ordering::Acquire);
        (
            (signal & MEMORY_ADMISSION_PRESSURE_MASK) as u32,
            (signal & MEMORY_ADMISSION_HAS_POLICY) != 0,
        )
    }

    /// A memory refusal, by the governor or one of its working-memory
    /// controllers: memory pools return their unused part (#2163).
    pub(super) fn note_memory_refusal(&self) {
        self.memory_admission
            .fetch_add(MEMORY_ADMISSION_EPOCH, Ordering::AcqRel);
    }

    /// A memory pressure change; called under the state lock.
    fn note_memory_pressure(&self, pressure: RuntimeMemoryPressure) {
        let pressure_bits = memory_admission_pressure_bits(pressure);
        let mut signal = self.memory_admission.load(Ordering::Acquire);
        loop {
            let next = ((signal & !MEMORY_ADMISSION_PRESSURE_MASK)
                .wrapping_add(MEMORY_ADMISSION_EPOCH))
                | pressure_bits;
            match self.memory_admission.compare_exchange_weak(
                signal,
                next,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => break,
                Err(current) => signal = current,
            }
        }
    }

    fn record(&self, event: RuntimeTelemetryEvent) {
        if !self.has_telemetry.load(Ordering::Acquire) {
            return;
        }
        let telemetry = read_lock(&self.telemetry).clone();
        if let Some(telemetry) = telemetry {
            telemetry.record_runtime(event);
        }
    }

    fn notify_next_admission_waiter(&self) {
        let signal = {
            let state = mutex_lock(&self.state);
            selected_admission_signal_if_waiting(&state)
        };
        if let Some(signal) = signal {
            signal.notify();
        }
    }
}

impl ProcessMemoryPolicyNotifier for RuntimeGovernorInner {
    fn notify_process_memory_policy_changed(&self) {
        self.notify_next_admission_waiter();
    }
}

fn derive_limits(
    config: RuntimeGovernorConfig,
    resources: RuntimeResourceSnapshot,
    storage_io: IoConcurrencyBudget,
    admitted_memory_bytes: u64,
) -> RuntimeGovernorLimits {
    let configured_cpu_slots = config
        .cpu_slot_limit
        .unwrap_or(resources.cpu.host_parallelism);
    let effective_cpu_slots = configured_cpu_slots.min(resources.cpu.effective_parallelism);
    let foreground_task_limit = config
        .foreground_task_limit
        .unwrap_or(effective_cpu_slots)
        .min(effective_cpu_slots);
    let background_task_limit = config
        .background_task_limit
        .unwrap_or(resources.cpu.background_parallelism)
        .min(effective_cpu_slots);
    let blocking_task_limit = config
        .blocking_task_limit
        .unwrap_or(effective_cpu_slots)
        .min(effective_cpu_slots);
    RuntimeGovernorLimits {
        configured_cpu_slots,
        effective_cpu_slots,
        foreground_task_limit,
        background_task_limit,
        blocking_task_limit,
        foreground_io_depth: storage_io.foreground_depth,
        background_io_depth: storage_io.background_depth,
        memory_capacity_bytes: derived_memory_capacity(config, resources),
        memory_budget_bytes: derived_memory_budget(config, resources, admitted_memory_bytes),
        result_budget_bytes: config.result_budget_bytes,
    }
}

/// The headroom-independent maximum for the current resource snapshot:
/// explicit configuration and the limit-derived term
/// (`effective_limit_bytes` = min of cgroup `memory.max`, the kernel hard
/// limit, and `memory.high`, the throttle threshold HawDB honors as its
/// policy ceiling), with the fallback when neither is sensed. A request
/// above this can never be satisfied by waiting, so admission reports it
/// non-retryable. A resource refresh may change this capacity when the
/// sensed host or cgroup policy ceiling changes; explicit configuration
/// remains an upper bound.
fn derived_memory_capacity(
    config: RuntimeGovernorConfig,
    resources: RuntimeResourceSnapshot,
) -> u64 {
    let fraction = u64::from(config.memory_fraction_per_million.min(PER_MILLION as u32));
    let total_budget = resources
        .memory
        .effective_limit_bytes
        .map(|bytes| scale_memory(bytes, fraction));
    [
        config.memory_budget_bytes,
        total_budget,
        total_budget
            .is_none()
            .then_some(config.fallback_memory_budget_bytes),
    ]
    .into_iter()
    .flatten()
    .min()
    .unwrap_or_default()
}

/// The current dynamic budget: capacity further bounded by sensed
/// availability. A request above this but within capacity is a transient
/// shortage, so admission reports it retryable and waiters ride the
/// resource refresh. An idle governor still admits one Foreground request
/// that fits capacity and sensed availability (see `progress_floor_admits`).
fn derived_memory_budget(
    config: RuntimeGovernorConfig,
    resources: RuntimeResourceSnapshot,
    admitted_memory_bytes: u64,
) -> u64 {
    let fraction = u64::from(config.memory_fraction_per_million.min(PER_MILLION as u32));
    let capacity = derived_memory_capacity(config, resources);
    resources
        .memory
        .effective_available_bytes
        .map(|bytes| {
            scale_memory(bytes, fraction)
                .saturating_add(admitted_memory_bytes)
                .min(capacity)
        })
        .unwrap_or(capacity)
}

fn scale_memory(bytes: u64, fraction_per_million: u64) -> u64 {
    (u128::from(bytes) * u128::from(fraction_per_million) / u128::from(PER_MILLION))
        .min(u128::from(u64::MAX)) as u64
}

fn admission_queue_error(
    state: &RuntimeGovernorState,
    process_memory_policy: Option<&ProcessMemoryPolicy>,
    waiter: Option<&RuntimeAdmissionWaiter>,
    request: RuntimeWorkRequest,
    rank: RuntimeWorkPriority,
) -> Option<RuntimeAdmissionError> {
    if state.admission_waiters.is_empty() {
        return waiter
            .map(|_| admission_error_value(RuntimeAdmissionCode::QueuedAhead, 1, 0, false));
    }
    let Some((selected_index, aged_background)) = selected_admission_waiter(state, Instant::now())
    else {
        return waiter
            .map(|_| admission_error_value(RuntimeAdmissionCode::QueuedAhead, 1, 0, false));
    };
    let selected = &state.admission_waiters[selected_index];
    match waiter {
        Some(waiter) => {
            let Some(entry) = state
                .admission_waiters
                .iter()
                .find(|entry| entry.id == waiter.id)
            else {
                return Some(admission_error_value(
                    RuntimeAdmissionCode::QueuedAhead,
                    1,
                    0,
                    false,
                ));
            };
            if entry.priority != request.priority || waiter.priority != request.priority {
                return Some(admission_error_value(
                    RuntimeAdmissionCode::QueuedAhead,
                    1,
                    0,
                    false,
                ));
            }
            (selected.id != waiter.id)
                .then(|| admission_error_value(RuntimeAdmissionCode::QueuedAhead, 1, 0, true))
        }
        None => {
            // An immediate Foreground-ranked request may take free capacity
            // ahead of a selected Background-ranked waiter that has not aged.
            // Once it has aged it blocks immediate requests too, so younger
            // callers cannot starve it (#303) -- unless the governor opted
            // into strict Foreground precedence (#1947).
            //
            // Otherwise an immediate request yields only when it competes with
            // the selected waiter (#1947). Work that uses only capacity the
            // waiter is not short of -- for example automatic checkpoint
            // maintenance beside a waiter short of Foreground I/O -- proceeds,
            // so a queue cannot stall unrelated work its own head depends on.
            let foreground_preempts_background = rank == RuntimeWorkPriority::Foreground
                && selected.rank == RuntimeWorkPriority::Background
                && (!aged_background
                    || state.foreground_preempts_queued_background
                    || waiter_blocked_on_background_pool(state, selected));
            // Once the selected waiter has aged past `BACKGROUND_ADMISSION_AGING`,
            // block non-maintenance immediate requests that would leave it short
            // of any shared resource so two complementary streams cannot alternate
            // in holding what it is short of and starve it indefinitely (#1969).
            // Background maintenance (for example automatic checkpoint work that a
            // writer holding a waiter's missing I/O slot may depend on) keeps the
            // shortage-only rule so it can still unblock the queue's head.
            let strict_aging = Instant::now().saturating_duration_since(selected.enqueued_at)
                >= BACKGROUND_ADMISSION_AGING
                && !(request.priority == RuntimeWorkPriority::Background
                    && request.kind == RuntimeWorkKind::Maintenance);
            (!foreground_preempts_background
                && contends_with_waiter(
                    state,
                    process_memory_policy,
                    selected.last_request,
                    request,
                    strict_aging,
                ))
            .then(|| admission_error_value(RuntimeAdmissionCode::QueuedAhead, 1, 0, true))
        }
    }
}

/// One resource both a queued waiter and an immediate request may draw on:
/// what is in use, what each needs and the limit. Needs of zero do not
/// compete.
struct ContendedResource {
    active: u64,
    waiter: u64,
    request: u64,
    limit: u64,
}

impl ContendedResource {
    /// The waiter cannot fit even without the request.
    fn waiter_short(&self) -> bool {
        self.waiter > 0 && self.active.saturating_add(self.waiter) > self.limit
    }

    /// Admitting the request would leave the waiter short.
    fn request_would_short_waiter(&self) -> bool {
        self.waiter > 0
            && self.request > 0
            && self
                .active
                .saturating_add(self.waiter)
                .saturating_add(self.request)
                > self.limit
    }
}

/// Whether admitting `request` now competes with `waiter` (the selected
/// queued waiter's latest request). A waiter that has not attempted
/// admission yet is assumed to need everything.
///
/// If the waiter is short of some resources and `strict_aging` is false, the
/// request competes only when it uses one of those, so automatic checkpoint
/// work passes a waiter short of Foreground I/O even when the CPU it also
/// needs is shared. Once a waiter has aged past `BACKGROUND_ADMISSION_AGING`
/// (`strict_aging == true`), non-maintenance immediate requests compete when
/// admitting them would leave the waiter short of any shared resource (#1969),
/// preventing two complementary streams from alternating in holding what a
/// multi-resource waiter is short of and starving it indefinitely. If the
/// waiter fits, the request competes when admitting it would leave the waiter
/// short of any shared resource.
///
/// Modeled: task pool (same priority), blocking slots, CPU, the governor
/// memory budget, same-pool task-scoped I/O, and the process resident-memory
/// policy (a paused or unsampled policy counts as a shortage for every
/// memory-reserving request). Not modeled: the result budget and static
/// capacity limits (their refusals are terminal, so such a waiter leaves the
/// queue), and critical memory pressure (it refuses Background requests
/// whatever is admitted, so no immediate request can delay it further).
fn contends_with_waiter(
    state: &RuntimeGovernorState,
    process_memory_policy: Option<&ProcessMemoryPolicy>,
    waiter: Option<RuntimeWorkRequest>,
    request: RuntimeWorkRequest,
    strict_aging: bool,
) -> bool {
    let Some(waiter) = waiter else {
        return true;
    };
    let limits = &state.limits;
    let same_pool = waiter.priority == request.priority;
    let (active_tasks, task_limit, active_io, io_limit) = match waiter.priority {
        RuntimeWorkPriority::Foreground => (
            state.active_foreground_tasks,
            limits.foreground_task_limit.get(),
            state.active_foreground_io_slots,
            limits.foreground_io_depth.get(),
        ),
        RuntimeWorkPriority::Background => (
            state.active_background_tasks,
            limits.background_task_limit.get(),
            state.active_background_io_slots,
            limits.background_io_depth.get(),
        ),
    };
    let task_io = |request: &RuntimeWorkRequest| {
        if request.io_reservation_scope == RuntimeIoReservationScope::Task {
            request.io_slots as u64
        } else {
            0
        }
    };
    let mut resources = [
        ContendedResource {
            active: active_tasks as u64,
            waiter: 1,
            request: u64::from(same_pool),
            limit: task_limit as u64,
        },
        ContendedResource {
            active: state.active_blocking_tasks as u64,
            waiter: u64::from(waiter.blocking),
            request: u64::from(request.blocking),
            limit: limits.blocking_task_limit.get() as u64,
        },
        ContendedResource {
            active: state.active_cpu_slots as u64,
            waiter: waiter.cpu_slots as u64,
            request: request.cpu_slots as u64,
            limit: limits.effective_cpu_slots.get() as u64,
        },
        ContendedResource {
            active: state.admitted_memory_bytes,
            waiter: waiter.reserved_memory_bytes(),
            request: request.reserved_memory_bytes(),
            limit: limits.memory_budget_bytes,
        },
        ContendedResource {
            active: active_io as u64,
            waiter: task_io(&waiter),
            request: if same_pool { task_io(&request) } else { 0 },
            limit: io_limit as u64,
        },
        ContendedResource {
            active: 0,
            waiter: 0,
            request: 0,
            limit: 0,
        },
    ];
    let count = if let Some(policy) = process_memory_policy {
        let snapshot = policy.snapshot();
        let available = if snapshot.admission_paused {
            None
        } else {
            snapshot.available_bytes
        };
        resources[5] = ContendedResource {
            // Unknown or paused headroom: the waiter is short of it.
            active: if available.is_none() { u64::MAX } else { 0 },
            waiter: waiter.reserved_memory_bytes(),
            request: request.reserved_memory_bytes(),
            limit: available.unwrap_or(0),
        };
        6
    } else {
        5
    };
    let resources = &resources[..count];
    if !strict_aging && resources.iter().any(ContendedResource::waiter_short) {
        resources
            .iter()
            .any(|resource| resource.waiter_short() && resource.request > 0)
    } else {
        resources
            .iter()
            .any(ContendedResource::request_would_short_waiter)
    }
}

fn selected_admission_signal_if_waiting(
    state: &RuntimeGovernorState,
) -> Option<Arc<RuntimeAdmissionSignal>> {
    if state.admission_waiters.is_empty() {
        return None;
    }
    selected_admission_signal(state, Instant::now())
}

/// Whether a Background-ranked waiter is currently blocked by a
/// Background-only pool limit (`background_task_limit` or Background
/// task-scoped I/O). Blocking Foreground work cannot unblock such a waiter
/// while the active Background holder keeps running (#2142).
fn waiter_blocked_on_background_pool(
    state: &RuntimeGovernorState,
    waiter: &RuntimeAdmissionQueueEntry,
) -> bool {
    let Some(req) = waiter.last_request else {
        return false;
    };
    if waiter.rank != RuntimeWorkPriority::Background
        || req.priority != RuntimeWorkPriority::Background
    {
        return false;
    }
    let bg_task_full = state.active_background_tasks >= state.limits.background_task_limit.get();
    let bg_io_full = req.io_reservation_scope == RuntimeIoReservationScope::Task
        && req.io_slots > 0
        && state
            .active_background_io_slots
            .saturating_add(req.io_slots)
            > state.limits.background_io_depth.get();
    bg_task_full || bg_io_full
}

/// Selects the waiter whose turn it is.
///
/// Interactive Foreground work goes ahead of younger ordinary Foreground work.
/// An aged ordinary waiter may pass once, then a waiting interactive request
/// gets its turn. Aged Background work retains its existing bounded preference
/// unless a Foreground waiter is queued and the Background waiter is blocked on
/// a Background-only pool limit (#2142).
fn selected_admission_waiter(state: &RuntimeGovernorState, now: Instant) -> Option<(usize, bool)> {
    let waiters = &state.admission_waiters;
    let foreground = waiters
        .iter()
        .position(|waiter| waiter.rank == RuntimeWorkPriority::Foreground);
    let foreground_may_yield = foreground.is_none_or(|index| !waiters[index].overtaken);
    if foreground_may_yield
        && let Some(index) = waiters.iter().position(|waiter| {
            waiter.rank == RuntimeWorkPriority::Background
                && now.saturating_duration_since(waiter.enqueued_at) >= BACKGROUND_ADMISSION_AGING
                && !(foreground.is_some() && waiter_blocked_on_background_pool(state, waiter))
        })
    {
        return Some((index, true));
    }
    if let Some(index) = foreground {
        if let Some(interactive) = waiters.iter().position(|waiter| waiter.interactive) {
            let oldest = &waiters[index];
            let aged = !oldest.interactive
                && now.saturating_duration_since(oldest.enqueued_at) >= BACKGROUND_ADMISSION_AGING;
            if !aged || waiters[interactive].interactive_overtaken {
                return Some((interactive, false));
            }
        }
        if waiters[index].feedback.is_some() {
            let mut best = index;
            let level = |entry: &RuntimeAdmissionQueueEntry| {
                let initial = entry
                    .feedback
                    .as_ref()
                    .map_or(0, |feedback| (feedback.0)().min(2));
                let age = now.saturating_duration_since(entry.enqueued_at).as_millis()
                    / FEEDBACK_ADMISSION_AGING.as_millis();
                initial.saturating_sub(usize::try_from(age).unwrap_or(usize::MAX))
            };
            let mut best_level = level(&waiters[best]);
            for (candidate, entry) in waiters.iter().enumerate().skip(index + 1) {
                if entry.rank != RuntimeWorkPriority::Foreground {
                    continue;
                }
                if entry.feedback.is_none() || entry.interactive {
                    break;
                }
                let candidate_level = level(entry);
                if candidate_level < best_level {
                    best = candidate;
                    best_level = candidate_level;
                }
            }
            return Some((best, false));
        }
        return Some((index, false));
    }
    waiters.front().map(|_| (0, false))
}

fn selected_admission_signal(
    state: &RuntimeGovernorState,
    now: Instant,
) -> Option<Arc<RuntimeAdmissionSignal>> {
    selected_admission_waiter(state, now)
        .map(|(index, _)| Arc::clone(&state.admission_waiters[index].signal))
}

fn waiter_contends_on_execution_capacity(
    state: &RuntimeGovernorState,
    waiter: &RuntimeAdmissionQueueEntry,
    held: RuntimeWorkRequest,
) -> bool {
    let Some(req) = waiter.last_request else {
        return true;
    };
    let same_pool = req.priority == held.priority;
    let task_saturated = same_pool
        && held.priority == RuntimeWorkPriority::Background
        && state.active_background_tasks >= state.limits.background_task_limit.get();
    let blocking_saturated = held.blocking
        && req.blocking
        && state.active_blocking_tasks >= state.limits.blocking_task_limit.get();
    let cpu_saturated = held.cpu_slots > 0
        && req.cpu_slots
            > state
                .limits
                .effective_cpu_slots
                .get()
                .saturating_sub(state.active_cpu_slots);
    let io_saturated = same_pool
        && held.io_slots > 0
        && held.io_reservation_scope == RuntimeIoReservationScope::Task
        && req.io_reservation_scope == RuntimeIoReservationScope::Task
        && req.io_slots > {
            let (active, limit) = match req.priority {
                RuntimeWorkPriority::Foreground => (
                    state.active_foreground_io_slots,
                    state.limits.foreground_io_depth.get(),
                ),
                RuntimeWorkPriority::Background => (
                    state.active_background_io_slots,
                    state.limits.background_io_depth.get(),
                ),
            };
            limit.saturating_sub(active)
        };
    task_saturated || blocking_saturated || cpu_saturated || io_saturated
}

fn remove_admission_waiter(
    state: &mut RuntimeGovernorState,
    queued_waiters: &AtomicUsize,
    waiter_id: u64,
) -> bool {
    let Some(index) = state
        .admission_waiters
        .iter()
        .position(|waiter| waiter.id == waiter_id)
    else {
        return false;
    };
    state.admission_waiters.remove(index);
    queued_waiters.store(state.admission_waiters.len(), Ordering::Release);
    true
}

fn admission_error(
    state: &RuntimeGovernorState,
    request: RuntimeWorkRequest,
) -> Option<RuntimeAdmissionError> {
    if request.result_bytes > state.limits.result_budget_bytes {
        return Some(admission_error_value(
            RuntimeAdmissionCode::ResultBudgetExceeded,
            request.result_bytes,
            state.limits.result_budget_bytes,
            false,
        ));
    }
    // Statically unsatisfiable requests terminate non-retryably before any
    // dynamic saturation check: a request over the stable capacity must
    // never read as a transient shortage just because a task slot, CPU, or
    // I/O depth happened to be busy at submission time.
    let cpu_limit = state.limits.effective_cpu_slots.get();
    if request.cpu_slots > cpu_limit {
        return Some(admission_error_value(
            RuntimeAdmissionCode::CpuSaturated,
            request.cpu_slots as u64,
            cpu_limit as u64,
            false,
        ));
    }
    let reserved_memory = request.reserved_memory_bytes();
    let minimum_capacity = request.minimum_memory_capacity_bytes();
    if request.exceeds_memory_capacity(state.limits.memory_capacity_bytes) {
        return Some(admission_error_value(
            RuntimeAdmissionCode::MemorySaturated,
            minimum_capacity,
            state.limits.memory_capacity_bytes,
            false,
        ));
    }
    let static_io_limit = match request.priority {
        RuntimeWorkPriority::Foreground => state.limits.foreground_io_depth.get(),
        RuntimeWorkPriority::Background => state.limits.background_io_depth.get(),
    };
    if request.io_slots > static_io_limit {
        return Some(admission_error_value(
            RuntimeAdmissionCode::IoSaturated,
            request.io_slots as u64,
            static_io_limit as u64,
            false,
        ));
    }
    if request.priority == RuntimeWorkPriority::Background
        && state.resources.memory.pressure == RuntimeMemoryPressure::Critical
    {
        return Some(admission_error_value(
            RuntimeAdmissionCode::MemoryPressure,
            1,
            0,
            true,
        ));
    }
    let (active_tasks, task_limit, task_code) = match request.priority {
        RuntimeWorkPriority::Foreground => (
            state.active_foreground_tasks,
            state.limits.foreground_task_limit.get(),
            RuntimeAdmissionCode::ForegroundTaskSaturated,
        ),
        RuntimeWorkPriority::Background => (
            state.active_background_tasks,
            state.limits.background_task_limit.get(),
            RuntimeAdmissionCode::BackgroundTaskSaturated,
        ),
    };
    if active_tasks >= task_limit {
        return Some(admission_error_value(
            task_code,
            1,
            task_limit.saturating_sub(active_tasks) as u64,
            true,
        ));
    }
    if request.blocking && state.active_blocking_tasks >= state.limits.blocking_task_limit.get() {
        return Some(admission_error_value(
            RuntimeAdmissionCode::BlockingTaskSaturated,
            1,
            state
                .limits
                .blocking_task_limit
                .get()
                .saturating_sub(state.active_blocking_tasks) as u64,
            true,
        ));
    }
    let available_cpu = cpu_limit.saturating_sub(state.active_cpu_slots);
    if request.cpu_slots > available_cpu {
        return Some(admission_error_value(
            RuntimeAdmissionCode::CpuSaturated,
            request.cpu_slots as u64,
            available_cpu as u64,
            true,
        ));
    }
    let available_memory = state
        .limits
        .memory_budget_bytes
        .saturating_sub(state.admitted_memory_bytes);
    if reserved_memory > available_memory && !progress_floor_admits(state, request) {
        return Some(admission_error_value(
            RuntimeAdmissionCode::MemorySaturated,
            reserved_memory,
            available_memory,
            true,
        ));
    }
    if request.io_reservation_scope == RuntimeIoReservationScope::Task {
        let (active_io, io_limit) = match request.priority {
            RuntimeWorkPriority::Foreground => (
                state.active_foreground_io_slots,
                state.limits.foreground_io_depth.get(),
            ),
            RuntimeWorkPriority::Background => (
                state.active_background_io_slots,
                state.limits.background_io_depth.get(),
            ),
        };
        let available_io = io_limit.saturating_sub(active_io);
        if request.io_slots > available_io {
            return Some(admission_error_value(
                RuntimeAdmissionCode::IoSaturated,
                request.io_slots as u64,
                available_io as u64,
                true,
            ));
        }
    }
    None
}

/// The progress floor (#2003, #2388): a governor with no active permit admits
/// one request, Foreground or Background, above the dynamic,
/// availability-derived budget, as long as it fits both the memory capacity
/// and the sensed available memory.
///
/// The dynamic budget is a fraction of sensed host availability, so on a busy
/// host or a small cgroup it can fall below a single request's fixed
/// reservation and refuse every request even though this governor runs
/// nothing. Admitting one request then keeps a quiet store making progress;
/// any concurrent request still sees the dynamic budget (now exhausted by the
/// floor permit) and is refused retryably. A Background request therefore
/// never takes the floor while any other request is active, and a Foreground
/// request arriving while a Background floor permit is held is refused
/// retryably until it ends (the model in `HawDBRuntimeAdmission.tla` does not
/// distinguish the priorities). The floor never admits more than the host
/// reports available: sensed zero headroom, such as a saturated cgroup, stays
/// authoritative. The capacity bound, retained memory already charged to this
/// governor and the process-memory policy are unchanged.
fn progress_floor_admits(state: &RuntimeGovernorState, request: RuntimeWorkRequest) -> bool {
    let reserved = request.reserved_memory_bytes();
    // Every admitted task is counted as either Foreground or Background;
    // blocking and IO-slot work are flags of those same requests, so these
    // two counters alone decide whether the governor is idle.
    state.active_foreground_tasks == 0
        && state.active_background_tasks == 0
        && state
            .admitted_memory_bytes
            .checked_add(reserved)
            .is_some_and(|total| total <= state.limits.memory_capacity_bytes)
        && state
            .resources
            .memory
            .effective_available_bytes
            // The floor only overrides the dynamic budget when the host's
            // headroom is known to cover the request. Unsensed availability
            // (including a failed cgroup read) keeps the ordinary rules.
            .is_some_and(|available| reserved <= available)
}

const fn admission_error_value(
    code: RuntimeAdmissionCode,
    requested: u64,
    available: u64,
    retryable: bool,
) -> RuntimeAdmissionError {
    RuntimeAdmissionError {
        code,
        requested,
        available,
        retryable,
    }
}

fn reserve(state: &mut RuntimeGovernorState, request: RuntimeWorkRequest) {
    match request.priority {
        RuntimeWorkPriority::Foreground => {
            state.active_foreground_tasks = state.active_foreground_tasks.saturating_add(1);
        }
        RuntimeWorkPriority::Background => {
            state.active_background_tasks = state.active_background_tasks.saturating_add(1);
        }
    }
    if request.io_reservation_scope == RuntimeIoReservationScope::Task {
        reserve_io_wave(state, request.priority, request.io_slots);
    }
    if request.blocking {
        state.active_blocking_tasks = state.active_blocking_tasks.saturating_add(1);
    }
    state.active_cpu_slots = state.active_cpu_slots.saturating_add(request.cpu_slots);
    state.admitted_memory_bytes = state
        .admitted_memory_bytes
        .saturating_add(request.reserved_memory_bytes());
}

fn release(state: &mut RuntimeGovernorState, request: RuntimeWorkRequest) {
    match request.priority {
        RuntimeWorkPriority::Foreground => {
            state.active_foreground_tasks = state.active_foreground_tasks.saturating_sub(1);
        }
        RuntimeWorkPriority::Background => {
            state.active_background_tasks = state.active_background_tasks.saturating_sub(1);
        }
    }
    if request.io_reservation_scope == RuntimeIoReservationScope::Task {
        release_io_wave(state, request.priority, request.io_slots);
    }
    if request.blocking {
        state.active_blocking_tasks = state.active_blocking_tasks.saturating_sub(1);
    }
    state.active_cpu_slots = state.active_cpu_slots.saturating_sub(request.cpu_slots);
    state.admitted_memory_bytes = state
        .admitted_memory_bytes
        .saturating_sub(request.reserved_memory_bytes());
}

fn try_reserve_io_wave(
    state: &mut RuntimeGovernorState,
    priority: RuntimeWorkPriority,
    slots: usize,
) -> bool {
    let (active, limit) = match priority {
        RuntimeWorkPriority::Foreground => (
            &mut state.active_foreground_io_slots,
            state.limits.foreground_io_depth.get(),
        ),
        RuntimeWorkPriority::Background => (
            &mut state.active_background_io_slots,
            state.limits.background_io_depth.get(),
        ),
    };
    if slots > limit.saturating_sub(*active) {
        return false;
    }
    *active = active.saturating_add(slots);
    true
}

fn reserve_io_wave(state: &mut RuntimeGovernorState, priority: RuntimeWorkPriority, slots: usize) {
    let reserved = try_reserve_io_wave(state, priority, slots);
    debug_assert!(reserved, "I/O capacity was checked before reservation");
}

fn release_io_wave(state: &mut RuntimeGovernorState, priority: RuntimeWorkPriority, slots: usize) {
    let active = match priority {
        RuntimeWorkPriority::Foreground => &mut state.active_foreground_io_slots,
        RuntimeWorkPriority::Background => &mut state.active_background_io_slots,
    };
    *active = active.saturating_sub(slots);
}

fn is_overcommitted(state: &RuntimeGovernorState) -> bool {
    state.active_foreground_tasks > state.limits.foreground_task_limit.get()
        || state.active_background_tasks > state.limits.background_task_limit.get()
        || state.active_blocking_tasks > state.limits.blocking_task_limit.get()
        || state.active_cpu_slots > state.limits.effective_cpu_slots.get()
        || state.active_foreground_io_slots > state.limits.foreground_io_depth.get()
        || state.active_background_io_slots > state.limits.background_io_depth.get()
        || state.admitted_memory_bytes > state.limits.memory_budget_bytes
}

fn mutex_lock<T>(mutex: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    mutex
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
}

fn read_lock<T>(lock: &RwLock<T>) -> std::sync::RwLockReadGuard<'_, T> {
    lock.read().unwrap_or_else(|poisoned| poisoned.into_inner())
}

fn write_lock<T>(lock: &RwLock<T>) -> std::sync::RwLockWriteGuard<'_, T> {
    lock.write()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        ProcessMemoryCapabilities, ProcessMemoryPolicyConfig, ProcessMemorySnapshot,
        RuntimeMemorySnapshot, RuntimeResourceBudget,
    };
    use std::num::NonZeroU64;
    use std::sync::Mutex;

    fn resources(cpu: usize, available_memory: u64) -> RuntimeResourceSnapshot {
        RuntimeResourceSnapshot::from_parts(
            RuntimeResourceBudget::from_limits(NonZeroUsize::new(cpu).unwrap(), None, None),
            RuntimeMemorySnapshot::from_limits(
                Some(8 * 1024 * 1024 * 1024),
                Some(available_memory),
                None,
                None,
                None,
            ),
        )
    }

    fn governor(cpu: usize, available_memory: u64) -> RuntimeGovernor {
        RuntimeGovernor::new(
            RuntimeGovernorConfig::shared_host(),
            resources(cpu, available_memory),
            IoConcurrencyBudget::new(4, 1),
        )
    }

    fn process_memory_snapshot(resident_bytes: u64) -> ProcessMemorySnapshot {
        ProcessMemorySnapshot {
            capabilities: ProcessMemoryCapabilities {
                resident_memory: true,
                total_page_faults: false,
                split_page_faults: false,
            },
            resident_bytes,
            peak_resident_bytes: resident_bytes,
            total_page_faults: None,
            minor_page_faults: None,
            major_page_faults: None,
        }
    }

    #[test]
    fn shared_process_memory_policy_coordinates_governors_without_revoking_permits() {
        let policy = ProcessMemoryPolicy::new(ProcessMemoryPolicyConfig::new(
            NonZeroU64::new(100).unwrap(),
        ));
        policy.update(process_memory_snapshot(20));
        let first = RuntimeGovernor::new_with_process_memory_policy(
            RuntimeGovernorConfig::shared_host(),
            resources(1, 6 * 1024 * 1024 * 1024),
            IoConcurrencyBudget::new(4, 1),
            policy.clone(),
        );
        let second = RuntimeGovernor::new_with_process_memory_policy(
            RuntimeGovernorConfig::shared_host(),
            resources(1, 6 * 1024 * 1024 * 1024),
            IoConcurrencyBudget::new(4, 1),
            policy.clone(),
        );
        let request = RuntimeWorkRequest::foreground_query(60, 0).with_blocking(false);
        let permit = first.try_admit(request).unwrap();

        let error = second
            .try_admit(RuntimeWorkRequest::foreground_query(30, 0).with_blocking(false))
            .unwrap_err();
        assert_eq!(error.code, RuntimeAdmissionCode::MemorySaturated);
        assert!(error.is_retryable());
        assert_eq!(first.snapshot().admitted_memory_bytes, 60);

        drop(permit);
        let second_permit = second
            .try_admit(RuntimeWorkRequest::foreground_query(30, 0).with_blocking(false))
            .unwrap();
        drop(second_permit);
    }

    #[test]
    fn process_memory_policy_rejects_over_capacity_requests_before_queueing() {
        let policy = ProcessMemoryPolicy::new(ProcessMemoryPolicyConfig::new(
            NonZeroU64::new(100).unwrap(),
        ));
        policy.update(process_memory_snapshot(20));
        let governor = RuntimeGovernor::new_with_process_memory_policy(
            RuntimeGovernorConfig::shared_host(),
            resources(1, 6 * 1024 * 1024 * 1024),
            IoConcurrencyBudget::new(4, 1),
            policy,
        );
        let held = governor
            .try_admit(RuntimeWorkRequest::foreground_query(0, 0).with_blocking(false))
            .unwrap();
        let waiter = governor.admission_waiter(RuntimeWorkPriority::Foreground);

        let error = governor
            .try_admit_waiter(
                &waiter,
                RuntimeWorkRequest::foreground_query(101, 0).with_blocking(false),
            )
            .unwrap_err();
        assert_eq!(error.code, RuntimeAdmissionCode::MemorySaturated);
        assert!(!error.is_retryable());
        assert_eq!(governor.snapshot().queued_admission_waiters, 0);
        drop(held);
    }

    #[test]
    fn process_memory_policy_requires_host_sample_without_overriding_pinned_resources() {
        let policy = ProcessMemoryPolicy::new(ProcessMemoryPolicyConfig::new(
            NonZeroU64::new(100).unwrap(),
        ));
        let pinned = resources(1, 6 * 1024 * 1024 * 1024);
        let governor = RuntimeGovernor::new_with_process_memory_policy(
            RuntimeGovernorConfig::shared_host(),
            pinned,
            IoConcurrencyBudget::new(4, 1),
            policy.clone(),
        );
        governor.pin_resources();
        let request = RuntimeWorkRequest::foreground_query(1, 0).with_blocking(false);
        let error = governor.try_admit(request).unwrap_err();
        assert_eq!(error.code, RuntimeAdmissionCode::MemoryPressure);
        assert!(error.is_retryable());

        policy.update(process_memory_snapshot(80));
        let permit = governor.try_admit(request).unwrap();
        assert_eq!(governor.snapshot().resources, pinned);
        assert_eq!(
            governor
                .process_memory_policy_snapshot()
                .unwrap()
                .sampled_resident_bytes,
            Some(80)
        );
        drop(permit);
    }

    #[test]
    fn queued_large_request_prevents_new_small_requests_from_bypassing_it() {
        let governor = governor(2, 6 * 1024 * 1024 * 1024);
        let held = governor
            .try_admit(RuntimeWorkRequest::blocking_cpu(
                RuntimeWorkPriority::Foreground,
                0,
            ))
            .unwrap();
        let large_request =
            RuntimeWorkRequest::blocking_cpu(RuntimeWorkPriority::Foreground, 0).with_cpu_slots(2);
        let small_request = RuntimeWorkRequest::blocking_cpu(RuntimeWorkPriority::Foreground, 0);
        let large = governor.admission_waiter(RuntimeWorkPriority::Foreground);
        assert_eq!(
            governor
                .try_admit_waiter(&large, large_request)
                .unwrap_err()
                .code,
            RuntimeAdmissionCode::CpuSaturated
        );
        let small = governor.admission_waiter(RuntimeWorkPriority::Foreground);
        assert_eq!(
            governor
                .try_admit_waiter(&small, small_request)
                .unwrap_err()
                .code,
            RuntimeAdmissionCode::QueuedAhead
        );
        assert_eq!(
            governor.try_admit(small_request).unwrap_err().code,
            RuntimeAdmissionCode::QueuedAhead
        );
        let capacity = governor.snapshot().limits.memory_capacity_bytes;
        let terminal = governor
            .try_admit(RuntimeWorkRequest::foreground_query(capacity + 1, 0))
            .unwrap_err();
        assert_eq!(terminal.code, RuntimeAdmissionCode::MemorySaturated);
        assert!(!terminal.is_retryable());
        assert_eq!(governor.snapshot().queued_admission_waiters, 2);

        drop(held);
        let large_permit = governor.try_admit_waiter(&large, large_request).unwrap();
        assert_eq!(large_permit.request().cpu_slots, 2);
        assert_eq!(
            governor
                .try_admit_waiter(&small, small_request)
                .unwrap_err()
                .code,
            RuntimeAdmissionCode::CpuSaturated
        );
        drop(large_permit);
        let small_permit = governor.try_admit_waiter(&small, small_request).unwrap();
        drop(small_permit);
        assert_eq!(governor.snapshot().queued_admission_waiters, 0);
    }

    #[test]
    fn aged_background_waiter_precedes_newer_foreground_waiters() {
        let governor = governor(1, 6 * 1024 * 1024 * 1024);
        let held = governor
            .try_admit(RuntimeWorkRequest::foreground_query(0, 0).with_blocking(false))
            .unwrap();
        let background_request =
            RuntimeWorkRequest::query(RuntimeWorkPriority::Background, 0, 0).with_blocking(false);
        let foreground_request = RuntimeWorkRequest::foreground_query(0, 0).with_blocking(false);
        let background = governor.admission_waiter(RuntimeWorkPriority::Background);
        let foreground = governor.admission_waiter(RuntimeWorkPriority::Foreground);

        assert_eq!(
            governor
                .try_admit_waiter(&background, background_request)
                .unwrap_err()
                .code,
            RuntimeAdmissionCode::QueuedAhead
        );
        assert_eq!(
            governor
                .try_admit_waiter(&foreground, foreground_request)
                .unwrap_err()
                .code,
            RuntimeAdmissionCode::ForegroundTaskSaturated
        );

        {
            let mut state = mutex_lock(&governor.inner.state);
            let background = state
                .admission_waiters
                .iter_mut()
                .find(|waiter| waiter.priority == RuntimeWorkPriority::Background)
                .unwrap();
            background.enqueued_at = Instant::now() - BACKGROUND_ADMISSION_AGING;
        }
        assert_eq!(
            governor
                .try_admit_waiter(&foreground, foreground_request)
                .unwrap_err()
                .code,
            RuntimeAdmissionCode::QueuedAhead
        );
        assert_eq!(
            governor
                .try_admit_waiter(&background, background_request)
                .unwrap_err()
                .code,
            RuntimeAdmissionCode::CpuSaturated
        );

        drop(held);
        let background_permit = governor
            .try_admit_waiter(&background, background_request)
            .unwrap();
        drop(background_permit);
        let foreground_permit = governor
            .try_admit_waiter(&foreground, foreground_request)
            .unwrap();
        drop(foreground_permit);
    }

    #[test]
    fn pinned_resources_survive_host_refresh() {
        let governor = governor(4, 6 * 1024 * 1024 * 1024);
        let pinned = resources(2, 2 * 1024 * 1024 * 1024);
        governor.update_resources(pinned);
        governor.pin_resources();

        assert!(!governor.refresh_from_host());
        let snapshot = governor.snapshot();
        assert!(snapshot.resources_pinned);
        assert_eq!(snapshot.resources, pinned);

        // Explicit updates still apply and keep the pin.
        let updated = resources(3, 3 * 1024 * 1024 * 1024);
        assert!(governor.update_resources(updated));
        let snapshot = governor.snapshot();
        assert!(snapshot.resources_pinned);
        assert_eq!(snapshot.resources, updated);
    }

    #[test]
    fn shared_host_default_reserves_three_quarters_for_the_host_process() {
        let governor = governor(4, 6 * 1024 * 1024 * 1024);
        let limits = governor.snapshot().limits;

        assert_eq!(limits.memory_capacity_bytes, 2 * 1024 * 1024 * 1024);
        assert_eq!(limits.memory_budget_bytes, 1536 * 1024 * 1024);
    }

    #[test]
    fn explicit_512_mib_profile_remains_supported() {
        let mut config = RuntimeGovernorConfig::shared_host();
        config.memory_budget_bytes = Some(512 * 1024 * 1024);
        let governor = RuntimeGovernor::new(
            config,
            resources(4, 6 * 1024 * 1024 * 1024),
            IoConcurrencyBudget::new(4, 1),
        );
        let limits = governor.snapshot().limits;

        assert_eq!(limits.memory_capacity_bytes, 512 * 1024 * 1024);
        assert_eq!(limits.memory_budget_bytes, 512 * 1024 * 1024);
    }

    #[test]
    fn admission_is_bounded_across_cpu_memory_and_io() {
        let governor = governor(2, 4 * 1024 * 1024 * 1024);
        let first = governor
            .try_admit(RuntimeWorkRequest::blocking_cpu(
                RuntimeWorkPriority::Foreground,
                128 * 1024 * 1024,
            ))
            .unwrap();
        let second = governor
            .try_admit(RuntimeWorkRequest::blocking_cpu(
                RuntimeWorkPriority::Foreground,
                128 * 1024 * 1024,
            ))
            .unwrap();
        let error = governor
            .try_admit(RuntimeWorkRequest::blocking_cpu(
                RuntimeWorkPriority::Foreground,
                1,
            ))
            .unwrap_err();
        assert_eq!(error.code, RuntimeAdmissionCode::ForegroundTaskSaturated);
        assert!(error.is_retryable());
        drop(first);
        drop(second);

        let io = governor
            .try_admit(RuntimeWorkRequest::io(
                RuntimeWorkPriority::Background,
                1,
                0,
            ))
            .unwrap();
        let error = governor
            .try_admit(RuntimeWorkRequest::io(
                RuntimeWorkPriority::Background,
                1,
                0,
            ))
            .unwrap_err();
        assert_eq!(error.code, RuntimeAdmissionCode::BackgroundTaskSaturated);
        drop(io);
    }

    #[test]
    fn permit_binds_its_exact_resources_to_the_task_context() {
        let governor = governor(2, 4 * 1024 * 1024 * 1024);
        let request = RuntimeWorkRequest::foreground_query(128, 32).with_cpu_slots(2);
        let permit = governor.try_admit(request).unwrap();

        let context = permit.bind_task_context(RuntimeTaskContext::default());

        assert_eq!(context.admitted_parallelism().get(), 2);
        assert_eq!(context.executor_thread_limit().unwrap().get(), 2);
        let reservation = context.memory_reservation().unwrap();
        assert_eq!(reservation.memory_bytes(), 128);
        assert_eq!(reservation.result_bytes(), 32);

        let parent = RuntimeTaskContext::default()
            .with_memory_reservation(hawdb_core::RuntimeMemoryReservation::new(64, 64))
            .with_executor_thread_limit(NonZeroUsize::MIN);
        let bounded = permit.bind_task_context(parent);
        assert_eq!(bounded.executor_thread_limit().unwrap().get(), 1);
        let bounded_memory = bounded.memory_reservation().unwrap();
        assert_eq!(bounded_memory.memory_bytes(), 64);
        assert_eq!(bounded_memory.result_bytes(), 32);
    }

    #[test]
    fn wave_scoped_io_is_reserved_only_while_a_wave_is_live() {
        let governor = governor(4, 4 * 1024 * 1024 * 1024);
        let request =
            RuntimeWorkRequest::io(RuntimeWorkPriority::Foreground, 0, 0).with_io_wave_slots(4);
        let first = governor.try_admit(request).unwrap();
        let second = governor.try_admit(request).unwrap();
        assert_eq!(governor.snapshot().active_foreground_io_slots, 0);

        let first_context = first.bind_task_context(RuntimeTaskContext::default());
        let wave = first_context
            .acquire_io_wave(NonZeroUsize::new(4).unwrap())
            .unwrap()
            .unwrap();
        assert_eq!(governor.snapshot().active_foreground_io_slots, 4);
        assert!(matches!(
            second
                .bind_task_context(RuntimeTaskContext::default())
                .try_acquire_io_wave(NonZeroUsize::MIN)
                .unwrap(),
            hawdb_core::RuntimeIoWaveTryAcquire::Pending
        ));

        let background = governor
            .try_admit(
                RuntimeWorkRequest::io(RuntimeWorkPriority::Background, 0, 0).with_io_wave_slots(1),
            )
            .unwrap();
        let background_context = background.bind_task_context(RuntimeTaskContext::default());
        let background_wave = background_context
            .acquire_io_wave(NonZeroUsize::MIN)
            .unwrap()
            .unwrap();
        let snapshot = governor.snapshot();
        assert_eq!(snapshot.active_foreground_io_slots, 4);
        assert_eq!(snapshot.active_background_io_slots, 1);
        {
            let mut state = mutex_lock(&governor.inner.state);
            assert!(!try_reserve_io_wave(
                &mut state,
                RuntimeWorkPriority::Foreground,
                1,
            ));
        }

        let blocked_context =
            second.bind_task_context(RuntimeTaskContext::with_timeout(Duration::from_millis(10)));
        assert_eq!(
            blocked_context
                .acquire_io_wave(NonZeroUsize::MIN)
                .unwrap_err(),
            RuntimeIoWaveError::Stopped(RuntimeCancellationReason::DeadlineExceeded)
        );

        let second_context = second.bind_task_context(RuntimeTaskContext::default());
        assert_eq!(
            second_context
                .acquire_io_wave(NonZeroUsize::new(5).unwrap())
                .unwrap_err(),
            RuntimeIoWaveError::ReservationExceeded {
                requested_slots: 5,
                reserved_slots: 4,
            }
        );
        drop(background_wave);
        drop(wave);
        let snapshot = governor.snapshot();
        assert_eq!(snapshot.active_foreground_io_slots, 0);
        assert_eq!(snapshot.active_background_io_slots, 0);

        let next_wave = second_context
            .try_acquire_io_wave(NonZeroUsize::new(4).unwrap())
            .unwrap();
        let hawdb_core::RuntimeIoWaveTryAcquire::Acquired(Some(next_wave)) = next_wave else {
            panic!("released wave capacity must be immediately acquirable");
        };
        assert_eq!(governor.snapshot().active_foreground_io_slots, 4);
        drop(next_wave);
    }

    #[test]
    fn task_scoped_io_keeps_its_conservative_lifetime_reservation() {
        let governor = governor(4, 4 * 1024 * 1024 * 1024);
        let request = RuntimeWorkRequest::io(RuntimeWorkPriority::Foreground, 4, 0);
        let permit = governor.try_admit(request).unwrap();
        assert_eq!(governor.snapshot().active_foreground_io_slots, 4);

        let context =
            permit.bind_task_context(RuntimeTaskContext::with_timeout(Duration::from_millis(10)));
        let wave = context
            .acquire_io_wave(NonZeroUsize::new(4).unwrap())
            .unwrap()
            .unwrap();
        assert_eq!(
            context
                .child()
                .acquire_io_wave(NonZeroUsize::MIN)
                .unwrap_err(),
            RuntimeIoWaveError::Stopped(RuntimeCancellationReason::DeadlineExceeded)
        );
        drop(wave);

        let error = governor.try_admit(request).unwrap_err();
        assert_eq!(error.code, RuntimeAdmissionCode::IoSaturated);
        assert!(error.is_retryable());

        drop(permit);
        assert_eq!(governor.snapshot().active_foreground_io_slots, 0);
    }

    #[test]
    fn oversized_result_is_rejected_without_waiting() {
        let governor = governor(4, 1024 * 1024 * 1024);
        let error = governor
            .try_admit(RuntimeWorkRequest::foreground_query(
                0,
                SHARED_HOST_RESULT_BUDGET_BYTES + 1,
            ))
            .unwrap_err();
        assert_eq!(error.code, RuntimeAdmissionCode::ResultBudgetExceeded);
        assert!(!error.is_retryable());
    }

    #[test]
    fn adaptive_update_shrinks_new_admission_without_revoking_permits() {
        let governor = governor(4, 1024 * 1024 * 1024);
        let permit = governor
            .try_admit(
                RuntimeWorkRequest::blocking_cpu(
                    RuntimeWorkPriority::Foreground,
                    128 * 1024 * 1024,
                )
                .with_cpu_slots(2),
            )
            .unwrap();
        assert!(governor.update_resources(resources(1, 64 * 1024 * 1024)));
        let snapshot = governor.snapshot();
        assert_eq!(snapshot.limits.effective_cpu_slots.get(), 1);
        assert!(snapshot.overcommitted);
        let error = governor
            .try_admit(RuntimeWorkRequest::blocking_cpu(
                RuntimeWorkPriority::Foreground,
                1,
            ))
            .unwrap_err();
        assert!(error.is_retryable());
        drop(permit);
        assert!(!governor.snapshot().overcommitted);
    }

    /// A cgroup policy change may lower capacity below an active reservation.
    /// The governor cannot revoke memory already handed to the operation, so
    /// it reports overcommit and blocks new work until release closes the gap.
    #[test]
    fn capacity_shrink_preserves_active_permits_and_blocks_new_admission() {
        let snapshot = |limit: u64| {
            RuntimeResourceSnapshot::from_parts(
                RuntimeResourceBudget::from_limits(NonZeroUsize::new(4).unwrap(), None, None),
                RuntimeMemorySnapshot::from_limits(
                    Some(8 * 1024 * 1024 * 1024),
                    Some(6 * 1024 * 1024 * 1024),
                    Some(limit),
                    None,
                    Some(0),
                ),
            )
        };
        let governor = RuntimeGovernor::new(
            RuntimeGovernorConfig::shared_host(),
            snapshot(2 * 1024 * 1024 * 1024),
            IoConcurrencyBudget::new(4, 1),
        );
        let permit = governor
            .try_admit(RuntimeWorkRequest::blocking_cpu(
                RuntimeWorkPriority::Foreground,
                256 * 1024 * 1024,
            ))
            .unwrap();

        assert!(governor.update_resources(snapshot(128 * 1024 * 1024)));
        let shrunk = governor.snapshot();
        assert_eq!(shrunk.limits.memory_capacity_bytes, 32 * 1024 * 1024);
        assert_eq!(shrunk.admitted_memory_bytes, 256 * 1024 * 1024);
        assert!(shrunk.overcommitted);

        let error = governor
            .try_admit(RuntimeWorkRequest::blocking_cpu(
                RuntimeWorkPriority::Foreground,
                1,
            ))
            .unwrap_err();
        assert_eq!(error.code, RuntimeAdmissionCode::MemorySaturated);
        assert!(error.is_retryable());

        drop(permit);
        let recovered = governor.snapshot();
        assert_eq!(recovered.admitted_memory_bytes, 0);
        assert!(!recovered.overcommitted);
    }

    #[test]
    fn zero_capacity_rejects_nonzero_memory_without_waiting() {
        let governor = RuntimeGovernor::new(
            RuntimeGovernorConfig::shared_host(),
            RuntimeResourceSnapshot::from_parts(
                RuntimeResourceBudget::from_limits(NonZeroUsize::new(4).unwrap(), None, None),
                RuntimeMemorySnapshot::from_limits(
                    Some(8 * 1024 * 1024 * 1024),
                    Some(6 * 1024 * 1024 * 1024),
                    Some(0),
                    None,
                    Some(u64::MAX),
                ),
            ),
            IoConcurrencyBudget::new(4, 1),
        );
        let snapshot = governor.snapshot();
        assert_eq!(snapshot.limits.memory_capacity_bytes, 0);
        assert_eq!(snapshot.limits.memory_budget_bytes, 0);

        let error = governor
            .try_admit(RuntimeWorkRequest::blocking_cpu(
                RuntimeWorkPriority::Foreground,
                1,
            ))
            .unwrap_err();
        assert_eq!(error.code, RuntimeAdmissionCode::MemorySaturated);
        assert!(!error.is_retryable());
    }

    #[derive(Debug, Default)]
    struct RecordingTelemetry {
        events: Mutex<Vec<RuntimeTelemetryEvent>>,
    }

    impl RuntimeTelemetrySink for RecordingTelemetry {
        fn record_runtime(&self, event: RuntimeTelemetryEvent) {
            mutex_lock(&self.events).push(event);
        }
    }

    #[test]
    fn typed_telemetry_records_bounded_rejection_and_wait_dimensions() {
        let governor = governor(1, 1024 * 1024 * 1024);
        let telemetry = Arc::new(RecordingTelemetry::default());
        governor.set_telemetry_sink(Some(telemetry.clone()));
        let permit = governor
            .try_admit(RuntimeWorkRequest::blocking_cpu(
                RuntimeWorkPriority::Foreground,
                0,
            ))
            .unwrap();
        let error = governor
            .try_admit(RuntimeWorkRequest::blocking_cpu(
                RuntimeWorkPriority::Foreground,
                0,
            ))
            .unwrap_err();
        let terminal_error = governor
            .try_admit(RuntimeWorkRequest::blocking_cpu(
                RuntimeWorkPriority::Foreground,
                u64::MAX,
            ))
            .unwrap_err();
        governor.record_admission_wait(permit.request(), error.code, 37);
        governor.record_cancellation(RuntimeCancellationReason::Cancelled);
        governor.record_cancellation(RuntimeCancellationReason::ResourceExhausted);
        drop(permit);

        let events = mutex_lock(&telemetry.events);
        assert_eq!(events[0].kind, RuntimeTelemetryEventKind::Admitted);
        assert!(error.is_retryable());
        assert!(!terminal_error.is_retryable());
        assert!(events.iter().any(|event| {
            event.kind == RuntimeTelemetryEventKind::AdmissionRejected
                && event.retryable == Some(true)
        }));
        assert!(events.iter().any(|event| {
            event.kind == RuntimeTelemetryEventKind::AdmissionRejected
                && event.retryable == Some(false)
        }));
        assert!(events.iter().any(
            |event| event.kind == RuntimeTelemetryEventKind::AdmissionWait
                && event.elapsed_micros == 37
        ));
        assert!(events
            .iter()
            .any(|event| event.kind == RuntimeTelemetryEventKind::Cancelled));
        assert!(events
            .iter()
            .any(|event| event.kind == RuntimeTelemetryEventKind::Completed));
        let snapshot = governor.snapshot();
        assert_eq!(snapshot.admission_rejections, 1);
        assert_eq!(snapshot.cancellations, 2);
        assert_eq!(snapshot.retryable_admission_rejections, 1);
    }

    /// A saturated cgroup must reject new admissions even when the hard
    /// limit is large: with `memory.current == memory.max` the governor
    /// cannot distinguish anonymous saturation from reclaimable file
    /// pages, so admitting anything risks a kernel OOM kill — the failure
    /// the admission gate exists to prevent. Sensed zero headroom is
    /// authoritative; environments whose own artifacts consume the
    /// instance's memory must provision more, not weaken admission.
    ///
    /// Saturation is a transient state: the request fits the container's
    /// stable capacity, so the rejection reports retryable and waiting
    /// admissions ride the resource refresh.
    #[test]
    fn saturated_cgroup_rejects_admissions_despite_a_large_hard_limit() {
        let limit = 512 * 1024 * 1024;
        let governor = RuntimeGovernor::new(
            RuntimeGovernorConfig::shared_host(),
            RuntimeResourceSnapshot::from_parts(
                RuntimeResourceBudget::from_limits(NonZeroUsize::new(4).unwrap(), None, None),
                RuntimeMemorySnapshot::from_limits(
                    Some(8 * 1024 * 1024 * 1024),
                    Some(6 * 1024 * 1024 * 1024),
                    Some(limit),
                    None,
                    Some(limit),
                ),
            ),
            IoConcurrencyBudget::new(4, 1),
        );
        assert_eq!(governor.snapshot().limits.memory_budget_bytes, 0);
        let error = governor
            .try_admit(RuntimeWorkRequest::blocking_cpu(
                RuntimeWorkPriority::Foreground,
                48 * 1024 * 1024,
            ))
            .unwrap_err();
        assert_eq!(error.code, RuntimeAdmissionCode::MemorySaturated);
        assert!(error.is_retryable());
        assert_eq!(
            governor.snapshot().limits.memory_capacity_bytes,
            128 * 1024 * 1024
        );
    }

    /// A request above the stable capacity can never be satisfied by
    /// waiting, so it stays non-retryable regardless of current headroom.
    #[test]
    fn over_capacity_requests_stay_non_retryable() {
        let limit = 512 * 1024 * 1024;
        let governor = RuntimeGovernor::new(
            RuntimeGovernorConfig::shared_host(),
            RuntimeResourceSnapshot::from_parts(
                RuntimeResourceBudget::from_limits(NonZeroUsize::new(4).unwrap(), None, None),
                RuntimeMemorySnapshot::from_limits(
                    Some(8 * 1024 * 1024 * 1024),
                    Some(6 * 1024 * 1024 * 1024),
                    Some(limit),
                    None,
                    Some(0),
                ),
            ),
            IoConcurrencyBudget::new(4, 1),
        );
        let error = governor
            .try_admit(RuntimeWorkRequest::blocking_cpu(
                RuntimeWorkPriority::Foreground,
                600 * 1024 * 1024,
            ))
            .unwrap_err();
        assert_eq!(error.code, RuntimeAdmissionCode::MemorySaturated);
        assert!(!error.is_retryable());
    }
    /// A statically unsatisfiable request must terminate non-retryably even
    /// when a dynamic gate (here: the foreground task slots) is saturated at
    /// submission time — otherwise a waiter polls forever for an admission
    /// that can never come.
    #[test]
    fn over_capacity_while_task_saturated_stays_non_retryable() {
        let governor = governor(2, 4 * 1024 * 1024 * 1024);
        let first = governor
            .try_admit(RuntimeWorkRequest::blocking_cpu(
                RuntimeWorkPriority::Foreground,
                1024,
            ))
            .unwrap();
        let second = governor
            .try_admit(RuntimeWorkRequest::blocking_cpu(
                RuntimeWorkPriority::Foreground,
                1024,
            ))
            .unwrap();
        let capacity = governor.snapshot().limits.memory_capacity_bytes;
        let error = governor
            .try_admit(RuntimeWorkRequest::blocking_cpu(
                RuntimeWorkPriority::Foreground,
                capacity + 1,
            ))
            .unwrap_err();
        assert_eq!(error.code, RuntimeAdmissionCode::MemorySaturated);
        assert!(!error.is_retryable());
        drop(first);
        drop(second);
    }

    /// Critical memory pressure gates background work retryably, but an
    /// over-capacity background request is still a terminal rejection.
    #[test]
    fn over_capacity_under_critical_pressure_stays_non_retryable() {
        let limit = 512 * 1024 * 1024;
        let governor = RuntimeGovernor::new(
            RuntimeGovernorConfig::shared_host(),
            RuntimeResourceSnapshot::from_parts(
                RuntimeResourceBudget::from_limits(NonZeroUsize::new(4).unwrap(), None, None),
                RuntimeMemorySnapshot::from_limits(
                    Some(8 * 1024 * 1024 * 1024),
                    Some(6 * 1024 * 1024 * 1024),
                    Some(limit),
                    Some(limit / 2),
                    Some(limit),
                ),
            ),
            IoConcurrencyBudget::new(4, 1),
        );
        assert_eq!(
            governor.snapshot().resources.memory.pressure,
            RuntimeMemoryPressure::Critical
        );
        let capacity = governor.snapshot().limits.memory_capacity_bytes;
        let error = governor
            .try_admit(RuntimeWorkRequest::blocking_cpu(
                RuntimeWorkPriority::Background,
                capacity + 1,
            ))
            .unwrap_err();
        assert_eq!(error.code, RuntimeAdmissionCode::MemorySaturated);
        assert!(!error.is_retryable());
    }

    #[test]
    fn lazy_permit_skips_unbound_arcs_and_zero_slot_io_still_rejects() {
        let governor = RuntimeGovernor::new(
            RuntimeGovernorConfig::shared_host(),
            RuntimeResourceSnapshot::from_parts(
                RuntimeResourceBudget::from_limits(NonZeroUsize::new(4).unwrap(), None, None),
                RuntimeMemorySnapshot::from_limits(Some(1 << 30), Some(1 << 30), None, None, None),
            ),
            IoConcurrencyBudget::new(4, 1),
        );
        assert_eq!(
            governor.result_budget_bytes(),
            governor.snapshot().limits.result_budget_bytes
        );

        let permit = governor
            .try_admit(RuntimeWorkRequest::foreground_query(64 * 1024, 0))
            .unwrap();
        assert!(permit.memory_target.get().is_none());
        assert!(permit.io_wave_controller.get().is_none());

        let cpu_io = permit.bind_cpu_and_io(RuntimeTaskContext::default());
        assert!(permit.memory_target.get().is_none());
        assert!(cpu_io.memory_reservation().is_none());
        assert!(cpu_io.memory_controller().is_none());
        assert!(cpu_io
            .io_wave_controller()
            .unwrap()
            .try_acquire(NonZeroUsize::MIN, &cpu_io)
            .is_err());

        let context = permit.bind_task_context(RuntimeTaskContext::default());
        assert!(permit.memory_target.get().is_some());
        // Zero-slot permits reuse the singleton controller without initializing a per-permit cell.
        assert!(permit.io_wave_controller.get().is_none());
        let io_err = context
            .io_wave_controller()
            .expect("zero-slot controller still attached")
            .try_acquire(NonZeroUsize::new(1).unwrap(), &context)
            .unwrap_err();
        assert_eq!(
            io_err,
            RuntimeIoWaveError::ReservationExceeded {
                requested_slots: 1,
                reserved_slots: 0,
            }
        );
        drop(permit);
    }

    #[test]
    fn admitted_waiter_drop_does_not_reacquire_governor_state_lock() {
        let governor = RuntimeGovernor::new(
            RuntimeGovernorConfig::shared_host(),
            RuntimeResourceSnapshot::from_parts(
                RuntimeResourceBudget::from_limits(NonZeroUsize::new(4).unwrap(), None, None),
                RuntimeMemorySnapshot::from_limits(Some(1 << 30), Some(1 << 30), None, None, None),
            ),
            IoConcurrencyBudget::new(4, 1),
        );
        let waiter = governor.admission_waiter(RuntimeWorkPriority::Foreground);
        let permit = governor
            .try_admit_waiter(&waiter, RuntimeWorkRequest::foreground_query(64 * 1024, 0))
            .unwrap();
        assert!(!waiter.queued.load(Ordering::Acquire));

        let guard = mutex_lock(&governor.inner.state);
        std::thread::scope(|scope| {
            let (tx, rx) = std::sync::mpsc::channel();
            let handle = scope.spawn(move || {
                drop(waiter);
                tx.send(()).unwrap();
            });
            let completed = rx.recv_timeout(Duration::from_secs(5)).is_ok();
            drop(guard);
            handle.join().unwrap();
            assert!(
                completed,
                "already-admitted waiter drop must not lock governor.state"
            );
        });
        drop(permit);
    }

    #[test]
    fn admit_waiting_fast_path_preserves_uncontended_counters_and_telemetry_gate() {
        #[derive(Debug, Default)]
        struct CountingSink {
            events: Mutex<Vec<RuntimeTelemetryEventKind>>,
        }
        impl RuntimeTelemetrySink for CountingSink {
            fn record_runtime(&self, event: RuntimeTelemetryEvent) {
                mutex_lock(&self.events).push(event.kind);
            }
        }

        let governor = RuntimeGovernor::new(
            RuntimeGovernorConfig::shared_host(),
            RuntimeResourceSnapshot::from_parts(
                RuntimeResourceBudget::from_limits(NonZeroUsize::new(4).unwrap(), None, None),
                RuntimeMemorySnapshot::from_limits(Some(1 << 30), Some(1 << 30), None, None, None),
            ),
            IoConcurrencyBudget::new(4, 1),
        );
        assert!(!governor.inner.has_telemetry.load(Ordering::Acquire));
        let context = RuntimeTaskContext::default();
        let permit = governor
            .admit_waiting(
                RuntimeWorkRequest::foreground_query(64 * 1024, 0),
                &context,
                None,
            )
            .unwrap();
        let snap = governor.snapshot();
        assert_eq!(snap.admissions, 1);
        assert_eq!(snap.retryable_admission_rejections, 0);
        assert_eq!(snap.queued_admission_waiters, 0);
        drop(permit);

        let sink = Arc::new(CountingSink::default());
        governor.set_telemetry_sink(Some(sink.clone()));
        assert!(governor.inner.has_telemetry.load(Ordering::Acquire));
        let permit = governor
            .admit_waiting(
                RuntimeWorkRequest::foreground_query(64 * 1024, 0),
                &context,
                None,
            )
            .unwrap();
        drop(permit);
        assert_eq!(
            *mutex_lock(&sink.events),
            vec![
                RuntimeTelemetryEventKind::Admitted,
                RuntimeTelemetryEventKind::Completed,
            ]
        );
        governor.set_telemetry_sink(None);
        assert!(!governor.inner.has_telemetry.load(Ordering::Acquire));
        drop(
            governor
                .try_admit(RuntimeWorkRequest::foreground_query(64 * 1024, 0))
                .unwrap(),
        );
        assert_eq!(mutex_lock(&sink.events).len(), 2);
    }
}

#[cfg(test)]
mod fitted_request_tests {
    use super::*;

    const MIB: u64 = 1 << 20;

    #[test]
    fn a_request_that_fits_is_unchanged() {
        let request = RuntimeWorkRequest::foreground_query(100 * MIB, 20 * MIB);
        let fitted = request.fitted_to_memory_capacity(256 * MIB);
        assert_eq!(fitted.memory_bytes, 100 * MIB);
        assert_eq!(fitted.result_bytes, 20 * MIB);
    }

    #[test]
    fn an_oversized_request_is_shrunk_to_the_capacity() {
        let request = RuntimeWorkRequest::foreground_query(256 * MIB, 64 * MIB);
        let fitted = request.fitted_to_memory_capacity(128 * MIB);
        // Half of the capacity: 16 MiB (a quarter of it) for results, the rest
        // for working memory.
        assert_eq!(fitted.result_bytes, 16 * MIB);
        assert_eq!(fitted.memory_bytes, 48 * MIB);
        assert!(!fitted.exceeds_memory_capacity(128 * MIB));
    }

    #[test]
    fn retained_memory_is_never_released_to_fit() {
        let request = RuntimeWorkRequest::foreground_query(256 * MIB, 0)
            .with_retained_memory_bytes(200 * MIB);
        let over = request.fitted_to_memory_capacity(128 * MIB);
        assert_eq!(
            over.memory_bytes,
            256 * MIB,
            "impossible requests stay refused"
        );
        let fitted = request.fitted_to_memory_capacity(300 * MIB);
        assert_eq!(fitted.memory_bytes, 50 * MIB);
        assert_eq!(fitted.retained_memory_bytes, 200 * MIB);
    }

    #[test]
    fn retained_memory_leaving_no_room_for_nonzero_budget_stays_unfitted() {
        let request = RuntimeWorkRequest::foreground_query(256 * MIB, 64 * MIB)
            .with_retained_memory_bytes(16 * MIB - 6);
        let unfitted = request.fitted_to_memory_capacity(16 * MIB);
        assert_eq!(unfitted.memory_bytes, 256 * MIB);
        assert_eq!(unfitted.result_bytes, 64 * MIB);
    }
}
