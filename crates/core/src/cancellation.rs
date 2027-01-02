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

use crate::time::{Duration, Instant};
use std::collections::{BTreeMap, BTreeSet};
use std::error::Error;
use std::fmt::Debug;
use std::fmt::{self, Display, Formatter};
use std::future::Future;
use std::num::NonZeroUsize;
use std::pin::Pin;
use std::sync::atomic::{AtomicU64, AtomicU8, Ordering};
use std::sync::{Arc, Mutex, Weak};
use std::task::{Context, Poll, Waker};

const NOT_CANCELLED: u8 = 0;
const CANCELLED: u8 = 1;
const RESOURCE_EXHAUSTED: u8 = 2;

#[derive(Debug, Clone)]
pub struct RuntimeCancellationToken {
    /// `None` represents an immutable uncancelled token with zero heap
    /// allocation (`Option<Arc<_>>` has the same size as `Arc<_>`).
    state: Option<Arc<RuntimeCancellationState>>,
}

#[derive(Debug)]
struct RuntimeCancellationState {
    cancellation_reason: AtomicU8,
    /// Filled from the front: a second parent implies a first one, so a
    /// root token is recognized by `parents[0].is_none()` alone.
    parents: [Option<RuntimeCancellationToken>; 2],
    next_waiter_id: AtomicU64,
    waiters: Mutex<BTreeMap<u64, Waker>>,
}

impl Default for RuntimeCancellationToken {
    fn default() -> Self {
        Self {
            state: Some(Arc::new(RuntimeCancellationState {
                cancellation_reason: AtomicU8::new(NOT_CANCELLED),
                parents: [None, None],
                next_waiter_id: AtomicU64::new(1),
                waiters: Mutex::new(BTreeMap::new()),
            })),
        }
    }
}

impl RuntimeCancellationToken {
    pub fn new() -> Self {
        Self::default()
    }

    /// Returns a zero-allocation token that can never transition to cancelled.
    ///
    /// Intended for internal fallback paths that only poll cancellation state
    /// when a caller supplied no cancellation token. Calling [`Self::cancel`]
    /// or [`Self::cancel_for_resource_exhaustion`] returns `false`.
    #[inline]
    pub const fn uncancelled() -> Self {
        Self { state: None }
    }

    pub fn cancel(&self) -> bool {
        self.cancel_with_code(CANCELLED)
    }

    /// Stops cooperating siblings after an unrecoverable resource refusal.
    /// The first local cancellation cause is retained. Cancelling a child does
    /// not cancel its parent; the operation must still return its original error.
    pub fn cancel_for_resource_exhaustion(&self) -> bool {
        self.cancel_with_code(RESOURCE_EXHAUSTED)
    }

    fn cancel_with_code(&self, reason: u8) -> bool {
        let Some(state) = self.state.as_ref() else {
            return false;
        };
        if state
            .cancellation_reason
            .compare_exchange(NOT_CANCELLED, reason, Ordering::AcqRel, Ordering::Acquire)
            .is_err()
        {
            return false;
        }
        let waiters = {
            let mut waiters = state
                .waiters
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            std::mem::take(&mut *waiters)
        };
        for (_, waiter) in waiters {
            waiter.wake();
        }
        true
    }

    #[inline]
    pub fn is_cancelled(&self) -> bool {
        self.reason().is_some()
    }

    /// Hot path of every cooperative cancellation check (#1651): one
    /// acquire load of this token's own state, inlined into the caller. Only
    /// a token that is cancelled or has parents takes the out-of-line walk,
    /// which selects the same reason in the same depth-first order.
    #[inline]
    fn reason(&self) -> Option<RuntimeCancellationReason> {
        let state = self.state.as_ref()?;
        let code = state.cancellation_reason.load(Ordering::Acquire);
        if code == NOT_CANCELLED && state.parents[0].is_none() {
            return None;
        }
        Self::reason_of(state, code)
    }

    #[cold]
    #[inline(never)]
    fn reason_of(state: &RuntimeCancellationState, code: u8) -> Option<RuntimeCancellationReason> {
        match code {
            CANCELLED => Some(RuntimeCancellationReason::Cancelled),
            RESOURCE_EXHAUSTED => Some(RuntimeCancellationReason::ResourceExhausted),
            _ => state
                .parents
                .iter()
                .flatten()
                .find_map(RuntimeCancellationToken::reason),
        }
    }

    pub fn child(&self) -> Self {
        if self.state.is_none() {
            return Self::new();
        }
        Self {
            state: Some(Arc::new(RuntimeCancellationState {
                cancellation_reason: AtomicU8::new(NOT_CANCELLED),
                parents: [Some(self.clone()), None],
                next_waiter_id: AtomicU64::new(1),
                waiters: Mutex::new(BTreeMap::new()),
            })),
        }
    }

    fn linked(&self, other: &Self) -> Self {
        match (&self.state, &other.state) {
            (None, None) => Self::new(),
            (Some(_), None) => self.child(),
            (None, Some(_)) => other.child(),
            (Some(left), Some(right)) if Arc::ptr_eq(left, right) => self.child(),
            (Some(_), Some(_)) => Self {
                state: Some(Arc::new(RuntimeCancellationState {
                    cancellation_reason: AtomicU8::new(NOT_CANCELLED),
                    parents: [Some(self.clone()), Some(other.clone())],
                    next_waiter_id: AtomicU64::new(1),
                    waiters: Mutex::new(BTreeMap::new()),
                })),
            },
        }
    }

    /// Resolves when this token or any parent token is cancelled.
    pub fn cancelled(&self) -> RuntimeCancellationFuture<'_> {
        RuntimeCancellationFuture {
            token: self,
            registrations: Vec::new(),
        }
    }
}

struct RuntimeCancellationRegistration {
    state: Weak<RuntimeCancellationState>,
    waiter_id: u64,
}

/// A runtime-neutral future returned by [`RuntimeCancellationToken::cancelled`].
pub struct RuntimeCancellationFuture<'a> {
    token: &'a RuntimeCancellationToken,
    registrations: Vec<RuntimeCancellationRegistration>,
}

impl Future for RuntimeCancellationFuture<'_> {
    type Output = ();

    fn poll(mut self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<Self::Output> {
        if self.token.is_cancelled() {
            return Poll::Ready(());
        }

        if self.token.state.is_none() {
            return Poll::Pending;
        }
        if self.registrations.is_empty() {
            let mut pending = vec![self.token];
            let mut visited = BTreeSet::new();
            while let Some(current) = pending.pop() {
                let Some(state) = current.state.as_ref() else {
                    continue;
                };
                if !visited.insert(Arc::as_ptr(state)) {
                    continue;
                }
                let waiter_id = state.next_waiter_id.fetch_add(1, Ordering::Relaxed);
                state
                    .waiters
                    .lock()
                    .unwrap_or_else(|poisoned| poisoned.into_inner())
                    .insert(waiter_id, context.waker().clone());
                self.registrations.push(RuntimeCancellationRegistration {
                    state: Arc::downgrade(state),
                    waiter_id,
                });
                pending.extend(state.parents.iter().flatten());
            }
        } else {
            for registration in &self.registrations {
                if let Some(state) = registration.state.upgrade()
                    && let Some(waiter) = state
                        .waiters
                        .lock()
                        .unwrap_or_else(|poisoned| poisoned.into_inner())
                        .get_mut(&registration.waiter_id)
                    && !waiter.will_wake(context.waker())
                {
                    *waiter = context.waker().clone();
                }
            }
        }

        if self.token.is_cancelled() {
            Poll::Ready(())
        } else {
            Poll::Pending
        }
    }
}

impl Drop for RuntimeCancellationFuture<'_> {
    fn drop(&mut self) {
        for registration in &self.registrations {
            if let Some(state) = registration.state.upgrade() {
                state
                    .waiters
                    .lock()
                    .unwrap_or_else(|poisoned| poisoned.into_inner())
                    .remove(&registration.waiter_id);
            }
        }
    }
}

/// A drop guard for one admitted storage I/O wave.
pub trait RuntimeIoWavePermit: Debug + Send {}

impl<T: Debug + Send> RuntimeIoWavePermit for T {}

/// Execution-owned hook for cooperatively yielding a long-running background
/// permit when another waiter is queued on the runtime governor.
pub trait RuntimeYieldController: Debug + Send + Sync {
    /// Yields and reacquires execution capacity if another waiter is queued.
    fn maybe_yield(&self) -> crate::Result<()>;

    /// Total number of cooperative yields performed by this controller.
    fn yield_count(&self) -> u64 {
        0
    }
}

/// Execution-owned hook for acquiring the I/O capacity declared at admission.
pub trait RuntimeIoWaveController: Debug + Send + Sync {
    /// Attempts to acquire one I/O wave without blocking the calling thread.
    ///
    /// `Ok(None)` means that the reservation is currently saturated. Async
    /// runtime adapters must yield before retrying instead of spinning.
    fn try_acquire(
        &self,
        slots: NonZeroUsize,
        context: &RuntimeTaskContext,
    ) -> Result<Option<Box<dyn RuntimeIoWavePermit>>, RuntimeIoWaveError>;

    fn acquire(
        &self,
        slots: NonZeroUsize,
        context: &RuntimeTaskContext,
    ) -> Result<Box<dyn RuntimeIoWavePermit>, RuntimeIoWaveError>;
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RuntimeIoWaveError {
    Stopped(RuntimeCancellationReason),
    ReservationExceeded {
        requested_slots: usize,
        reserved_slots: usize,
    },
}

#[derive(Debug)]
pub enum RuntimeIoWaveTryAcquire {
    /// Capacity is available. Ungoverned contexts carry no permit.
    Acquired(Option<Box<dyn RuntimeIoWavePermit>>),
    /// Capacity is currently saturated and the caller should yield.
    Pending,
}

impl Display for RuntimeIoWaveError {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> fmt::Result {
        match self {
            Self::Stopped(reason) => write!(formatter, "runtime I/O wave stopped: {reason}"),
            Self::ReservationExceeded {
                requested_slots,
                reserved_slots,
            } => write!(
                formatter,
                "runtime I/O wave requested {requested_slots} slots, exceeding the {reserved_slots}-slot reservation"
            ),
        }
    }
}

impl Error for RuntimeIoWaveError {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        match self {
            Self::Stopped(reason) => Some(reason),
            Self::ReservationExceeded { .. } => None,
        }
    }
}

mod admission;
mod memory;
mod work;
pub use admission::{
    RuntimeAdmissionTrace, RuntimeAdmissionWait, RuntimeWorkPriority,
    DEFAULT_MAINTENANCE_ADMISSION_WAIT,
};
pub use memory::{
    RuntimeMemoryBenefit, RuntimeMemoryBenefitGuard, RuntimeMemoryController, RuntimeMemoryError,
    RuntimeMemoryPermit, RuntimeMemoryPhase, RuntimeMemoryTarget,
};

#[derive(Debug, Clone)]
pub struct RuntimeTaskContext {
    cancellation: RuntimeCancellationToken,
    deadline: Option<Instant>,
    admitted_parallelism: NonZeroUsize,
    executor_thread_limit: Option<NonZeroUsize>,
    memory_reservation: Option<RuntimeMemoryReservation>,
    memory_controller: Option<Arc<dyn RuntimeMemoryController>>,
    memory_target: Option<Arc<dyn RuntimeMemoryTarget>>,
    io_wave_controller: Option<Arc<dyn RuntimeIoWaveController>>,
    yield_controller: Option<Arc<dyn RuntimeYieldController>>,
    work_budget: Option<Arc<work::RuntimeWorkBudget>>,
    admission_priority: RuntimeWorkPriority,
    admission_queue_priority: RuntimeWorkPriority,
    /// `None` until a caller sets a policy; it then reads as
    /// [`RuntimeAdmissionWait::Refuse`].
    admission_wait: Option<RuntimeAdmissionWait>,
    admission_trace: Option<RuntimeAdmissionTrace>,
}

/// Memory already reserved for one task by the runtime governor.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RuntimeMemoryReservation {
    memory_bytes: u64,
    result_bytes: u64,
}

impl RuntimeMemoryReservation {
    pub const fn new(memory_bytes: u64, result_bytes: u64) -> Self {
        Self {
            memory_bytes,
            result_bytes,
        }
    }

    pub const fn memory_bytes(self) -> u64 {
        self.memory_bytes
    }

    pub const fn result_bytes(self) -> u64 {
        self.result_bytes
    }

    pub const fn intersect(self, other: Self) -> Self {
        Self {
            memory_bytes: if self.memory_bytes < other.memory_bytes {
                self.memory_bytes
            } else {
                other.memory_bytes
            },
            result_bytes: if self.result_bytes < other.result_bytes {
                self.result_bytes
            } else {
                other.result_bytes
            },
        }
    }
}

impl RuntimeTaskContext {
    pub fn new(cancellation: RuntimeCancellationToken, deadline: Option<Instant>) -> Self {
        Self {
            cancellation,
            deadline,
            admitted_parallelism: NonZeroUsize::MIN,
            executor_thread_limit: None,
            memory_reservation: None,
            memory_controller: None,
            memory_target: None,
            io_wave_controller: None,
            yield_controller: None,
            work_budget: None,
            admission_priority: RuntimeWorkPriority::Foreground,
            admission_queue_priority: RuntimeWorkPriority::Foreground,
            admission_wait: None,
            admission_trace: None,
        }
    }

    pub fn without_deadline(cancellation: RuntimeCancellationToken) -> Self {
        Self::new(cancellation, None)
    }

    pub fn with_timeout(timeout: Duration) -> Self {
        Self::new(
            RuntimeCancellationToken::new(),
            Instant::now().checked_add(timeout),
        )
    }

    pub fn cancellation(&self) -> &RuntimeCancellationToken {
        &self.cancellation
    }

    pub fn child(&self) -> Self {
        Self {
            cancellation: self.cancellation.child(),
            deadline: self.deadline,
            admitted_parallelism: self.admitted_parallelism,
            executor_thread_limit: self.executor_thread_limit,
            memory_reservation: self.memory_reservation,
            memory_controller: self.memory_controller.clone(),
            memory_target: self.memory_target.clone(),
            io_wave_controller: self.io_wave_controller.clone(),
            yield_controller: self.yield_controller.clone(),
            work_budget: self.work_budget.clone(),
            admission_priority: self.admission_priority,
            admission_queue_priority: self.admission_queue_priority,
            admission_wait: self.admission_wait,
            admission_trace: self.admission_trace.clone(),
        }
    }

    /// Applies statement constraints without replacing an enclosing admission.
    /// Cancellation from either scope stops the statement; cancelling the combined
    /// scope does not cancel its parents. Budgets remain shared and can only tighten.
    /// Independent controllers cannot represent one admission and are rejected.
    pub fn constrained_by(&self, request: &Self) -> crate::Result<Self> {
        fn controller<T: ?Sized>(
            parent: &Option<Arc<T>>,
            request: &Option<Arc<T>>,
            resource: &str,
        ) -> crate::Result<Option<Arc<T>>> {
            match (parent, request) {
                (Some(parent), Some(request)) if !Arc::ptr_eq(parent, request) => {
                    Err(crate::HawDBError::Execution(format!(
                        "request task context carries a different {resource} admission"
                    )))
                }
                (Some(parent), _) => Ok(Some(parent.clone())),
                (_, request) => Ok(request.clone()),
            }
        }
        fn minimum<T: Ord + Copy>(left: Option<T>, right: Option<T>) -> Option<T> {
            match (left, right) {
                (Some(left), Some(right)) => Some(left.min(right)),
                (left, right) => left.or(right),
            }
        }
        Ok(Self {
            cancellation: self.cancellation.linked(&request.cancellation),
            deadline: minimum(self.deadline, request.deadline),
            admitted_parallelism: self.admitted_parallelism.min(request.admitted_parallelism),
            executor_thread_limit: minimum(
                self.executor_thread_limit,
                request.executor_thread_limit,
            ),
            memory_reservation: match (self.memory_reservation, request.memory_reservation) {
                (Some(parent), Some(request)) => Some(parent.intersect(request)),
                (parent, request) => parent.or(request),
            },
            memory_controller: controller(
                &self.memory_controller,
                &request.memory_controller,
                "memory",
            )?,
            memory_target: controller(
                &self.memory_target,
                &request.memory_target,
                "memory target",
            )?,
            io_wave_controller: controller(
                &self.io_wave_controller,
                &request.io_wave_controller,
                "I/O",
            )?,
            yield_controller: controller(
                &self.yield_controller,
                &request.yield_controller,
                "yield",
            )?,
            work_budget: work::RuntimeWorkBudget::intersect(
                &self.work_budget,
                &request.work_budget,
            ),
            // Either scope may lower the priority; neither may raise it. The
            // enclosing wait policy wins unless it only refuses.
            admission_priority: self
                .admission_priority
                .lowered_by(request.admission_priority),
            admission_queue_priority: self
                .admission_queue_priority
                .lowered_by(request.admission_queue_priority),
            // An inner explicit policy wins over an enclosing Refuse; an
            // explicit Refuse with nothing set inside stays explicit, so it
            // is never mistaken for an unset policy (#2073).
            admission_wait: match self.admission_wait {
                None => request.admission_wait,
                Some(RuntimeAdmissionWait::Refuse) => {
                    request.admission_wait.or(self.admission_wait)
                }
                wait => wait,
            },
            admission_trace: self
                .admission_trace
                .clone()
                .or_else(|| request.admission_trace.clone()),
        })
    }

    /// Selects the resource pool (and queue rank) of runtime admissions made
    /// for this task.
    ///
    /// Synchronous embedded entry points (`EmbeddedStoreHandle` reads,
    /// queries and typed maintenance) admit at the lower of this priority and
    /// the priority the operation would otherwise use: a context can move
    /// foreground work into the Background pool, never promote background
    /// maintenance. Defaults to `Foreground`. The Background pool has its own
    /// task limit and I/O depth (one task on hosts with fewer than eight
    /// CPUs) and yields under critical memory pressure.
    ///
    /// The Background pool is shared with automatic checkpoints and other
    /// maintenance. Work that holds it -- in particular a long read -- delays
    /// the checkpoint that committing writers may be waiting for, so prefer
    /// [`Self::with_admission_queue_priority`], which only lowers the queue
    /// rank. The context never moves a transaction into the Background pool: for a mutation
    /// this setting lowers only its queue rank, because its commit can depend
    /// on Background maintenance.
    pub fn with_admission_priority(mut self, priority: RuntimeWorkPriority) -> Self {
        self.admission_priority = priority;
        self
    }

    pub fn admission_priority(&self) -> RuntimeWorkPriority {
        self.admission_priority
    }

    /// Lowers only where this task's admissions rank in the governor's
    /// queue, keeping them in the resource pool of the operation (#1947).
    ///
    /// A `Background`-ranked waiter is ordered behind Foreground-ranked
    /// waiters (FIFO among equals, with one-time aging), and immediate
    /// Foreground requests may take free capacity ahead of it. Because it
    /// stays out of the Background pool, it can never hold the slot an
    /// automatic checkpoint needs. Defaults to `Foreground`; the effective
    /// rank is also lowered by [`Self::with_admission_priority`].
    pub fn with_admission_queue_priority(mut self, priority: RuntimeWorkPriority) -> Self {
        self.admission_queue_priority = priority;
        self
    }

    pub fn admission_queue_priority(&self) -> RuntimeWorkPriority {
        self.admission_queue_priority
    }

    /// Waits up to `timeout` in the runtime governor's priority-ordered
    /// admission queue instead of refusing at once when capacity is short.
    ///
    /// The wait window starts now. Ordering, highest first:
    ///
    /// 1. immediate (non-waiting) Foreground-ranked requests take free
    ///    capacity ahead of queued Background-ranked waiters until those have
    ///    queued for 100 ms, or always on a governor with strict Foreground
    ///    precedence (`RuntimeGovernor::set_foreground_preempts_queued_background`);
    /// 2. queued waiters by rank (see [`Self::with_admission_queue_priority`]),
    ///    Foreground before Background and FIFO within a rank, except that a
    ///    Background-ranked waiter queued for 100 ms is selected ahead of
    ///    Foreground-ranked waiters, at most once per Foreground waiter;
    /// 3. other immediate requests yield to the selected waiter with a
    ///    retryable `queued_ahead` refusal when they compete with it for a
    ///    resource it is short of (or would make it short of).
    ///
    /// When the window ends, the admission returns the typed
    /// `RuntimeAdmissionRefused` with the last shortage and `waited` set to
    /// the time queued; cancellation or the task deadline while queued returns
    /// `RuntimeTaskStopped`. A timeout that overflows the clock waits without
    /// an admission deadline. No store lock is held while queued. Attach a
    /// [`RuntimeAdmissionTrace`] to observe how long granted admissions queued.
    ///
    /// Never wait for an admission while holding another permit the queue
    /// head needs, such as inside a transaction or read-snapshot callback:
    /// the outer permit stays held, so on a one-CPU governor an unbounded
    /// nested wait without a task deadline never returns.
    pub fn with_admission_wait(self, timeout: crate::time::Duration) -> Self {
        let wait = Instant::now()
            .checked_add(timeout)
            .map_or(RuntimeAdmissionWait::Unbounded, RuntimeAdmissionWait::Until);
        self.with_admission_wait_policy(wait)
    }

    /// Like [`Self::with_admission_wait`] with an explicit policy, including
    /// [`RuntimeAdmissionWait::Refuse`] to restore the default. An explicitly
    /// set `Refuse` never waits, even in an operation that applies its own
    /// default wait to a context whose policy is unset (see
    /// [`Self::explicit_admission_wait`]).
    pub fn with_admission_wait_policy(mut self, wait: RuntimeAdmissionWait) -> Self {
        self.admission_wait = Some(wait);
        self
    }

    /// The admission wait policy; [`RuntimeAdmissionWait::Refuse`] when none
    /// was set.
    pub fn admission_wait(&self) -> RuntimeAdmissionWait {
        self.admission_wait.unwrap_or_default()
    }

    /// The admission wait policy a caller set explicitly, or `None` when it
    /// was left unset. An explicitly set [`RuntimeAdmissionWait::Refuse`]
    /// never waits; an unset policy lets an operation apply its own default
    /// wait (Consumer publication waits up to 5 s).
    pub fn explicit_admission_wait(&self) -> Option<RuntimeAdmissionWait> {
        self.admission_wait
    }

    /// The explicit admission wait policy, or a wait of `default` from now
    /// when the caller left it unset. An explicit
    /// [`RuntimeAdmissionWait::Refuse`] still refuses at once. A default that
    /// overflows the clock waits without an admission deadline.
    pub fn admission_wait_or_default(
        &self,
        default: crate::time::Duration,
    ) -> RuntimeAdmissionWait {
        self.admission_wait.unwrap_or_else(|| {
            Instant::now()
                .checked_add(default)
                .map_or(RuntimeAdmissionWait::Unbounded, RuntimeAdmissionWait::Until)
        })
    }

    /// The caller's deadline for an engine-internal wait that is not a
    /// governor admission, such as a commit waiting for the automatic
    /// checkpoint owner to make room or a registry operation waiting for the
    /// branch catalog lock: the earlier of the task deadline and an explicit
    /// [`RuntimeAdmissionWait::Until`] instant, or `None` when the caller set
    /// neither. Such a wait then applies its own documented default bound
    /// (5 s for both). `Refuse` and `Unbounded` set no deadline here, but a
    /// commit's drain wait honours them: `Refuse` requests one drain and
    /// returns `BranchBusy` when it completes no checkpoint, and `Unbounded`
    /// without a task deadline waits with no cap (cancellation still stops
    /// it at once, and a stalled checkpoint owner ends it with a typed
    /// refusal). The catalog-lock wait applies only the deadline.
    pub fn wait_deadline(&self) -> Option<Instant> {
        let until = match self.admission_wait {
            Some(RuntimeAdmissionWait::Until(until)) => Some(until),
            _ => None,
        };
        match (self.deadline, until) {
            (Some(deadline), Some(until)) => Some(deadline.min(until)),
            (deadline, until) => deadline.or(until),
        }
    }

    /// Records each runtime admission made for this task, and how long it
    /// queued, in a caller-held trace (see [`RuntimeAdmissionTrace`]).
    pub fn with_admission_trace(mut self, trace: RuntimeAdmissionTrace) -> Self {
        self.admission_trace = Some(trace);
        self
    }

    pub fn admission_trace(&self) -> Option<&RuntimeAdmissionTrace> {
        self.admission_trace.as_ref()
    }

    /// Called by admission adapters when they grant this task an admission.
    pub fn record_admission(&self, queued_for: crate::time::Duration) {
        if let Some(trace) = &self.admission_trace {
            trace.record(queued_for);
        }
    }

    /// Carries the CPU parallelism already reserved by the runtime governor.
    ///
    /// This is an execution ceiling, not a request to create worker threads.
    /// Executors must still apply their operator memory and input-size limits.
    pub fn with_admitted_parallelism(mut self, admitted_parallelism: NonZeroUsize) -> Self {
        self.admitted_parallelism = admitted_parallelism;
        self
    }

    pub fn admitted_parallelism(&self) -> NonZeroUsize {
        self.admitted_parallelism
    }

    /// Carries the physical executor-thread ceiling derived by the runtime governor.
    ///
    /// This is distinct from [`Self::admitted_parallelism`], which is the CPU
    /// reservation for one task. An absent limit denotes an ungoverned library call.
    pub fn with_executor_thread_limit(mut self, limit: NonZeroUsize) -> Self {
        self.executor_thread_limit = Some(
            self.executor_thread_limit
                .map_or(limit, |current| current.min(limit)),
        );
        self
    }

    pub fn executor_thread_limit(&self) -> Option<NonZeroUsize> {
        self.executor_thread_limit
    }

    /// Carries the memory already reserved by the runtime governor.
    ///
    /// Governed executors must use this reservation instead of a static
    /// per-query configuration limit. An absent reservation denotes an
    /// ungoverned library call and preserves the configured fallback.
    pub fn with_memory_reservation(mut self, reservation: RuntimeMemoryReservation) -> Self {
        self.memory_reservation = Some(reservation);
        self
    }

    pub fn memory_reservation(&self) -> Option<RuntimeMemoryReservation> {
        self.memory_reservation
    }

    /// Whether execution carries dynamic resource controllers rather than only
    /// a static ceiling. Synchronous adapters must preserve these controllers
    /// and must not replace an originating governor admission with a local cap.
    pub fn has_resource_controllers(&self) -> bool {
        self.memory_controller.is_some()
            || self.memory_target.is_some()
            || self.io_wave_controller.is_some()
    }

    /// Experimental query-ledger admission attached by a typed memory target.
    /// Existing static query limits remain authoritative.
    #[doc(hidden)]
    pub fn query_memory_controller(
        &self,
    ) -> Option<(&Arc<dyn RuntimeMemoryController>, NonZeroUsize)> {
        self.memory_target
            .as_ref()
            .and_then(|target| target.query_memory_controller())
    }

    /// Returns a governor-backed cumulative working-memory controller for this
    /// task's existing permit reservation when `memory_target` belongs to a
    /// live runtime governor (#2078).
    #[doc(hidden)]
    pub fn target_reserved_memory_controller(
        &self,
        ceiling_bytes: u64,
    ) -> Option<Arc<dyn RuntimeMemoryController>> {
        self.memory_target
            .as_ref()
            .and_then(|target| target.reserved_memory_controller(ceiling_bytes))
    }

    /// Carries host-driven pressure feedback to revocable operator work areas.
    pub fn with_memory_target(mut self, target: Arc<dyn RuntimeMemoryTarget>) -> Self {
        self.memory_target = Some(target);
        self
    }

    /// The target can only tighten the caller's ceiling. Operators retain a
    /// bounded progress floor and continue to enforce all hard allocation limits.
    pub fn working_memory_target(&self, hard_limit: u64) -> u64 {
        self.memory_target.as_ref().map_or(hard_limit, |target| {
            target.target_bytes(hard_limit).min(hard_limit)
        })
    }

    /// Return unused capacity at an operator safe point, outside ledger locks.
    /// This is not permission to release any live allocation or result.
    #[doc(hidden)]
    pub fn reclaim_unused_memory(&self) -> u64 {
        self.memory_target
            .as_ref()
            .map_or(0, |target| target.reclaim_unused())
    }

    /// Sample only at a benefit-aware phase boundary. This can inspect peers.
    #[doc(hidden)]
    pub fn memory_benefit_target(&self, hard_limit: u64) -> u64 {
        self.memory_target.as_ref().map_or(hard_limit, |target| {
            target.benefit_target_bytes(hard_limit).min(hard_limit)
        })
    }

    #[doc(hidden)]
    pub fn memory_benefit_enabled(&self) -> bool {
        self.memory_target
            .as_ref()
            .is_some_and(|target| target.memory_benefit_enabled())
    }

    #[doc(hidden)]
    pub fn observe_memory_benefit(
        &self,
        benefit: RuntimeMemoryBenefit,
    ) -> Option<Box<dyn RuntimeMemoryBenefitGuard>> {
        self.memory_target
            .as_ref()
            .and_then(|target| target.observe_memory_benefit(benefit))
    }

    #[doc(hidden)]
    pub fn external_graph_spill_enabled(&self) -> bool {
        self.memory_target
            .as_ref()
            .is_some_and(|target| target.external_graph_spill_enabled())
    }

    /// Binds actual allocation ownership to an already admitted task.
    pub fn with_memory_controller(mut self, controller: Arc<dyn RuntimeMemoryController>) -> Self {
        self.memory_controller = Some(controller);
        self
    }

    /// The bound allocation controller, if any. Diagnostics wrap it to
    /// attribute charges by source without changing what is charged. Not API.
    #[doc(hidden)]
    pub fn memory_controller(&self) -> Option<&Arc<dyn RuntimeMemoryController>> {
        self.memory_controller.as_ref()
    }

    /// Admits the next `bytes` of allocations in advance; see
    /// [`RuntimeMemoryController::reserve_ahead`]. Ungoverned contexts admit
    /// nothing and return `Ok(0)`.
    pub fn reserve_working_memory_ahead(&self, bytes: u64) -> Result<u64, RuntimeMemoryError> {
        self.checkpoint().map_err(RuntimeMemoryError::Stopped)?;
        self.memory_controller
            .as_ref()
            .map_or(Ok(0), |controller| controller.reserve_ahead(bytes))
    }

    /// Reserve before allocating and retain the returned lease until destruction.
    /// Clones and children share their controller. Ungoverned contexts return
    /// `None`; a supplied static ceiling still limits an individual allocation.
    pub fn reserve_working_memory(
        &self,
        bytes: u64,
    ) -> Result<Option<Box<dyn RuntimeMemoryPermit>>, RuntimeMemoryError> {
        self.checkpoint().map_err(RuntimeMemoryError::Stopped)?;
        if let Some(reservation) = self.memory_reservation
            && bytes > reservation.memory_bytes()
        {
            return Err(RuntimeMemoryError::ReservationExceeded {
                requested_bytes: bytes,
                available_bytes: reservation.memory_bytes(),
            });
        }
        self.memory_controller
            .as_ref()
            .map(|controller| {
                controller.reserve(
                    bytes,
                    self.memory_reservation
                        .map_or(u64::MAX, RuntimeMemoryReservation::memory_bytes),
                )
            })
            .transpose()
    }

    /// Binds the controller owned by a successful runtime admission.
    pub fn with_io_wave_controller(mut self, controller: Arc<dyn RuntimeIoWaveController>) -> Self {
        self.io_wave_controller = Some(controller);
        self
    }

    /// The bound I/O wave controller, if any. Checkpoint work contexts wrap
    /// it to end an open unit group before a wave (#2163). Not API.
    #[doc(hidden)]
    pub fn io_wave_controller(&self) -> Option<&Arc<dyn RuntimeIoWaveController>> {
        self.io_wave_controller.as_ref()
    }

    /// This context without its I/O wave controller: storage I/O made under
    /// it is unmetered, as on a raw context, while cancellation, deadline and
    /// memory ownership stay. For work run under a caller's admitted permit
    /// whose I/O reservation was not sized for it (#2070: Cypher `CHECKPOINT`
    /// inside an admitted query).
    pub fn without_io_wave_controller(mut self) -> Self {
        self.io_wave_controller = None;
        self
    }

    /// Binds a cooperative yield controller for long-running background work.
    pub fn with_yield_controller(mut self, controller: Arc<dyn RuntimeYieldController>) -> Self {
        self.yield_controller = Some(controller);
        self
    }

    /// Returns the bound cooperative yield controller, if any.
    pub fn yield_controller(&self) -> Option<&Arc<dyn RuntimeYieldController>> {
        self.yield_controller.as_ref()
    }

    /// Drops any cooperative yield controller for non-yielding child contexts.
    pub fn without_yield_controller(mut self) -> Self {
        self.yield_controller = None;
        self
    }

    /// Acquires capacity for one storage I/O wave when this is an admitted context.
    ///
    /// Raw contexts have no controller and return `Ok(None)`. The returned
    /// permit must remain live only while physical reads are in flight.
    pub fn acquire_io_wave(
        &self,
        slots: NonZeroUsize,
    ) -> Result<Option<Box<dyn RuntimeIoWavePermit>>, RuntimeIoWaveError> {
        self.checkpoint().map_err(RuntimeIoWaveError::Stopped)?;
        self.io_wave_controller
            .as_ref()
            .map(|controller| controller.acquire(slots, self))
            .transpose()
    }

    /// Attempts to acquire capacity for one storage I/O wave without blocking.
    ///
    /// Raw, ungoverned contexts return `Acquired(None)`. Governed contexts
    /// return `Pending` while another wave owns the requested capacity.
    pub fn try_acquire_io_wave(
        &self,
        slots: NonZeroUsize,
    ) -> Result<RuntimeIoWaveTryAcquire, RuntimeIoWaveError> {
        self.checkpoint().map_err(RuntimeIoWaveError::Stopped)?;
        let Some(controller) = &self.io_wave_controller else {
            return Ok(RuntimeIoWaveTryAcquire::Acquired(None));
        };
        controller.try_acquire(slots, self).map(|permit| {
            permit.map_or(RuntimeIoWaveTryAcquire::Pending, |permit| {
                RuntimeIoWaveTryAcquire::Acquired(Some(permit))
            })
        })
    }

    /// Starts a bounded execution scope while retaining every parent limit and
    /// the original cancellation, memory and I/O admission. Clones share usage.
    pub fn with_work_limit(mut self, limit: usize) -> Self {
        self.work_budget = Some(Arc::new(work::RuntimeWorkBudget::new(
            limit,
            self.work_budget.take(),
        )));
        self
    }

    pub fn has_work_limit(&self) -> bool {
        self.work_budget.is_some()
    }

    pub fn work_units(&self) -> usize {
        self.work_budget.as_ref().map_or(0, |budget| budget.used())
    }

    /// Work still chargeable under every enclosing limit, or `None` without one.
    pub fn remaining_work(&self) -> Option<usize> {
        self.work_budget.as_ref().map(|budget| budget.remaining())
    }

    /// Preserve a typed refusal across adapters whose error transport is text.
    pub fn check_work_limit(&self) -> crate::Result<()> {
        match self
            .work_budget
            .as_ref()
            .and_then(|budget| budget.refusal())
        {
            Some(error) => Err(error.into()),
            None => Ok(()),
        }
    }

    /// Charge explicit candidate work before examining it, including rejected
    /// candidates. Checkpoints and allocation byte counts are not work units.
    pub fn charge_work(&self, units: usize) -> crate::Result<()> {
        let Some(budget) = &self.work_budget else {
            return Ok(());
        };
        self.checkpoint()
            .map_err(crate::HawDBError::RuntimeTaskStopped)?;
        budget.charge(units)
    }

    pub fn deadline(&self) -> Option<Instant> {
        self.deadline
    }

    pub fn remaining(&self) -> Option<Duration> {
        self.deadline
            .map(|deadline| deadline.saturating_duration_since(Instant::now()))
    }

    #[inline]
    pub fn checkpoint(&self) -> Result<(), RuntimeCancellationReason> {
        self.check_cancellation()?;
        if self.deadline.is_some() {
            self.check_deadline_at(Instant::now())?;
        }
        Ok(())
    }

    /// Checks cancellation/deadline and cooperatively yields execution capacity
    /// at safe single-thread boundaries when another governor waiter is queued.
    #[inline]
    pub fn yield_checkpoint(&self) -> crate::Result<()> {
        self.checkpoint()
            .map_err(crate::HawDBError::RuntimeTaskStopped)?;
        if let Some(controller) = &self.yield_controller {
            controller.maybe_yield()?;
        }
        Ok(())
    }

    /// Observe cancellation without reading the clock. Batched callers pair
    /// this per-step check with [`Self::check_deadline_at`] at bounded
    /// boundaries that already own a timestamp.
    #[inline]
    pub fn check_cancellation(&self) -> Result<(), RuntimeCancellationReason> {
        match self.cancellation.reason() {
            Some(reason) => Err(reason),
            None => Ok(()),
        }
    }

    /// Compare the deadline with a caller-supplied timestamp.
    #[inline]
    pub fn check_deadline_at(&self, now: Instant) -> Result<(), RuntimeCancellationReason> {
        if self.deadline.is_some_and(|deadline| now >= deadline) {
            return Err(RuntimeCancellationReason::DeadlineExceeded);
        }
        Ok(())
    }
}

impl Default for RuntimeTaskContext {
    fn default() -> Self {
        Self::without_deadline(RuntimeCancellationToken::new())
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RuntimeCancellationReason {
    Cancelled,
    DeadlineExceeded,
    ResourceExhausted,
}

impl RuntimeCancellationReason {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Cancelled => "cancelled",
            Self::DeadlineExceeded => "deadline_exceeded",
            Self::ResourceExhausted => "resource_exhausted",
        }
    }
}

impl Display for RuntimeCancellationReason {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> fmt::Result {
        formatter.write_str(self.as_str())
    }
}

impl Error for RuntimeCancellationReason {}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::AtomicUsize;
    use std::sync::atomic::Ordering;
    use std::task::Wake;

    /// The wait deadline is the earlier of the task deadline and an explicit
    /// admission wait instant; other policies set none (#1933).
    #[test]
    fn wait_deadline_is_the_earlier_caller_bound() {
        let now = Instant::now();
        let (early, late) = (now + Duration::from_secs(1), now + Duration::from_secs(9));
        let token = RuntimeCancellationToken::new();
        assert_eq!(RuntimeTaskContext::default().wait_deadline(), None);
        let unbounded = RuntimeTaskContext::default()
            .with_admission_wait_policy(RuntimeAdmissionWait::Unbounded);
        assert_eq!(unbounded.wait_deadline(), None);
        let refuse =
            RuntimeTaskContext::default().with_admission_wait_policy(RuntimeAdmissionWait::Refuse);
        assert_eq!(refuse.wait_deadline(), None);
        let deadline = RuntimeTaskContext::new(token.clone(), Some(early));
        assert_eq!(deadline.wait_deadline(), Some(early));
        let until = RuntimeTaskContext::default()
            .with_admission_wait_policy(RuntimeAdmissionWait::Until(late));
        assert_eq!(until.wait_deadline(), Some(late));
        for (deadline, until) in [(early, late), (late, early)] {
            let both = RuntimeTaskContext::new(token.clone(), Some(deadline))
                .with_admission_wait_policy(RuntimeAdmissionWait::Until(until));
            assert_eq!(both.wait_deadline(), Some(early));
        }
    }

    #[derive(Debug)]
    struct RecordingIoController {
        active_slots: Arc<AtomicUsize>,
    }

    #[derive(Debug)]
    struct RecordingIoPermit {
        active_slots: Arc<AtomicUsize>,
        slots: usize,
    }

    impl Drop for RecordingIoPermit {
        fn drop(&mut self) {
            self.active_slots.fetch_sub(self.slots, Ordering::AcqRel);
        }
    }

    impl RuntimeIoWaveController for RecordingIoController {
        fn try_acquire(
            &self,
            slots: NonZeroUsize,
            context: &RuntimeTaskContext,
        ) -> Result<Option<Box<dyn RuntimeIoWavePermit>>, RuntimeIoWaveError> {
            self.acquire(slots, context).map(Some)
        }

        fn acquire(
            &self,
            slots: NonZeroUsize,
            context: &RuntimeTaskContext,
        ) -> Result<Box<dyn RuntimeIoWavePermit>, RuntimeIoWaveError> {
            context.checkpoint().map_err(RuntimeIoWaveError::Stopped)?;
            self.active_slots.fetch_add(slots.get(), Ordering::AcqRel);
            Ok(Box::new(RecordingIoPermit {
                active_slots: Arc::clone(&self.active_slots),
                slots: slots.get(),
            }))
        }
    }

    #[test]
    fn cancellation_is_shared_across_context_clones() {
        let token = RuntimeCancellationToken::new();
        let context = RuntimeTaskContext::without_deadline(token.clone());
        assert!(context.checkpoint().is_ok());
        assert!(token.cancel());
        assert!(!token.cancel());
        assert_eq!(
            context.checkpoint(),
            Err(RuntimeCancellationReason::Cancelled)
        );
    }

    #[test]
    fn expired_deadline_fails_at_a_cooperative_checkpoint() {
        let context = RuntimeTaskContext::new(
            RuntimeCancellationToken::new(),
            Some(Instant::now() - Duration::from_millis(1)),
        );
        assert_eq!(
            context.checkpoint(),
            Err(RuntimeCancellationReason::DeadlineExceeded)
        );
    }

    #[test]
    fn child_cancellation_is_local_and_parent_cancellation_propagates() {
        let parent_token = RuntimeCancellationToken::new();
        let parent = RuntimeTaskContext::without_deadline(parent_token.clone());
        let child = parent.child();

        assert!(child.cancellation().cancel());
        assert!(child.checkpoint().is_err());
        assert!(parent.checkpoint().is_ok());

        let sibling = parent.child();
        assert!(parent_token.cancel());
        assert!(parent.checkpoint().is_err());
        assert!(sibling.checkpoint().is_err());
    }

    #[test]
    fn resource_exhaustion_keeps_its_cause_and_is_local_to_the_child() {
        let parent = RuntimeTaskContext::default();
        let child = parent.child();
        let clone = child.clone();
        let grandchild = child.child();
        assert!(child.cancellation().cancel_for_resource_exhaustion());
        assert!(!clone.cancellation().cancel());
        assert!(!clone.cancellation().cancel_for_resource_exhaustion());
        for context in [&child, &clone, &grandchild] {
            assert_eq!(
                context.checkpoint(),
                Err(RuntimeCancellationReason::ResourceExhausted)
            );
        }
        assert_eq!(parent.checkpoint(), Ok(()));
        assert_eq!(parent.child().checkpoint(), Ok(()));

        let cancelled = parent.child();
        assert!(cancelled.cancellation().cancel());
        assert!(!cancelled.cancellation().cancel_for_resource_exhaustion());
        assert_eq!(
            cancelled.checkpoint(),
            Err(RuntimeCancellationReason::Cancelled)
        );
    }

    #[test]
    fn reason_fast_path_and_ancestor_walk_select_the_same_first_cause() {
        // Root tokens answer from their own state; descendants walk parents
        // depth first, first parent before second (#1651).
        let root = RuntimeCancellationToken::new();
        assert!(root.state.as_ref().unwrap().parents[0].is_none());
        assert_eq!(root.reason(), None);
        let first = RuntimeCancellationToken::new();
        let second = RuntimeCancellationToken::new();
        let linked = first.linked(&second);
        let grandchild = linked.child();
        assert_eq!(linked.reason(), None);
        assert_eq!(grandchild.reason(), None);
        assert!(second.cancel_for_resource_exhaustion());
        assert_eq!(
            grandchild.reason(),
            Some(RuntimeCancellationReason::ResourceExhausted)
        );
        assert!(first.cancel());
        for token in [&linked, &grandchild] {
            assert_eq!(token.reason(), Some(RuntimeCancellationReason::Cancelled));
        }
        assert!(grandchild.cancel_for_resource_exhaustion());
        assert_eq!(
            grandchild.reason(),
            Some(RuntimeCancellationReason::ResourceExhausted)
        );
        assert_eq!(linked.reason(), Some(RuntimeCancellationReason::Cancelled));
        assert_eq!(root.reason(), None);
        assert!(root.cancel());
        assert!(root.is_cancelled());
    }

    #[derive(Default)]
    struct WakeCounter(AtomicUsize);

    impl Wake for WakeCounter {
        fn wake(self: Arc<Self>) {
            self.0.fetch_add(1, Ordering::AcqRel);
        }
    }

    #[test]
    fn admission_policy_defaults_to_refusing_foreground_work_and_survives_scoping() {
        let default = RuntimeTaskContext::default();
        assert_eq!(
            default.admission_priority(),
            RuntimeWorkPriority::Foreground
        );
        assert_eq!(default.admission_wait(), RuntimeAdmissionWait::Refuse);
        assert_eq!(default.explicit_admission_wait(), None);
        assert_eq!(
            default
                .clone()
                .with_admission_wait_policy(RuntimeAdmissionWait::Refuse)
                .explicit_admission_wait(),
            Some(RuntimeAdmissionWait::Refuse)
        );

        // Merging keeps an explicit Refuse explicit when nothing is set
        // inside, and lets an inner explicit policy override it.
        let refuse = default
            .clone()
            .with_admission_wait_policy(RuntimeAdmissionWait::Refuse);
        assert_eq!(
            refuse
                .constrained_by(&RuntimeTaskContext::default())
                .unwrap()
                .explicit_admission_wait(),
            Some(RuntimeAdmissionWait::Refuse)
        );
        assert_eq!(
            refuse
                .constrained_by(
                    &RuntimeTaskContext::default().with_admission_wait(crate::time::Duration::MAX)
                )
                .unwrap()
                .explicit_admission_wait(),
            Some(RuntimeAdmissionWait::Unbounded)
        );
        assert_eq!(
            default
                .constrained_by(&RuntimeTaskContext::default())
                .unwrap()
                .explicit_admission_wait(),
            None
        );

        let unbounded = default
            .clone()
            .with_admission_wait(crate::time::Duration::MAX);
        assert_eq!(unbounded.admission_wait(), RuntimeAdmissionWait::Unbounded);
        let shadow = RuntimeTaskContext::default()
            .with_admission_priority(RuntimeWorkPriority::Background)
            .with_admission_wait(crate::time::Duration::from_secs(1));
        assert!(matches!(
            shadow.admission_wait(),
            RuntimeAdmissionWait::Until(_)
        ));
        let trace = RuntimeAdmissionTrace::new();
        let traced = shadow.clone().with_admission_trace(trace.clone());
        traced
            .child()
            .record_admission(crate::time::Duration::from_millis(3));
        default
            .constrained_by(&traced)
            .unwrap()
            .record_admission(crate::time::Duration::ZERO);
        assert_eq!(trace.admissions(), 2);
        assert_eq!(trace.queued_for(), crate::time::Duration::from_millis(3));
        default.record_admission(crate::time::Duration::from_secs(1));
        let child = shadow.child();
        assert_eq!(child.admission_priority(), RuntimeWorkPriority::Background);
        assert_eq!(child.admission_wait(), shadow.admission_wait());

        // Either scope lowers the priority; the enclosing wait wins unless it
        // only refuses.
        let combined = default.constrained_by(&shadow).unwrap();
        assert_eq!(
            combined.admission_priority(),
            RuntimeWorkPriority::Background
        );
        assert_eq!(combined.admission_wait(), shadow.admission_wait());
        let combined = shadow.constrained_by(&unbounded).unwrap();
        assert_eq!(
            combined.admission_priority(),
            RuntimeWorkPriority::Background
        );
        assert_eq!(combined.admission_wait(), shadow.admission_wait());
        assert_eq!(
            shadow
                .with_admission_wait_policy(RuntimeAdmissionWait::Refuse)
                .admission_wait(),
            RuntimeAdmissionWait::Refuse
        );
    }

    #[test]
    fn constrained_context_observes_both_cancellations_without_cancelling_parents() {
        for cancel_parent in [false, true] {
            let parent = RuntimeTaskContext::default();
            let request = RuntimeTaskContext::default();
            let combined = parent.constrained_by(&request).unwrap();
            let counter = Arc::new(WakeCounter::default());
            let waker = Waker::from(counter.clone());
            let mut context = Context::from_waker(&waker);
            let mut cancelled = Box::pin(combined.cancellation().cancelled());
            assert!(cancelled.as_mut().poll(&mut context).is_pending());
            if cancel_parent {
                parent.cancellation().cancel();
            } else {
                request.cancellation().cancel();
            }
            assert_eq!(counter.0.load(Ordering::Acquire), 1);
            assert!(cancelled.as_mut().poll(&mut context).is_ready());
            assert_eq!(
                combined.checkpoint(),
                Err(RuntimeCancellationReason::Cancelled)
            );
        }
        let parent = RuntimeTaskContext::default();
        let request = RuntimeTaskContext::default();
        let combined = parent.constrained_by(&request).unwrap();
        combined.cancellation().cancel();
        assert!(parent.checkpoint().is_ok());
        assert!(request.checkpoint().is_ok());
    }

    #[test]
    fn constrained_descendants_register_shared_ancestors_once_and_unregister_on_drop() {
        let parent = RuntimeTaskContext::default();
        let request = parent.child();
        let combined = parent.constrained_by(&request).unwrap();
        let waker = Waker::from(Arc::new(WakeCounter::default()));
        let mut context = Context::from_waker(&waker);
        let mut cancelled = Box::pin(combined.cancellation().cancelled());
        assert!(cancelled.as_mut().poll(&mut context).is_pending());
        assert_eq!(
            parent
                .cancellation
                .state
                .as_ref()
                .unwrap()
                .waiters
                .lock()
                .unwrap()
                .len(),
            1
        );
        assert_eq!(
            request
                .cancellation
                .state
                .as_ref()
                .unwrap()
                .waiters
                .lock()
                .unwrap()
                .len(),
            1
        );
        drop(cancelled);
        assert!(parent
            .cancellation
            .state
            .as_ref()
            .unwrap()
            .waiters
            .lock()
            .unwrap()
            .is_empty());
        assert!(request
            .cancellation
            .state
            .as_ref()
            .unwrap()
            .waiters
            .lock()
            .unwrap()
            .is_empty());
    }

    #[test]
    fn constrained_context_tightens_limits_and_keeps_the_original_io_controller() {
        let active_slots = Arc::new(AtomicUsize::new(0));
        let parent = RuntimeTaskContext::with_timeout(Duration::from_secs(5))
            .with_memory_reservation(RuntimeMemoryReservation::new(100, 20))
            .with_admitted_parallelism(NonZeroUsize::new(4).unwrap())
            .with_io_wave_controller(Arc::new(RecordingIoController {
                active_slots: active_slots.clone(),
            }));
        let request = RuntimeTaskContext::with_timeout(Duration::from_secs(10))
            .with_memory_reservation(RuntimeMemoryReservation::new(30, 50))
            .with_admitted_parallelism(NonZeroUsize::new(2).unwrap());
        let combined = parent.constrained_by(&request).unwrap();
        assert_eq!(combined.deadline(), parent.deadline());
        assert_eq!(
            combined.memory_reservation(),
            Some(RuntimeMemoryReservation::new(30, 20))
        );
        assert_eq!(combined.admitted_parallelism().get(), 2);
        let io = combined.acquire_io_wave(NonZeroUsize::MIN).unwrap();
        assert_eq!(active_slots.load(Ordering::Acquire), 1);
        drop(io);
        assert_eq!(active_slots.load(Ordering::Acquire), 0);
        assert!(parent.constrained_by(&parent.child()).is_ok());
        let independent =
            request.with_io_wave_controller(Arc::new(RecordingIoController { active_slots }));
        assert!(parent.constrained_by(&independent).is_err());
    }

    #[test]
    fn cancellation_future_is_woken_by_parent_cancellation() {
        let parent = RuntimeCancellationToken::new();
        let child = parent.child();
        let counter = Arc::new(WakeCounter::default());
        let waker = Waker::from(Arc::clone(&counter));
        let mut context = Context::from_waker(&waker);
        let mut cancelled = Box::pin(child.cancelled());

        assert!(cancelled.as_mut().poll(&mut context).is_pending());
        assert!(parent.cancel());
        assert_eq!(counter.0.load(Ordering::Acquire), 1);
        assert!(cancelled.as_mut().poll(&mut context).is_ready());
    }

    #[test]
    fn resource_exhaustion_wakes_waiters_on_descendants() {
        let parent = RuntimeTaskContext::default();
        let child = parent.child();
        let counter = Arc::new(WakeCounter::default());
        let waker = Waker::from(Arc::clone(&counter));
        let mut context = Context::from_waker(&waker);
        let mut cancelled = Box::pin(child.cancellation().cancelled());
        assert!(cancelled.as_mut().poll(&mut context).is_pending());
        assert!(parent.cancellation().cancel_for_resource_exhaustion());
        assert_eq!(counter.0.load(Ordering::Acquire), 1);
        assert!(cancelled.as_mut().poll(&mut context).is_ready());
        assert_eq!(
            child.checkpoint(),
            Err(RuntimeCancellationReason::ResourceExhausted)
        );
    }

    #[test]
    fn dropped_cancellation_future_unregisters_from_its_parent_chain() {
        let parent = RuntimeCancellationToken::new();
        let child = parent.child();
        let counter = Arc::new(WakeCounter::default());
        let waker = Waker::from(Arc::clone(&counter));
        let mut context = Context::from_waker(&waker);
        let mut cancelled = Box::pin(child.cancelled());

        assert!(cancelled.as_mut().poll(&mut context).is_pending());
        drop(cancelled);
        assert!(parent.cancel());
        assert_eq!(counter.0.load(Ordering::Acquire), 0);
    }

    #[test]
    fn child_preserves_admitted_parallelism() {
        let context = RuntimeTaskContext::default()
            .with_admitted_parallelism(NonZeroUsize::new(4).expect("test parallelism is non-zero"))
            .with_executor_thread_limit(
                NonZeroUsize::new(2).expect("test thread limit is non-zero"),
            );

        assert_eq!(context.admitted_parallelism().get(), 4);
        assert_eq!(context.child().admitted_parallelism().get(), 4);
        assert_eq!(context.child().executor_thread_limit().unwrap().get(), 2);
    }

    #[test]
    fn child_preserves_memory_reservation() {
        let reservation = RuntimeMemoryReservation::new(128, 32);
        let context = RuntimeTaskContext::default().with_memory_reservation(reservation);

        assert_eq!(context.memory_reservation(), Some(reservation));
        assert_eq!(context.child().memory_reservation(), Some(reservation));
    }

    #[test]
    fn child_preserves_io_controller_and_permit_releases_slots() {
        let active_slots = Arc::new(AtomicUsize::new(0));
        let context = RuntimeTaskContext::default().with_io_wave_controller(Arc::new(
            RecordingIoController {
                active_slots: Arc::clone(&active_slots),
            },
        ));

        let permit = context
            .child()
            .acquire_io_wave(NonZeroUsize::new(2).unwrap())
            .unwrap()
            .unwrap();
        assert_eq!(active_slots.load(Ordering::Acquire), 2);
        drop(permit);
        assert_eq!(active_slots.load(Ordering::Acquire), 0);
    }

    #[test]
    fn ungoverned_try_acquire_is_immediately_ready() {
        let acquired = RuntimeTaskContext::default()
            .try_acquire_io_wave(NonZeroUsize::new(2).unwrap())
            .unwrap();

        assert!(matches!(acquired, RuntimeIoWaveTryAcquire::Acquired(None)));
    }
}
