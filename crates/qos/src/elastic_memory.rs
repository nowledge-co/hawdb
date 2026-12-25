// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

//! Experimental V1 grant protocol and query-ledger binding.
//! Optional governor backing preserves process-policy ownership. Plan-derived
//! admission and production qualification remain pending.
//!
//! The pool manages an explicit byte domain, not RSS or CPU admission. A query
//! lease represents capacity reserved before allocation and must outlive it.
//! Global coordination happens on grant changes, never on draws within a grant.

use crate::runtime::RuntimeAdmissionSignal;
use crate::{
    RuntimeAdmissionError, RuntimeGovernor, RuntimePermit, RuntimeRetainedMemory,
    RuntimeWorkPriority,
};
use hawdb_core::time::{Duration, Instant};
use hawdb_core::{
    RuntimeMemoryController, RuntimeMemoryError, RuntimeMemoryPermit, RuntimeMemoryTarget,
    RuntimeTaskContext,
};
use std::fmt;
use std::num::{NonZeroU64, NonZeroUsize};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Condvar, Mutex, MutexGuard, Weak};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ElasticMemoryError {
    InvalidPolicy,
    Capacity,
    Closed,
    HardLimit,
    IdentityExhausted,
    TimedOut,
    Stopped(hawdb_core::RuntimeCancellationReason),
    Governor(RuntimeAdmissionError),
}

impl fmt::Display for ElasticMemoryError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "elastic memory: {self:?}")
    }
}

impl std::error::Error for ElasticMemoryError {}

/// Explicit progress floor, initial target and hard ceiling. No RAM is allocated.
#[derive(Debug, Clone, Copy)]
pub struct ElasticMemoryPolicy {
    floor: u64,
    initial: u64,
    hard: u64,
    priority: RuntimeWorkPriority,
}

impl ElasticMemoryPolicy {
    pub fn new(
        floor: NonZeroU64,
        initial: NonZeroU64,
        hard: NonZeroU64,
    ) -> Result<Self, ElasticMemoryError> {
        if floor > initial || initial > hard {
            return Err(ElasticMemoryError::InvalidPolicy);
        }
        Ok(Self {
            floor: floor.get(),
            initial: initial.get(),
            hard: hard.get(),
            priority: RuntimeWorkPriority::Foreground,
        })
    }

    pub fn with_priority(mut self, priority: RuntimeWorkPriority) -> Self {
        self.priority = priority;
        self
    }
}

#[derive(Debug, Clone)]
pub struct ElasticMemoryPool {
    inner: Arc<Pool>,
}

#[derive(Debug)]
struct Pool {
    governor: Option<RuntimeGovernor>,
    feedback: Option<Arc<dyn RuntimeMemoryTarget + std::panic::RefUnwindSafe>>,
    limit: u64,
    quantum: u64,
    spare: Arc<AtomicU64>,
    #[cfg(not(all(target_arch = "wasm32", target_os = "unknown")))]
    wake: Arc<Condvar>,
    state: Mutex<PoolState>,
    reclaim_lock: Mutex<()>,
    reclaimer_count: AtomicUsize,
    paused: AtomicBool,
    pressure_epoch: AtomicU64,
    async_waiters: AtomicUsize,
    benefits_enabled: AtomicBool,
    external_graph_spill: AtomicBool,
}

#[derive(Debug)]
struct PoolState {
    entries: Vec<Option<Entry>>,
    occupied_end: usize,
    first_free_hint: usize,
    next_id: u64,
    granted: u64,
    paused: bool,
    pressure_epoch: u64,
    grant_changes: u64,
    active_benefit_count: usize,
    pending_count: usize,
    // Maintained in lockstep with `retarget` and O(1) uncontended fast paths.
    // When `all_demands_fit` is true, `paused == false`, `pending_count == 0`,
    // `active_benefit_count == 0`, every Active entry's target equals
    // `demand.max(floor)`, and every Retained/Admitting entry's target equals
    // its grant.
    all_demands_fit: bool,
    sum_retained_granted: u64,
    sum_active_floors: u64,
    sum_active_desired: u128,
    spare: Arc<AtomicU64>,
    wake: Arc<Condvar>,
    benefit_policy: Option<ElasticBenefitPolicy>,
}

#[derive(Debug)]
struct Entry {
    id: u64,
    policy: ElasticMemoryPolicy,
    demand: u64,
    granted: u64,
    phase: Phase,
    async_signal: Option<Arc<RuntimeAdmissionSignal>>,
    target: Arc<AtomicU64>,
    bypasses: u8,
    reclaimer: Option<Weak<dyn ElasticMemoryReclaimer>>,
    created_at: Instant,
    benefit_epoch: u64,
    benefit: Option<benefit::Observation>,
}

/// Optional clean-memory owner. Callbacks run outside coordinator/query locks
/// and must perform bounded, synchronous work without I/O. They may only release
/// allocations they own. Admission retries inspect actual grants, never an
/// estimate returned by a donor. Register one weak callback per bounded owner.
pub trait ElasticMemoryReclaimer: fmt::Debug + Send + Sync {
    fn reclaim(&self, requested_bytes: u64);
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Phase {
    Pending,
    Admitting,
    Active,
    Retained,
}

/// Separate snapshot type; existing governor report layouts do not change.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ElasticMemoryPoolSnapshot {
    pub limit_bytes: u64,
    pub granted_bytes: u64,
    pub active_queries: usize,
    pub pending_queries: usize,
    pub retained_owners: usize,
    pub growth_paused: bool,
    /// Number of pause/resume transitions, excluding repeated samples.
    pub pressure_epoch: u64,
    pub grant_changes: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ElasticQueryMemorySnapshot {
    pub granted_bytes: u64,
    pub used_bytes: u64,
    pub peak_bytes: u64,
    pub target_bytes: u64,
    pub hard_limit_bytes: u64,
}

/// Additive diagnostic report; existing snapshot layouts remain unchanged.
/// Counters saturate and describe confirmed ownership, never estimated savings.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct ElasticQueryMemoryDiagnostics {
    pub initial_grant_bytes: u64,
    pub peak_grant_bytes: u64,
    /// Shared-capacity or governor growth refusals; excludes explicit hard caps.
    pub growth_refusals: u64,
    pub released_grant_bytes: u64,
    pub queue_duration: Duration,
    pub closed: bool,
}

/// A bounded, age-ordered admission request with at most four small bypasses. Dropping it cancels the request.
#[derive(Debug)]
pub struct ElasticMemoryRequest {
    query: Option<Arc<Query>>,
}

/// Readiness of an age-ordered elastic request may have changed.
#[doc(hidden)]
#[derive(Debug)]
pub struct ElasticMemoryAdmissionNotification {
    signal: Arc<RuntimeAdmissionSignal>,
    observed: u64,
}

impl ElasticMemoryAdmissionNotification {
    pub async fn notified(&mut self) {
        let observed = self.observed;
        std::future::poll_fn(|cx| self.signal.poll_after(observed, cx)).await;
        self.observed = self.signal.generation();
    }
}

/// An active query owner. Dropping it closes new draws but preserves live leases.
#[derive(Debug)]
pub struct ElasticQueryMemory {
    inner: Arc<Query>,
}

#[derive(Debug)]
struct Query {
    pool: Arc<Pool>,
    slot: usize,
    id: u64,
    policy: ElasticMemoryPolicy,
    target: Arc<AtomicU64>,
    granted: AtomicU64,
    used: AtomicU64,
    state: Mutex<QueryState>,
    closed: Arc<AtomicBool>,
    requested_at: Instant,
}

/// Lower bound on pool quantum for adaptive geometric growth. Tiny test quanta
/// (e.g. `1` byte) retain exact 1-quantum grants for byte-exact accounting.
const MIN_ADAPTIVE_GRANT_QUANTUM_BYTES: u64 = 1024;

/// Upper bound on adaptive geometric grant growth when an active query grows
/// repeatedly in an uncontended pool with small configured quantum. The actual
/// step is always an exact integer multiple of `pool.quantum`.
const MAX_ADAPTIVE_GRANT_STEP_BYTES: u64 = 64 * 1024;

#[inline]
fn align_up_step(value: u64, step: u64, cap: u64) -> u64 {
    let rounding_bound = value.saturating_add(step - 1);
    let aligned = if step.is_power_of_two() {
        rounding_bound & !(step - 1)
    } else {
        rounding_bound / step * step
    };
    aligned.max(value).min(cap)
}

#[derive(Debug, Default)]
struct QueryState {
    backing: Option<RuntimeRetainedMemory>,
    granted: u64,
    used: u64,
    peak: u64,
    phase_floor_bytes: u64,
    pending_workspace_bytes: u64,
    growth_streak: u8,
    diagnostics: ElasticQueryMemoryDiagnostics,
    events: ElasticMemoryEvents,
    spill_attribution: ElasticSpillAttribution,
    closed: bool,
}

/// Owns a live capacity charge, including after its query owner is closed.
#[derive(Debug)]
pub struct ElasticMemoryLease {
    query: Arc<Query>,
    bytes: u64,
}

impl ElasticMemoryPool {
    /// Independently enable exact external state for supported graph plans.
    /// This does not relax query, disk, run-count or descriptor hard limits.
    pub fn set_external_graph_spill(&self, enabled: bool) {
        self.inner
            .external_graph_spill
            .store(enabled, Ordering::Release);
    }

    /// Returns whether exact external state is enabled for supported graph plans.
    pub fn external_graph_spill(&self) -> bool {
        self.inner.external_graph_spill.load(Ordering::Acquire)
    }

    /// The backing governor, if this pool participates in process admission.
    pub fn governor(&self) -> Option<&RuntimeGovernor> {
        self.inner.governor.as_ref()
    }
    /// Resolve a 1..=100 percentage of an explicit host allowance. This never
    /// samples installed RAM and does not preallocate the resulting capacity.
    pub fn from_allowance_percent(
        allowance: NonZeroU64,
        percent: u8,
        quantum: NonZeroU64,
        max_owners: NonZeroUsize,
    ) -> Result<Self, ElasticMemoryError> {
        if !(1..=100).contains(&percent) {
            return Err(ElasticMemoryError::InvalidPolicy);
        }
        let bytes = allowance.get() / 100 * u64::from(percent)
            + allowance.get() % 100 * u64::from(percent) / 100;
        Self::new(
            NonZeroU64::new(bytes).ok_or(ElasticMemoryError::InvalidPolicy)?,
            quantum,
            max_owners,
        )
    }

    /// `max_owners` bounds active, queued and result-retaining owners together.
    pub fn new(
        limit: NonZeroU64,
        quantum: NonZeroU64,
        max_owners: NonZeroUsize,
    ) -> Result<Self, ElasticMemoryError> {
        if quantum > limit {
            return Err(ElasticMemoryError::InvalidPolicy);
        }
        let mut entries = Vec::new();
        entries
            .try_reserve_exact(max_owners.get())
            .map_err(|_| ElasticMemoryError::Capacity)?;
        entries.resize_with(max_owners.get(), || None);
        let spare = Arc::new(AtomicU64::new(limit.get()));
        let wake = Arc::new(Condvar::new());
        Ok(Self {
            inner: Arc::new(Pool {
                governor: None,
                feedback: None,
                limit: limit.get(),
                quantum: quantum.get(),
                spare: spare.clone(),
                reclaim_lock: Mutex::new(()),
                reclaimer_count: AtomicUsize::new(0),
                paused: AtomicBool::new(false),
                pressure_epoch: AtomicU64::new(0),
                async_waiters: AtomicUsize::new(0),
                benefits_enabled: AtomicBool::new(false),
                external_graph_spill: AtomicBool::new(false),
                #[cfg(not(all(target_arch = "wasm32", target_os = "unknown")))]
                wake: wake.clone(),
                state: Mutex::new(PoolState {
                    entries,
                    occupied_end: 0,
                    first_free_hint: 0,
                    next_id: 0,
                    granted: 0,
                    paused: false,
                    pressure_epoch: 0,
                    grant_changes: 0,
                    active_benefit_count: 0,
                    pending_count: 0,
                    all_demands_fit: true,
                    sum_retained_granted: 0,
                    sum_active_floors: 0,
                    sum_active_desired: 0,
                    benefit_policy: None,
                    spare,
                    wake,
                }),
            }),
        })
    }

    /// Grants are incrementally backed by the existing governor and process
    /// policy. The domain ceiling itself reserves no physical or governor bytes.
    pub fn new_governed(
        governor: RuntimeGovernor,
        limit: NonZeroU64,
        quantum: NonZeroU64,
        max_owners: NonZeroUsize,
    ) -> Result<Self, ElasticMemoryError> {
        let mut pool = Self::new(limit, quantum, max_owners)?;
        let inner = Arc::get_mut(&mut pool.inner).expect("new pool is unique");
        inner.feedback = Some(governor.elastic_memory_target());
        inner.governor = Some(governor);
        Ok(pool)
    }

    pub fn request(
        &self,
        policy: ElasticMemoryPolicy,
    ) -> Result<ElasticMemoryRequest, ElasticMemoryError> {
        if policy.hard > self.inner.limit {
            return Err(ElasticMemoryError::InvalidPolicy);
        }
        let target = Arc::new(AtomicU64::new(policy.floor));
        let mut query = Arc::new(Query {
            pool: self.inner.clone(),
            slot: 0,
            id: 0,
            policy,
            target: target.clone(),
            granted: AtomicU64::new(0),
            used: AtomicU64::new(0),
            state: Mutex::new(QueryState::default()),
            requested_at: Instant::now(),
            closed: Arc::new(AtomicBool::new(false)),
        });
        let mut state = lock(&self.inner.state);
        let slot = state.alloc_slot().ok_or(ElasticMemoryError::Capacity)?;
        let id = state
            .next_id
            .checked_add(1)
            .ok_or(ElasticMemoryError::IdentityExhausted)?;
        let identity = Arc::get_mut(&mut query).expect("unpublished query owner is unique");
        identity.slot = slot;
        identity.id = id;
        state.next_id = id;
        state.pending_count += 1;
        state.insert_entry(
            slot,
            Entry {
                id,
                policy,
                demand: policy.initial,
                granted: 0,
                phase: Phase::Pending,
                async_signal: None,
                target,
                bypasses: 0,
                reclaimer: None,
                created_at: query.requested_at,
                benefit_epoch: 0,
                benefit: None,
            },
        );
        state.retarget(self.inner.limit);
        Ok(ElasticMemoryRequest { query: Some(query) })
    }

    /// Fast path for embedded runtimes: admit immediately in a single pool
    /// transition when uncontended, or fall back to an age-ordered pending
    /// request without creating an unnecessary intermediate Pending retarget.
    #[doc(hidden)]
    pub fn try_admit_or_request(
        &self,
        policy: ElasticMemoryPolicy,
    ) -> Result<Result<ElasticQueryMemory, ElasticMemoryRequest>, ElasticMemoryError> {
        if policy.hard > self.inner.limit {
            return Err(ElasticMemoryError::InvalidPolicy);
        }
        let requested_at = Instant::now();
        let target = Arc::new(AtomicU64::new(policy.floor));
        let mut query = Arc::new(Query {
            pool: self.inner.clone(),
            slot: 0,
            id: 0,
            policy,
            target: target.clone(),
            granted: AtomicU64::new(0),
            used: AtomicU64::new(0),
            state: Mutex::new(QueryState::default()),
            requested_at,
            closed: Arc::new(AtomicBool::new(false)),
        });
        let (slot, id, tentative_grant, governed) = {
            let mut state = lock(&self.inner.state);
            let slot = state.alloc_slot().ok_or(ElasticMemoryError::Capacity)?;
            let id = state
                .next_id
                .checked_add(1)
                .ok_or(ElasticMemoryError::IdentityExhausted)?;
            let identity = Arc::get_mut(&mut query).expect("unpublished query owner is unique");
            identity.slot = slot;
            identity.id = id;
            state.next_id = id;
            let available = self.inner.limit - state.granted;
            if !state.paused && state.pending_count == 0 && available >= policy.floor {
                let grant = policy.initial.max(policy.floor).min(available);
                let governed = self.inner.governor.is_some();
                state.granted += grant;
                state.grant_changes = state.grant_changes.saturating_add(1);
                if governed {
                    target.store(grant, Ordering::Relaxed);
                } else {
                    target.store(policy.initial.max(policy.floor), Ordering::Relaxed);
                }
                state.insert_entry(
                    slot,
                    Entry {
                        id,
                        policy,
                        demand: policy.initial,
                        granted: grant,
                        phase: if governed {
                            Phase::Admitting
                        } else {
                            Phase::Active
                        },
                        async_signal: None,
                        target,
                        bypasses: 0,
                        reclaimer: None,
                        created_at: requested_at,
                        benefit_epoch: 0,
                        benefit: None,
                    },
                );
                if governed {
                    let next_retained = state.sum_retained_granted.saturating_add(grant);
                    let extra = self
                        .inner
                        .limit
                        .saturating_sub(next_retained)
                        .saturating_sub(state.sum_active_floors);
                    if state.all_demands_fit
                        && state.active_benefit_count == 0
                        && state.sum_active_desired <= u128::from(extra)
                    {
                        state.sum_retained_granted = next_retained;
                        state.publish_spare(self.inner.limit - state.granted);
                        state.debug_assert_accounting(self.inner.limit);
                    } else {
                        state.all_demands_fit = false;
                        state.retarget(self.inner.limit);
                    }
                } else {
                    let next_floors = state.sum_active_floors.saturating_add(policy.floor);
                    let next_desired = state
                        .sum_active_desired
                        .saturating_add(u128::from(policy.initial.saturating_sub(policy.floor)));
                    let extra = self
                        .inner
                        .limit
                        .saturating_sub(state.sum_retained_granted)
                        .saturating_sub(next_floors);
                    if state.all_demands_fit
                        && state.active_benefit_count == 0
                        && next_desired <= u128::from(extra)
                    {
                        state.sum_active_floors = next_floors;
                        state.sum_active_desired = next_desired;
                        state.publish_spare(self.inner.limit - state.granted);
                        state.debug_assert_accounting(self.inner.limit);
                    } else {
                        state.retarget(self.inner.limit);
                    }
                }
                (slot, id, Some(grant), governed)
            } else {
                state.pending_count += 1;
                state.insert_entry(
                    slot,
                    Entry {
                        id,
                        policy,
                        demand: policy.initial,
                        granted: 0,
                        phase: Phase::Pending,
                        async_signal: None,
                        target,
                        bypasses: 0,
                        reclaimer: None,
                        created_at: requested_at,
                        benefit_epoch: 0,
                        benefit: None,
                    },
                );
                state.retarget(self.inner.limit);
                (slot, id, None, false)
            }
        };
        let Some(grant) = tentative_grant else {
            return Ok(Err(ElasticMemoryRequest { query: Some(query) }));
        };
        if !governed {
            let mut local = lock(&query.state);
            local.granted = grant;
            query.granted.store(grant, Ordering::Release);
            local.diagnostics.initial_grant_bytes = grant;
            local.diagnostics.peak_grant_bytes = grant;
            drop(local);
            return Ok(Ok(ElasticQueryMemory { inner: query }));
        }
        let mut local = lock(&query.state);
        match query.back_grant(&mut local, grant, policy.floor) {
            Ok(grant) => {
                let signal = {
                    let mut state = lock(&self.inner.state);
                    let (old_granted, floor, demand) = {
                        let entry = state.entry_mut(slot, id)?;
                        entry.phase = Phase::Active;
                        (entry.granted, entry.policy.floor, entry.demand)
                    };
                    if state.all_demands_fit
                        && !state.paused
                        && state.pending_count == 0
                        && state.active_benefit_count == 0
                    {
                        let next_retained = state.sum_retained_granted - old_granted;
                        let next_floors = state.sum_active_floors + floor;
                        let next_desired =
                            state.sum_active_desired + u128::from(demand.saturating_sub(floor));
                        let extra = self
                            .inner
                            .limit
                            .saturating_sub(next_retained)
                            .saturating_sub(next_floors);
                        if next_desired <= u128::from(extra) {
                            state.sum_retained_granted = next_retained;
                            state.sum_active_floors = next_floors;
                            state.sum_active_desired = next_desired;
                            let target = demand.max(floor);
                            if query.target.load(Ordering::Relaxed) != target {
                                query.target.store(target, Ordering::Release);
                            }
                            state.publish_spare(self.inner.limit - state.granted);
                            state.debug_assert_accounting(self.inner.limit);
                        } else {
                            state.retarget(self.inner.limit);
                        }
                    } else {
                        state.retarget(self.inner.limit);
                    }
                    self.inner.take_selected_async(&state)
                };
                local.granted = grant;
                query.granted.store(grant, Ordering::Release);
                local.diagnostics.initial_grant_bytes = grant;
                local.diagnostics.peak_grant_bytes = grant;
                local.diagnostics.queue_duration = query.requested_at.elapsed();
                drop(local);
                if let Some(signal) = signal {
                    signal.notify();
                }
                Ok(Ok(ElasticQueryMemory { inner: query }))
            }
            Err(ElasticMemoryError::Governor(error)) if error.retryable => {
                let signal = {
                    let mut state = lock(&self.inner.state);
                    state.change_grant(slot, id, 0)?;
                    let entry = state.entry_mut(slot, id)?;
                    entry.phase = Phase::Pending;
                    state.pending_count += 1;
                    state.retarget(self.inner.limit);
                    state.wake_sync_waiters();
                    self.inner.take_selected_async(&state)
                };
                drop(local);
                if let Some(signal) = signal {
                    signal.notify();
                }
                Ok(Err(ElasticMemoryRequest { query: Some(query) }))
            }
            Err(error) => {
                let signal = {
                    let mut state = lock(&self.inner.state);
                    state.change_grant(slot, id, 0)?;
                    let _ = state.remove_entry(slot, &self.inner);
                    state.retarget(self.inner.limit);
                    state.wake_sync_waiters();
                    self.inner.take_selected_async(&state)
                };
                drop(local);
                if let Some(signal) = signal {
                    signal.notify();
                }
                Err(error)
            }
        }
    }

    /// Pausing blocks admission and growth, not valid existing allocations.
    /// Recovery hysteresis and process sample freshness belong to the caller.
    pub fn set_growth_paused(&self, paused: bool) {
        let mut state = lock(&self.inner.state);
        if state.paused != paused {
            state.pressure_epoch = state.pressure_epoch.saturating_add(1);
            state.paused = paused;
            self.inner.paused.store(paused, Ordering::Release);
            self.inner
                .pressure_epoch
                .store(state.pressure_epoch, Ordering::Release);
        }
        state.retarget(self.inner.limit);
        let signal = if !paused {
            state.wake_sync_waiters();
            self.inner.take_selected_async(&state)
        } else {
            None
        };
        drop(state);
        if let Some(signal) = signal {
            signal.notify();
        }
    }

    pub fn snapshot(&self) -> ElasticMemoryPoolSnapshot {
        let state = lock(&self.inner.state);
        let mut active_queries = 0;
        let mut pending_queries = 0;
        let mut retained_owners = 0;
        for entry in state.live_entries() {
            match entry.phase {
                Phase::Active => active_queries += 1,
                Phase::Pending | Phase::Admitting => pending_queries += 1,
                Phase::Retained => retained_owners += 1,
            }
        }
        ElasticMemoryPoolSnapshot {
            limit_bytes: self.inner.limit,
            granted_bytes: state.granted,
            active_queries,
            pending_queries,
            retained_owners,
            growth_paused: state.paused,
            pressure_epoch: state.pressure_epoch,
            grant_changes: state.grant_changes,
        }
    }
}

thread_local! {
    static IN_ELASTIC_RECLAIM: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

impl Pool {
    fn reclaim(&self, requester: usize, requester_id: u64, bytes: u64) -> Option<u64> {
        if self.reclaimer_count.load(Ordering::Acquire) == 0 {
            return None;
        }
        let reentrant = IN_ELASTIC_RECLAIM.with(|flag| {
            if flag.get() {
                true
            } else {
                flag.set(true);
                false
            }
        });
        if reentrant {
            return None;
        }
        struct ResetThreadLocal;
        impl Drop for ResetThreadLocal {
            fn drop(&mut self) {
                IN_ELASTIC_RECLAIM.with(|flag| flag.set(false));
            }
        }
        let _reset = ResetThreadLocal;
        // Serialize cross-thread reclamation instead of dropping concurrent
        // workers' retries; same-thread reentrancy returned None above.
        let _reclaim_guard = lock(&self.reclaim_lock);
        let donors = {
            let pool = lock(&self.state);
            if pool.paused
                || pool
                    .entries
                    .get(requester)
                    .and_then(Option::as_ref)
                    .filter(|entry| entry.id == requester_id)
                    .is_some_and(|entry| {
                        entry.phase == Phase::Pending
                            && (pool.oldest_pending() != Some(entry.id)
                                || pool
                                    .live_entries()
                                    .fold(entry.policy.floor, |total, owner| {
                                        total.saturating_add(match owner.phase {
                                            Phase::Active => owner.policy.floor,
                                            Phase::Retained | Phase::Admitting => owner.granted,
                                            Phase::Pending => 0,
                                        })
                                    })
                                    > self.limit)
                    })
            {
                return None;
            }
            let mut donors = Vec::new();
            for (slot, entry) in pool.entries[..pool.occupied_end].iter().enumerate() {
                if slot == requester {
                    continue;
                }
                if let Some(entry) = entry
                    && entry.phase == Phase::Active
                    && let Some(callback) = entry.reclaimer.as_ref().and_then(Weak::upgrade)
                {
                    donors.push((slot, callback, entry.id));
                }
            }
            donors
        };
        if donors.is_empty() {
            return None;
        }
        let mut donated: Option<u64> = None;
        let mut remaining = bytes;
        for (slot, donor, id) in donors {
            if remaining == 0 {
                break;
            }
            let (grant, before) = {
                let pool = lock(&self.state);
                let Some(entry) = pool.entries[slot]
                    .as_ref()
                    .filter(|entry| entry.id == id && entry.phase == Phase::Active)
                else {
                    continue;
                };
                (entry.granted, pool.granted)
            };
            donor.reclaim(remaining);
            let pool = lock(&self.state);
            // Only net pool relief can satisfy this request. Track the
            // donor separately: concurrent draws can consume its refund,
            // and a new owner may already occupy the vacated slot.
            remaining = remaining.saturating_sub(before.saturating_sub(pool.granted));
            let after = pool.entries[slot]
                .as_ref()
                .filter(|entry| entry.id == id)
                .map_or(0, |entry| entry.granted);
            donated = Some(
                donated
                    .unwrap_or(0)
                    .saturating_add(grant.saturating_sub(after)),
            );
        }
        donated
    }

    fn take_selected_async(&self, state: &PoolState) -> Option<Arc<RuntimeAdmissionSignal>> {
        if self.async_waiters.load(Ordering::Acquire) == 0 || state.paused {
            return None;
        }
        state.selected_pending(self.limit).and_then(|id| {
            state
                .live_entries()
                .find(|entry| entry.id == id)
                .and_then(|entry| entry.async_signal.clone())
        })
    }
}

#[derive(Debug, Clone, Copy)]
struct DistributeSummary {
    retained: u64,
    floors: u64,
    desired: u128,
    all_demands_fit: bool,
}

impl PoolState {
    #[inline]
    pub(super) fn live_entries(&self) -> impl Iterator<Item = &Entry> {
        self.entries[..self.occupied_end].iter().flatten()
    }

    fn alloc_slot(&mut self) -> Option<usize> {
        let start = self.first_free_hint.min(self.entries.len());
        let slot = self.entries[start..]
            .iter()
            .position(Option::is_none)
            .map(|offset| start + offset)
            .or_else(|| self.entries[..start].iter().position(Option::is_none))?;
        self.first_free_hint = slot + 1;
        Some(slot)
    }

    fn insert_entry(&mut self, slot: usize, entry: Entry) {
        self.entries[slot] = Some(entry);
        if slot + 1 > self.occupied_end {
            self.occupied_end = slot + 1;
        }
    }

    #[inline]
    fn publish_spare(&self, new_spare: u64) {
        if self.spare.load(Ordering::Relaxed) != new_spare {
            self.spare.store(new_spare, Ordering::Release);
        }
    }

    fn debug_assert_accounting(&self, limit: u64) {
        #[cfg(debug_assertions)]
        {
            debug_assert!(self.entries[self.occupied_end..]
                .iter()
                .all(Option::is_none));
            if self.occupied_end > 0 {
                debug_assert!(self.entries[self.occupied_end - 1].is_some());
            }
            if self.all_demands_fit {
                debug_assert!(!self.paused);
                debug_assert_eq!(self.pending_count, 0);
                debug_assert_eq!(self.active_benefit_count, 0);
                let mut retained = 0u64;
                let mut floors = 0u64;
                let mut desired = 0u128;
                for entry in self.live_entries() {
                    match entry.phase {
                        Phase::Retained | Phase::Admitting => {
                            retained += entry.granted;
                            debug_assert_eq!(entry.target.load(Ordering::Relaxed), entry.granted);
                        }
                        Phase::Active => {
                            floors += entry.policy.floor;
                            desired += u128::from(entry.demand.saturating_sub(entry.policy.floor));
                            debug_assert_eq!(
                                entry.target.load(Ordering::Relaxed),
                                entry.demand.max(entry.policy.floor)
                            );
                        }
                        Phase::Pending => unreachable!("pending_count is 0"),
                    }
                }
                debug_assert_eq!(self.sum_retained_granted, retained);
                debug_assert_eq!(self.sum_active_floors, floors);
                debug_assert_eq!(self.sum_active_desired, desired);
                debug_assert!(desired <= u128::from(limit - retained - floors));
                debug_assert_eq!(
                    self.spare.load(Ordering::Relaxed),
                    limit.saturating_sub(self.granted)
                );
            }
        }
        #[cfg(not(debug_assertions))]
        let _ = limit;
    }

    fn wake_sync_waiters(&self) {
        if self.pending_count > 0 {
            self.wake.notify_all();
        }
    }

    fn remove_entry(&mut self, slot: usize, pool: &Pool) -> Option<Entry> {
        let removed = self.entries[slot].take()?;
        if slot < self.first_free_hint {
            self.first_free_hint = slot;
        }
        while self.occupied_end > 0 && self.entries[self.occupied_end - 1].is_none() {
            self.occupied_end -= 1;
        }
        if removed.phase == Phase::Pending {
            self.pending_count = self.pending_count.saturating_sub(1);
        }
        if removed.benefit.is_some() {
            self.active_benefit_count = self.active_benefit_count.saturating_sub(1);
        }
        if removed.reclaimer.is_some() {
            pool.reclaimer_count.fetch_sub(1, Ordering::Release);
        }
        if removed.async_signal.is_some() {
            pool.async_waiters.fetch_sub(1, Ordering::Release);
        }
        Some(removed)
    }

    fn entry_mut(&mut self, slot: usize, id: u64) -> Result<&mut Entry, ElasticMemoryError> {
        self.entries
            .get_mut(slot)
            .and_then(Option::as_mut)
            .filter(|e| e.id == id)
            .ok_or(ElasticMemoryError::Closed)
    }

    fn oldest_pending(&self) -> Option<u64> {
        if self.pending_count == 0 {
            return None;
        }
        self.live_entries()
            .filter(|e| e.phase == Phase::Pending)
            .map(|e| e.id)
            .min()
    }

    /// At most four successful small admissions may bypass a blocked head.
    /// After that, returned capacity is protected until it fits or leaves.
    fn selected_pending(&self, limit: u64) -> Option<u64> {
        if self.pending_count == 0 {
            return None;
        }
        let available = limit - self.granted;
        let mut head: Option<&Entry> = None;
        let mut smallest_fit: Option<u64> = None;
        for entry in self.live_entries() {
            if entry.phase != Phase::Pending {
                continue;
            }
            if head.is_none_or(|prev| entry.id < prev.id) {
                head = Some(entry);
            }
            if entry.policy.floor <= available && smallest_fit.is_none_or(|prev| entry.id < prev) {
                smallest_fit = Some(entry.id);
            }
        }
        let first = head?;
        if first.policy.floor <= available {
            return Some(first.id);
        }
        if first.bypasses >= 4 {
            return None;
        }
        smallest_fit
    }

    /// Equal max-min targets above progress floors, capped by declared demand.
    /// No allocation or callbacks: bounded by owner count and 64 search steps.
    fn retarget(&mut self, limit: u64) {
        let summary = self.distribute(limit, None, |entry, target| {
            if entry.target.load(Ordering::Relaxed) != target {
                entry.target.store(target, Ordering::Release);
            }
        });
        self.sum_retained_granted = summary.retained;
        self.sum_active_floors = summary.floors;
        self.sum_active_desired = summary.desired;
        self.all_demands_fit = summary.all_demands_fit;
        self.debug_assert_accounting(limit);
    }

    // Projecting one owner's maximum demand gives the fair ceiling for its
    // next draw. A projection must never publish targets, spare or wakeups.
    fn distribute(
        &self,
        limit: u64,
        projected: Option<u64>,
        mut visit: impl FnMut(&Entry, u64),
    ) -> DistributeSummary {
        // Use one freshness decision for the fit check and every water level.
        let active_benefits = benefit::active_policy(self);
        let demand_for = |entry: &Entry| {
            if projected == Some(entry.id) {
                entry.policy.hard
            } else {
                entry.effective_demand(active_benefits)
            }
        };
        let mut retained = 0u64;
        let mut floors = 0u64;
        let mut total_demand = Some(0u64);
        let mut total_desired_u128 = 0u128;
        let mut oldest: Option<&Entry> = None;
        let mut active_count = 0usize;
        for entry in self.live_entries() {
            match entry.phase {
                Phase::Retained | Phase::Admitting => retained += entry.granted,
                Phase::Active => {
                    active_count += 1;
                    floors += entry.policy.floor;
                    let desired = demand_for(entry).saturating_sub(entry.policy.floor);
                    total_desired_u128 += u128::from(desired);
                    total_demand = total_demand.and_then(|sum| sum.checked_add(desired));
                }
                Phase::Pending => {
                    if oldest.is_none_or(|previous| entry.id < previous.id) {
                        oldest = Some(entry);
                    }
                }
            }
        }
        let pending_floor = oldest.map_or(0, |entry| entry.policy.floor);
        let available = limit - retained - floors;
        // An infeasible pending floor waits for an owner to finish, rather than
        // demanding that active queries give up their progress guarantees.
        let pending_floor = if pending_floor <= available {
            pending_floor
        } else {
            0
        };
        if projected.is_none() {
            let new_spare = if self.paused {
                0
            } else {
                limit
                    .saturating_sub(self.granted)
                    .saturating_sub(pending_floor)
            };
            self.publish_spare(new_spare);
        }
        let extra = if self.paused {
            0
        } else {
            available - pending_floor
        };
        let all_fit = total_demand.is_some_and(|demand| demand <= extra);
        let summary = DistributeSummary {
            retained,
            floors,
            desired: total_desired_u128,
            all_demands_fit: all_fit
                && !self.paused
                && self.pending_count == 0
                && self.active_benefit_count == 0,
        };
        // With enough capacity, weights cannot alter any owner's target.
        // Skip the water-level search when all effective demands fit.
        if all_fit {
            for entry in self.live_entries() {
                let target = match entry.phase {
                    Phase::Active => demand_for(entry).max(entry.policy.floor),
                    Phase::Pending => entry.policy.floor,
                    Phase::Retained | Phase::Admitting => entry.granted,
                };
                visit(entry, target);
            }
            return summary;
        }
        // Pre-collect active (slot, desired, weight) once so the water-level
        // binary search touches a compact slice without scanning None slots or
        // recomputing benefit weights (u128 divisions) on every search step.
        const STACK_CAP: usize = 64;
        let mut stack_buf = [(0usize, 0u64, 1u64); STACK_CAP];
        let mut heap_buf: Vec<(usize, u64, u64)> = Vec::new();
        let active_slice: &mut [(usize, u64, u64)] = if active_count <= STACK_CAP {
            let mut len = 0;
            for (slot, entry) in self.entries[..self.occupied_end].iter().enumerate() {
                if let Some(entry) = entry
                    && entry.phase == Phase::Active
                {
                    let d = demand_for(entry).saturating_sub(entry.policy.floor);
                    let w = benefit::weight(entry, active_benefits);
                    stack_buf[len] = (slot, d, w);
                    len += 1;
                }
            }
            &mut stack_buf[..len]
        } else {
            heap_buf.reserve(active_count);
            for (slot, entry) in self.entries[..self.occupied_end].iter().enumerate() {
                if let Some(entry) = entry
                    && entry.phase == Phase::Active
                {
                    let d = demand_for(entry).saturating_sub(entry.policy.floor);
                    let w = benefit::weight(entry, active_benefits);
                    heap_buf.push((slot, d, w));
                }
            }
            &mut heap_buf
        };
        if active_benefits.is_some() {
            let mut divisor = 0u64;
            for &(_, _, w) in active_slice.iter() {
                let (mut a, mut b) = (divisor, w);
                while b != 0 {
                    (a, b) = (b, a % b);
                }
                divisor = a;
            }
            let divisor = divisor.max(1);
            if divisor > 1 {
                for item in active_slice.iter_mut() {
                    item.2 /= divisor;
                }
            }
        }
        let mut maximum_demand = 0u64;
        for &(_, d, _) in active_slice.iter() {
            if d > maximum_demand {
                maximum_demand = d;
            }
        }
        let fits = |water: u64| {
            let mut remaining = extra;
            for &(_, d, w) in active_slice.iter() {
                let wanted = water.saturating_mul(w).min(d);
                if wanted > remaining {
                    return false;
                }
                remaining -= wanted;
            }
            true
        };
        let mut high = extra.min(maximum_demand);
        let mut low = if fits(high) { high } else { 0 };
        while low < high {
            let mid = low + (high - low).div_ceil(2);
            if fits(mid) {
                low = mid;
            } else {
                high = mid - 1;
            }
        }
        let mut assigned = 0u64;
        for &(_, d, w) in active_slice.iter() {
            assigned += low.saturating_mul(w).min(d);
        }
        let mut remainder = extra - assigned;
        let mut active_idx = 0usize;
        for (slot, entry) in self.entries[..self.occupied_end].iter().enumerate() {
            let Some(e) = entry else {
                continue;
            };
            let target = match e.phase {
                Phase::Pending => e.policy.floor,
                Phase::Retained | Phase::Admitting => e.granted,
                Phase::Active => {
                    let (a_slot, d, w) = active_slice[active_idx];
                    debug_assert_eq!(a_slot, slot);
                    active_idx += 1;
                    let mut part = low.saturating_mul(w).min(d);
                    if part < d && remainder > 0 {
                        let increment = w.min(d - part).min(remainder);
                        part += increment;
                        remainder -= increment;
                    }
                    e.policy.floor + part
                }
            };
            visit(e, target);
        }
        summary
    }

    fn change_grant(&mut self, slot: usize, id: u64, bytes: u64) -> Result<(), ElasticMemoryError> {
        let entry = self.entry_mut(slot, id)?;
        let previous = entry.granted;
        entry.granted = bytes;
        self.granted = self.granted - previous + bytes;
        self.grant_changes = self.grant_changes.saturating_add(1);
        Ok(())
    }
}

impl ElasticMemoryRequest {
    /// Synchronous, deadline-aware admission. Waiters hold no query capacity.
    /// Cancellation is checked at most every 5 ms while parked; capacity changes
    /// notify immediately. Tokio hosts can use `admit_elastic_memory` from
    /// `hawdb-runtime-tokio` without parking a runtime worker.
    #[cfg(not(all(target_arch = "wasm32", target_os = "unknown")))]
    pub fn admit_waiting(
        mut self,
        task: &RuntimeTaskContext,
        timeout: Duration,
    ) -> Result<ElasticQueryMemory, ElasticMemoryError> {
        let deadline = Instant::now()
            .checked_add(timeout)
            .ok_or(ElasticMemoryError::InvalidPolicy)?;
        let mut first = true;
        loop {
            task.checkpoint().map_err(ElasticMemoryError::Stopped)?;
            if !first && Instant::now() >= deadline {
                return Err(ElasticMemoryError::TimedOut);
            }
            first = false;
            let governed_refusal = match self.try_admit() {
                Ok(Some(owner)) => {
                    task.checkpoint().map_err(ElasticMemoryError::Stopped)?;
                    return Ok(owner);
                }
                Ok(None) => false,
                Err(ElasticMemoryError::Governor(error)) if error.retryable => true,
                Err(error) => return Err(error),
            };
            let remaining = deadline.saturating_duration_since(Instant::now());
            if remaining.is_zero() {
                return Err(ElasticMemoryError::TimedOut);
            }
            let remaining = task.deadline().map_or(remaining, |until| {
                remaining.min(until.saturating_duration_since(Instant::now()))
            });
            if remaining.is_zero() {
                task.checkpoint().map_err(ElasticMemoryError::Stopped)?;
                return Err(ElasticMemoryError::TimedOut);
            }
            let query = self.query.as_ref().ok_or(ElasticMemoryError::Closed)?;
            let pool = lock(&query.pool.state);
            // Recheck under the same mutex used by grant release, so a release
            // between try_admit and parking cannot lose its notification.
            if !governed_refusal
                && !pool.paused
                && pool.selected_pending(query.pool.limit) == Some(query.id)
                && query.pool.limit - pool.granted >= query.policy.floor
            {
                continue;
            }
            let _wait = query
                .pool
                .wake
                .wait_timeout(pool, remaining.min(Duration::from_millis(5)))
                .unwrap_or_else(|poisoned| poisoned.into_inner());
        }
    }

    /// Subscribe before the first waiting attempt. Each pending request has
    /// one listener; progress notifications advance the selected waiter only.
    #[doc(hidden)]
    pub fn admission_notification(
        &mut self,
    ) -> Result<ElasticMemoryAdmissionNotification, ElasticMemoryError> {
        let query = self.query.as_ref().ok_or(ElasticMemoryError::Closed)?;
        let mut pool = lock(&query.pool.state);
        let entry = pool.entry_mut(query.slot, query.id)?;
        if entry.async_signal.is_some() {
            return Err(ElasticMemoryError::InvalidPolicy);
        }
        let signal = Arc::new(RuntimeAdmissionSignal::default());
        let observed = signal.generation();
        entry.async_signal = Some(signal.clone());
        query.pool.async_waiters.fetch_add(1, Ordering::Release);
        Ok(ElasticMemoryAdmissionNotification { signal, observed })
    }

    /// Protect additional workspace until the admitted owner closes. The
    /// request keeps its queue age and holds no allocation while pending.
    /// Returns false without changing the request if the hard ceiling cannot
    /// cover the workspace and the existing execution floor simultaneously.
    #[doc(hidden)]
    pub fn set_pending_workspace(&mut self, bytes: NonZeroU64) -> Result<bool, ElasticMemoryError> {
        let query = self.query.as_ref().ok_or(ElasticMemoryError::Closed)?;
        let Some(floor) = query
            .policy
            .floor
            .checked_add(bytes.get())
            .filter(|floor| *floor <= query.policy.hard)
        else {
            return Ok(false);
        };
        let mut local = lock(&query.state);
        let mut pool = lock(&query.pool.state);
        let entry = pool.entry_mut(query.slot, query.id)?;
        debug_assert_eq!(entry.phase, Phase::Pending);
        entry.policy.floor = floor;
        local.phase_floor_bytes = bytes.get();
        local.pending_workspace_bytes = bytes.get();
        pool.retarget(query.pool.limit);
        if pool.pending_count > 1 {
            pool.wake_sync_waiters();
        }
        let signal = query.pool.take_selected_async(&pool);
        drop(pool);
        drop(local);
        if let Some(signal) = signal {
            signal.notify();
        }
        Ok(true)
    }

    /// Nonblocking. `None` retains age-ordered queue position; cancellation is Drop.
    /// Runtime integration must supply deadline-aware waiting, not busy polling.
    pub fn try_admit(&mut self) -> Result<Option<ElasticQueryMemory>, ElasticMemoryError> {
        let result = self.try_admit_once();
        if matches!(result, Ok(None))
            || matches!(result, Err(ElasticMemoryError::Governor(error)) if error.retryable)
        {
            let query = self.query.as_ref().ok_or(ElasticMemoryError::Closed)?;
            let floor = query.policy.floor + lock(&query.state).phase_floor_bytes;
            if query.reclaim_donors(floor) {
                let retried = self.try_admit_once();
                if let Ok(Some(owner)) = &retried {
                    owner.inner.record_recovered_retry();
                }
                return retried;
            }
        }
        result
    }

    fn try_admit_once(&mut self) -> Result<Option<ElasticQueryMemory>, ElasticMemoryError> {
        let query = self.query.as_ref().ok_or(ElasticMemoryError::Closed)?;
        let mut local = lock(&query.state);
        let mut pool = lock(&query.pool.state);
        if pool.paused || pool.selected_pending(query.pool.limit) != Some(query.id) {
            return Ok(None);
        }
        let available = query.pool.limit - pool.granted;
        let floor = query.policy.floor + local.phase_floor_bytes;
        if available < floor {
            return Ok(None);
        }
        let head = pool
            .oldest_pending()
            .expect("selected pending owner exists");
        let bypass = head != query.id;
        let grant = if bypass {
            floor
        } else {
            query.policy.initial.max(floor).min(available)
        };
        pool.change_grant(query.slot, query.id, grant)?;
        // Claim the bypass before dropping the coordinator lock for governor
        // admission. Concurrent tentative grants must share the same bound.
        if bypass {
            pool.entries
                .iter_mut()
                .flatten()
                .find(|entry| entry.id == head)
                .expect("pending head exists")
                .bypasses += 1;
        }
        pool.pending_count = pool.pending_count.saturating_sub(1);
        if query.pool.governor.is_none() {
            let entry = pool.entry_mut(query.slot, query.id)?;
            entry.phase = Phase::Active;
            let signal_old = entry.async_signal.take();
            if signal_old.is_some() {
                query.pool.async_waiters.fetch_sub(1, Ordering::Release);
            }
            pool.retarget(query.pool.limit);
            pool.wake_sync_waiters();
            let next_signal = query.pool.take_selected_async(&pool);
            drop(pool);
            local.granted = grant;
            query.granted.store(grant, Ordering::Release);
            local.diagnostics.initial_grant_bytes = grant;
            local.diagnostics.peak_grant_bytes = grant;
            local.diagnostics.queue_duration = query.requested_at.elapsed();
            drop(local);
            drop(signal_old);
            if let Some(signal) = next_signal {
                signal.notify();
            }
            return Ok(Some(ElasticQueryMemory {
                inner: self.query.take().unwrap(),
            }));
        }
        pool.entry_mut(query.slot, query.id)?.phase = Phase::Admitting;
        pool.retarget(query.pool.limit);
        drop(pool);
        let grant = match query.back_grant(&mut local, grant, floor) {
            Ok(grant) => grant,
            Err(error) => {
                let mut pool = lock(&query.pool.state);
                pool.change_grant(query.slot, query.id, 0)?;
                pool.entry_mut(query.slot, query.id)?.phase = Phase::Pending;
                pool.pending_count += 1;
                if bypass
                    && let Some(first) = pool
                        .entries
                        .iter_mut()
                        .flatten()
                        .find(|entry| entry.id == head)
                {
                    first.bypasses -= 1;
                }
                pool.retarget(query.pool.limit);
                pool.wake_sync_waiters();
                let signal = query.pool.take_selected_async(&pool);
                drop(pool);
                drop(local);
                if let Some(signal) = signal {
                    signal.notify();
                }
                return Err(error);
            }
        };
        let mut pool = lock(&query.pool.state);
        let entry = pool.entry_mut(query.slot, query.id)?;
        entry.phase = Phase::Active;
        let signal = entry.async_signal.take();
        if signal.is_some() {
            query.pool.async_waiters.fetch_sub(1, Ordering::Release);
        }
        local.granted = grant;
        query.granted.store(grant, Ordering::Release);
        local.diagnostics.initial_grant_bytes = grant;
        local.diagnostics.peak_grant_bytes = grant;
        local.diagnostics.queue_duration = query.requested_at.elapsed();
        pool.retarget(query.pool.limit);
        pool.wake_sync_waiters();
        let next_signal = query.pool.take_selected_async(&pool);
        drop(pool);
        drop(local);
        drop(signal);
        if let Some(signal) = next_signal {
            signal.notify();
        }
        Ok(Some(ElasticQueryMemory {
            inner: self.query.take().unwrap(),
        }))
    }
}

impl Drop for ElasticMemoryRequest {
    fn drop(&mut self) {
        if let Some(query) = &self.query {
            let mut local = lock(&query.state);
            local.closed = true;
            local.diagnostics.queue_duration = query.requested_at.elapsed();
            query.closed.store(true, Ordering::Release);
            let mut pool = lock(&query.pool.state);
            if pool.entry_mut(query.slot, query.id).is_ok() {
                let removed = pool.remove_entry(query.slot, &query.pool).unwrap();
                pool.retarget(query.pool.limit);
                pool.wake_sync_waiters();
                let signal = query.pool.take_selected_async(&pool);
                drop(pool);
                drop(local);
                drop(removed);
                if let Some(signal) = signal {
                    signal.notify();
                }
            }
        }
    }
}

mod diagnostics;
pub use diagnostics::{
    ElasticMemoryEvents, ElasticMemoryObservation, ElasticMemoryOwnershipReport,
    ElasticOperatorSpill, ElasticSpillAttribution, ElasticSpillCounters,
};
mod phase;
pub use phase::ElasticMemoryPhase;
mod benefit;
pub use benefit::{ElasticBenefitPolicy, ElasticMemoryBenefit, ElasticMemoryBenefitSnapshot};

impl ElasticQueryMemory {
    /// Registers a storage-owned clean-cache callback, without extending its
    /// lifetime. Query result/working memory must never be registered as clean.
    pub fn register_reclaimer(
        &self,
        reclaimer: Weak<dyn ElasticMemoryReclaimer>,
    ) -> Result<(), ElasticMemoryError> {
        let mut pool = lock(&self.inner.pool.state);
        let entry = pool.entry_mut(self.inner.slot, self.inner.id)?;
        if entry.phase != Phase::Active
            || entry
                .reclaimer
                .as_ref()
                .is_some_and(|old| old.strong_count() != 0)
        {
            return Err(ElasticMemoryError::InvalidPolicy);
        }
        let had_reclaimer = entry.reclaimer.is_some();
        let had_benefit = entry.benefit.take().is_some();
        entry.reclaimer = Some(reclaimer);
        if had_benefit {
            pool.active_benefit_count = pool.active_benefit_count.saturating_sub(1);
            pool.retarget(self.inner.pool.limit);
        }
        if !had_reclaimer {
            self.inner
                .pool
                .reclaimer_count
                .fetch_add(1, Ordering::Release);
        }
        Ok(())
    }

    /// Return unused cache capacity after storage has destroyed evicted payloads.
    /// Live leases and active phase minima remain authoritative.
    pub fn reclaim_to_floor(&self) -> u64 {
        let mut local = lock(&self.inner.state);
        let floor = self
            .inner
            .policy
            .floor
            .saturating_add(local.phase_floor_bytes);
        let refund = self
            .inner
            .reclaim_to_with(&mut local, floor, |entry, _pool, used, closed| {
                if !closed {
                    entry.reset_demand(used.max(floor));
                }
            });
        drop(local);
        self.inner.finish_refund(refund)
    }

    /// Transfers any workspace floor reserved while pending into a drop guard so
    /// the caller can release that floor once plan rebuild finishes.
    #[doc(hidden)]
    pub fn take_pending_workspace_phase(&self) -> Option<ElasticMemoryPhase> {
        let mut local = lock(&self.inner.state);
        let bytes = std::mem::take(&mut local.pending_workspace_bytes);
        if bytes == 0 || local.closed {
            return None;
        }
        Some(ElasticMemoryPhase::from_existing(self.inner.clone(), bytes))
    }

    /// Lock-free current grant bytes for runtime admission reporting.
    #[doc(hidden)]
    pub fn granted_bytes(&self) -> u64 {
        self.inner.granted.load(Ordering::Acquire)
    }

    /// Maximum unused headroom currently attainable by this owner (local unused
    /// grant plus non-paused pool spare capacity, capped by remaining hard limit).
    #[doc(hidden)]
    pub fn attainable_headroom_bytes(&self) -> u64 {
        let granted = self.inner.granted.load(Ordering::Acquire);
        let used = self.inner.used.load(Ordering::Acquire);
        let local_unused = granted.saturating_sub(used);
        let spare = if self.inner.pool.paused.load(Ordering::Acquire) {
            0
        } else {
            self.inner.pool.spare.load(Ordering::Acquire)
        };
        local_unused
            .saturating_add(spare)
            .min(self.inner.policy.hard.saturating_sub(used))
    }
    /// Protect additional simultaneous phase workspace without charging it as
    /// live memory. Draws still use ordinary leases from the same grant. Refusal
    /// leaves the previous phase intact; callers must not allocate on refusal.
    pub fn enter_phase(&self, bytes: NonZeroU64) -> Result<ElasticMemoryPhase, ElasticMemoryError> {
        ElasticMemoryPhase::enter(self.inner.clone(), bytes.get())
    }

    /// Experimental embedded query context. Keep this owner until execution ends;
    /// results may outlive it. This pool covers query-ledger allocations only,
    /// not all host/storage memory. Existing fixed caps still apply.
    ///
    /// Existing controllers are refused rather than replaced. For a governed
    /// pool, use `bind_execution_context` to attach a compatible execution permit.
    pub fn bind_task_context(
        &self,
        context: RuntimeTaskContext,
    ) -> Result<RuntimeTaskContext, ElasticMemoryError> {
        if context.has_resource_controllers() || context.memory_reservation().is_some() {
            return Err(ElasticMemoryError::InvalidPolicy);
        }
        if self.inner.closed.load(Ordering::Acquire) {
            return Err(ElasticMemoryError::Closed);
        }
        let quantum = usize::try_from(self.inner.pool.quantum)
            .ok()
            .and_then(NonZeroUsize::new)
            .ok_or(ElasticMemoryError::InvalidPolicy)?;
        let controller: Arc<dyn RuntimeMemoryController> =
            Arc::new(QueryController(self.inner.clone()));
        Ok(context
            .with_memory_controller(controller.clone())
            .with_memory_target(Arc::new(QueryTarget {
                query: self.inner.clone(),
                controller,
                quantum,
            })))
    }

    /// Bind CPU/I/O from a zero-memory execution permit on the same governor.
    /// The query grant is the sole memory owner, including storage allocations;
    /// releasing execution must not release caller-retained memory.
    pub fn bind_execution_context(
        &self,
        permit: &RuntimePermit,
        context: RuntimeTaskContext,
    ) -> Result<RuntimeTaskContext, ElasticMemoryError> {
        let request = permit.request();
        if request.memory_bytes != 0
            || request.result_bytes != 0
            || !lock(&self.inner.state)
                .backing
                .as_ref()
                .is_some_and(|backing| backing.shares_governor_with(permit))
        {
            return Err(ElasticMemoryError::InvalidPolicy);
        }
        Ok(permit.bind_cpu_and_io(self.bind_task_context(context)?))
    }

    pub fn reserve(&self, bytes: u64) -> Result<ElasticMemoryLease, ElasticMemoryError> {
        self.inner.reserve(bytes)?;
        Ok(ElasticMemoryLease {
            query: self.inner.clone(),
            bytes,
        })
    }

    /// Safe-point hook: returns unused capacity only, never live allocations.
    pub fn reclaim_unused(&self) -> u64 {
        self.inner.reclaim_unused()
    }

    /// Phase/idle boundary: return all unused credits above the progress floor
    /// and lower declared demand. Future draws can request growth again.
    pub fn release_unused(&self) -> u64 {
        let mut local = lock(&self.inner.state);
        let target = self
            .inner
            .policy
            .floor
            .saturating_add(local.phase_floor_bytes);
        let refund =
            self.inner
                .reclaim_to_with(&mut local, target, |entry, _pool, used, closed| {
                    if !closed {
                        entry.reset_demand(used.max(entry.policy.floor));
                    }
                });
        drop(local);
        self.inner.finish_refund(refund)
    }

    pub fn target_bytes(&self) -> u64 {
        self.inner.target.load(Ordering::Acquire)
    }

    pub fn diagnostics(&self) -> ElasticQueryMemoryDiagnostics {
        self.inner.diagnostics()
    }

    pub fn snapshot(&self) -> ElasticQueryMemorySnapshot {
        let state = lock(&self.inner.state);
        ElasticQueryMemorySnapshot {
            granted_bytes: state.granted,
            used_bytes: state.used,
            peak_bytes: state.peak,
            target_bytes: self.target_bytes(),
            hard_limit_bytes: self.inner.policy.hard,
        }
    }
}

impl Query {
    fn reclaim_unused(&self) -> u64 {
        // Fast path: if all granted capacity is live (or at/below base floor),
        // nothing can be returned without locking query state or sampling host feedback.
        let granted = self.granted.load(Ordering::Acquire);
        let used = self.used.load(Ordering::Acquire);
        if granted <= used || granted <= self.policy.floor {
            return 0;
        }
        // Pressure sampling belongs at an explicit safe point, not every lease
        // release. Preserve the admitted floor even when feedback asks for less.
        let target = self.target.load(Ordering::Acquire);
        let target = self.pool.feedback.as_ref().map_or(target, |feedback| {
            target.min(feedback.target_bytes(self.policy.hard))
        });
        if granted <= target.max(self.policy.floor) {
            return 0;
        }
        let mut local = lock(&self.state);
        let target = target.max(self.policy.floor.saturating_add(local.phase_floor_bytes));
        let refund = self.reclaim_to(&mut local, target);
        drop(local);
        self.finish_refund(refund)
    }

    fn diagnostics(&self) -> ElasticQueryMemoryDiagnostics {
        let local = lock(&self.state);
        ElasticQueryMemoryDiagnostics {
            closed: local.closed,
            ..local.diagnostics
        }
    }

    fn back_grant(
        &self,
        local: &mut QueryState,
        next: u64,
        minimum: u64,
    ) -> Result<u64, ElasticMemoryError> {
        match self.back_exact_grant(local, next) {
            Ok(()) => Ok(next),
            Err(_) if next > minimum => {
                let signal = {
                    let mut pool = lock(&self.pool.state);
                    pool.change_grant(self.slot, self.id, minimum)?;
                    pool.retarget(self.pool.limit);
                    pool.wake_sync_waiters();
                    self.pool.take_selected_async(&pool)
                };
                if let Some(signal) = signal {
                    signal.notify();
                }
                self.back_exact_grant(local, minimum)?;
                Ok(minimum)
            }
            Err(error) => Err(error),
        }
    }

    fn back_exact_grant(
        &self,
        local: &mut QueryState,
        next: u64,
    ) -> Result<(), ElasticMemoryError> {
        let Some(governor) = &self.pool.governor else {
            return Ok(());
        };
        let additional = next - local.granted;
        if let Some(backing) = &mut local.backing {
            backing
                .try_grow(self.policy.priority, additional)
                .map_err(ElasticMemoryError::Governor)?;
        } else {
            local.backing = Some(
                governor
                    .reserve_retained_memory(self.policy.priority, additional)
                    .map_err(ElasticMemoryError::Governor)?,
            );
        }
        Ok(())
    }

    fn reserve_runtime(&self, bytes: u64, ceiling: u64) -> Result<(), RuntimeMemoryError> {
        if bytes > ceiling {
            return Err(RuntimeMemoryError::ReservationExceeded {
                requested_bytes: bytes,
                available_bytes: ceiling,
            });
        }
        self.reserve_capped(bytes, Some(ceiling))
            .map_err(|error| match error {
                ElasticMemoryError::Closed => RuntimeMemoryError::Closed,
                ElasticMemoryError::Governor(error) => RuntimeMemoryError::AdmissionDenied {
                    requested_bytes: error.requested,
                    available_bytes: error.available,
                    retryable: error.retryable,
                },
                ElasticMemoryError::HardLimit => {
                    let local = lock(&self.state);
                    let ceiling_exceeded = local
                        .used
                        .checked_add(bytes)
                        .is_none_or(|next| next > ceiling && next <= self.policy.hard);
                    if ceiling_exceeded {
                        return RuntimeMemoryError::ReservationExceeded {
                            requested_bytes: bytes,
                            available_bytes: ceiling.saturating_sub(local.used),
                        };
                    }
                    let pool = lock(&self.pool.state);
                    let available = if pool.paused {
                        0
                    } else {
                        (self.policy.hard - local.used).min(
                            (local.granted - local.used)
                                .saturating_add(self.pool.limit - pool.granted),
                        )
                    };
                    RuntimeMemoryError::AdmissionDenied {
                        requested_bytes: bytes,
                        available_bytes: available,
                        retryable: false,
                    }
                }
                _ => {
                    let local = lock(&self.state);
                    let pool = lock(&self.pool.state);
                    let available = if pool.paused {
                        0
                    } else {
                        (self.policy.hard.min(ceiling).saturating_sub(local.used)).min(
                            (local.granted - local.used)
                                .saturating_add(self.pool.limit - pool.granted),
                        )
                    };
                    RuntimeMemoryError::AdmissionDenied {
                        requested_bytes: bytes,
                        available_bytes: available,
                        retryable: error == ElasticMemoryError::Capacity,
                    }
                }
            })?;
        Ok(())
    }

    fn reserve(&self, bytes: u64) -> Result<(), ElasticMemoryError> {
        self.reserve_capped(bytes, None)
    }

    fn reserve_capped(&self, bytes: u64, ceiling: Option<u64>) -> Result<(), ElasticMemoryError> {
        let result = self.reserve_once(bytes, ceiling).inspect_err(|error| {
            self.record_refusal(*error, false);
        });
        if (matches!(result, Err(ElasticMemoryError::Capacity))
            || matches!(result, Err(ElasticMemoryError::Governor(error)) if error.retryable))
            && self.reclaim_donors(bytes)
        {
            let retried = self.reserve_once(bytes, ceiling).inspect_err(|error| {
                self.record_refusal(*error, false);
            });
            if retried.is_ok() {
                self.record_recovered_retry();
            }
            return retried;
        }
        result
    }

    fn reserve_once(&self, bytes: u64, ceiling: Option<u64>) -> Result<(), ElasticMemoryError> {
        let mut local = lock(&self.state);
        if local.closed {
            return Err(ElasticMemoryError::Closed);
        }
        let hard = ceiling.map_or(self.policy.hard, |cap| self.policy.hard.min(cap));
        let next = local
            .used
            .checked_add(bytes)
            .filter(|n| *n <= hard)
            .ok_or(ElasticMemoryError::HardLimit)?;
        if next > local.granted {
            let mut pool = lock(&self.pool.state);
            if pool.paused {
                local.growth_streak = 0;
                local.diagnostics.growth_refusals =
                    local.diagnostics.growth_refusals.saturating_add(1);
                return Err(ElasticMemoryError::Capacity);
            }
            let quantum = self.pool.quantum;
            // After consecutive uncontended growths, widen the refill step as
            // an exact multiple of `quantum` (capped at 64 KiB and 12.5% of
            // spare capacity) to avoid global pool/governor mutex convoys on
            // small quanta while staying strictly fine-grained under pressure.
            let step = if local.growth_streak > 0
                && (MIN_ADAPTIVE_GRANT_QUANTUM_BYTES..MAX_ADAPTIVE_GRANT_STEP_BYTES)
                    .contains(&quantum)
                && pool.all_demands_fit
                && pool.pending_count == 0
                && pool.active_benefit_count == 0
            {
                let spare = pool.spare.load(Ordering::Relaxed);
                let max_mult = (MAX_ADAPTIVE_GRANT_STEP_BYTES / quantum)
                    .min((spare / 8) / quantum)
                    .max(1);
                let mult = (1u64 << local.growth_streak.min(4)).min(max_mult);
                quantum.saturating_mul(mult)
            } else {
                quantum
            };
            let desired = align_up_step(next, step, hard);
            let (previous_demand, demand_changed, entry_floor) = {
                let entry = pool.entry_mut(self.slot, self.id)?;
                let previous_demand = entry.demand;
                let demand_changed = desired > previous_demand;
                if demand_changed {
                    entry.demand = desired;
                }
                (previous_demand, demand_changed, entry.policy.floor)
            };
            if !demand_changed && pool.active_benefit_count == 0 {
                // No entry demand or active benefit observation changed; cached
                // target and spare capacity remain exact under the pool lock.
            } else if demand_changed
                && pool.all_demands_fit
                && !pool.paused
                && pool.pending_count == 0
                && pool.active_benefit_count == 0
            {
                let prev_desired = u128::from(previous_demand.saturating_sub(entry_floor));
                let next_desired = u128::from(desired.saturating_sub(entry_floor));
                let next_sum = pool.sum_active_desired - prev_desired + next_desired;
                let extra = self
                    .pool
                    .limit
                    .saturating_sub(pool.sum_retained_granted)
                    .saturating_sub(pool.sum_active_floors);
                if next_sum <= u128::from(extra) {
                    pool.sum_active_desired = next_sum;
                    let next_target = desired.max(entry_floor);
                    if self.target.load(Ordering::Relaxed) != next_target {
                        self.target.store(next_target, Ordering::Release);
                    }
                    pool.debug_assert_accounting(self.pool.limit);
                } else {
                    pool.retarget(self.pool.limit);
                }
            } else {
                pool.retarget(self.pool.limit);
            }
            let target = self.target.load(Ordering::Acquire);
            // Respect capacity protected for the oldest pending waiter (`spare`).
            let available = pool.spare.load(Ordering::Relaxed);
            let grant = desired
                .min(local.granted.saturating_add(available))
                .min(target);
            if grant < next {
                local.growth_streak = 0;
                local.diagnostics.growth_refusals =
                    local.diagnostics.growth_refusals.saturating_add(1);
                return Err(ElasticMemoryError::Capacity);
            }
            pool.change_grant(self.slot, self.id, grant)?;
            // The target calculation above already includes this demand. An
            // active grant changes only spare capacity, not floors, demands,
            // retained grants or pending order. Publish that delta while the
            // same pool lock still protects the sampled allocation decision.
            let spare = pool.spare.load(Ordering::Relaxed);
            pool.spare.store(
                spare.saturating_sub(grant - local.granted),
                Ordering::Release,
            );
            drop(pool);
            local.granted = match self.back_grant(&mut local, grant, next) {
                Ok(grant) => grant,
                Err(error) => {
                    let signal = {
                        let mut pool = lock(&self.pool.state);
                        local.growth_streak = 0;
                        local.diagnostics.growth_refusals =
                            local.diagnostics.growth_refusals.saturating_add(1);
                        if demand_changed && let Ok(entry) = pool.entry_mut(self.slot, self.id) {
                            entry.demand = previous_demand;
                        }
                        pool.change_grant(self.slot, self.id, local.granted)?;
                        pool.retarget(self.pool.limit);
                        pool.wake_sync_waiters();
                        self.pool.take_selected_async(&pool)
                    };
                    drop(local);
                    if let Some(signal) = signal {
                        signal.notify();
                    }
                    return Err(error);
                }
            };
            self.granted.store(local.granted, Ordering::Release);
            local.growth_streak = if local.granted == desired {
                local.growth_streak.saturating_add(1)
            } else {
                0
            };
            local.diagnostics.peak_grant_bytes =
                local.diagnostics.peak_grant_bytes.max(local.granted);
        }
        local.used = next;
        self.used.store(next, Ordering::Release);
        local.peak = local.peak.max(next);
        Ok(())
    }

    fn reclaim(
        &self,
        local: &mut QueryState,
    ) -> (
        u64,
        Option<RuntimeRetainedMemory>,
        Option<Arc<RuntimeAdmissionSignal>>,
    ) {
        self.reclaim_to(local, self.target.load(Ordering::Acquire))
    }

    fn reclaim_to(
        &self,
        local: &mut QueryState,
        target: u64,
    ) -> (
        u64,
        Option<RuntimeRetainedMemory>,
        Option<Arc<RuntimeAdmissionSignal>>,
    ) {
        let target = if local.closed { 0 } else { target };
        let next = local.granted.min(local.used.max(target));
        if next == local.granted {
            return (0, None, None);
        }
        self.reclaim_to_with(local, target, |_, _, _, _| {})
    }

    fn reclaim_to_with(
        &self,
        local: &mut QueryState,
        target: u64,
        update_entry: impl FnOnce(&mut Entry, &mut usize, u64, bool),
    ) -> (
        u64,
        Option<RuntimeRetainedMemory>,
        Option<Arc<RuntimeAdmissionSignal>>,
    ) {
        let closed = local.closed;
        let used = local.used;
        let target = if closed { 0 } else { target };
        let next = local.granted.min(used.max(target));
        let mut pool = lock(&self.pool.state);
        let Ok(entry) = pool.entry_mut(self.slot, self.id) else {
            return (0, None, None);
        };
        let was_active = entry.phase == Phase::Active;
        let old_floor = entry.policy.floor;
        let old_desired = u128::from(entry.demand.saturating_sub(old_floor));
        let mut benefit_delta = 0usize;
        update_entry(entry, &mut benefit_delta, used, closed);
        if benefit_delta > 0 {
            pool.active_benefit_count = pool.active_benefit_count.saturating_sub(benefit_delta);
        }
        let released = local.granted - next;
        if released > 0 {
            let _ = pool.change_grant(self.slot, self.id, next);
            local.growth_streak = 0;
            local.diagnostics.released_grant_bytes = local
                .diagnostics
                .released_grant_bytes
                .saturating_add(released);
            local.granted = next;
            self.granted.store(next, Ordering::Release);
        }
        if closed && next == 0 {
            let _ = pool.remove_entry(self.slot, &self.pool);
            if was_active
                && pool.all_demands_fit
                && !pool.paused
                && pool.pending_count == 0
                && pool.active_benefit_count == 0
            {
                pool.sum_active_floors -= old_floor;
                pool.sum_active_desired -= old_desired;
                pool.publish_spare(self.pool.limit.saturating_sub(pool.granted));
                pool.debug_assert_accounting(self.pool.limit);
            } else {
                pool.retarget(self.pool.limit);
            }
        } else {
            pool.retarget(self.pool.limit);
        }
        let signal = if released > 0 || (closed && next == 0) {
            pool.wake_sync_waiters();
            self.pool.take_selected_async(&pool)
        } else {
            None
        };
        drop(pool);
        let refund = if released == 0 {
            None
        } else if next == 0 {
            local.backing.take()
        } else {
            local
                .backing
                .as_mut()
                .map(|backing| backing.split_refund(released))
        };
        (released, refund, signal)
    }

    fn finish_refund(
        &self,
        (released, refund, signal): (
            u64,
            Option<RuntimeRetainedMemory>,
            Option<Arc<RuntimeAdmissionSignal>>,
        ),
    ) -> u64 {
        // The selected waiter needs both domain and governor capacity back.
        drop(refund);
        if let Some(signal) = signal {
            signal.notify();
        }
        released
    }

    fn release(&self, bytes: u64) {
        if bytes == 0 {
            return;
        }
        let mut local = lock(&self.state);
        local.used -= bytes;
        self.used.store(local.used, Ordering::Release);
        let refund = self.reclaim(&mut local);
        drop(local);
        self.finish_refund(refund);
    }
}

impl Drop for ElasticQueryMemory {
    fn drop(&mut self) {
        let mut local = lock(&self.inner.state);
        local.closed = true;
        self.inner.closed.store(true, Ordering::Release);
        let refund =
            self.inner
                .reclaim_to_with(&mut local, 0, |entry, benefit_delta, _used, _closed| {
                    entry.phase = Phase::Retained;
                    entry.policy.floor = 0;
                    if entry.benefit.take().is_some() {
                        *benefit_delta += 1;
                    }
                });
        drop(local);
        self.inner.finish_refund(refund);
    }
}

impl ElasticMemoryLease {
    /// Inspect the original owner even after execution closes with retained data.
    pub fn diagnostics(&self) -> ElasticQueryMemoryDiagnostics {
        self.query.diagnostics()
    }

    pub fn bytes(&self) -> u64 {
        self.bytes
    }

    pub fn grow(&mut self, bytes: u64) -> Result<(), ElasticMemoryError> {
        self.query.reserve(bytes)?;
        self.bytes += bytes;
        Ok(())
    }

    /// Shrink only after destroying the corresponding backing allocation.
    pub fn shrink(&mut self, bytes: u64) {
        let released = self.bytes.min(bytes);
        self.query.release(released);
        self.bytes -= released;
    }
}

impl Drop for ElasticMemoryLease {
    fn drop(&mut self) {
        self.query.release(self.bytes);
    }
}

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
}

#[cfg(test)]
mod governed_tests;
#[cfg(test)]
mod tests;

#[derive(Debug)]
struct QueryController(Arc<Query>);

impl QueryController {
    fn record_spill(&self, operator: Option<&'static str>, logical_bytes: u64, runs: u64) {
        let mut state = lock(&self.0.state);
        let events = &mut state.events;
        events.completed_spill_trackers = events.completed_spill_trackers.saturating_add(1);
        events.logical_spill_bytes = events.logical_spill_bytes.saturating_add(logical_bytes);
        events.spill_runs = events.spill_runs.saturating_add(runs);
        state
            .spill_attribution
            .counters(operator)
            .record_spill(logical_bytes, runs);
    }

    fn record_pass(&self, operator: Option<&'static str>, completed: bool) {
        let mut state = lock(&self.0.state);
        let counter = if completed {
            &mut state.events.completed_compaction_passes
        } else {
            &mut state.events.interrupted_compaction_passes
        };
        *counter = counter.saturating_add(1);
        state
            .spill_attribution
            .counters(operator)
            .record_pass(completed);
    }
}

impl RuntimeMemoryController for QueryController {
    fn record_query_spill(&self, logical_bytes: u64, runs: u64) {
        self.record_spill(None, logical_bytes, runs);
    }

    fn record_query_spill_pass(&self, completed: bool) {
        self.record_pass(None, completed);
    }

    fn record_query_operator_spill(&self, operator: &'static str, logical_bytes: u64, runs: u64) {
        self.record_spill(Some(operator), logical_bytes, runs);
    }

    fn record_query_operator_spill_pass(&self, operator: &'static str, completed: bool) {
        self.record_pass(Some(operator), completed);
    }

    fn enter_query_phase(
        &self,
        bytes: NonZeroUsize,
    ) -> Option<Result<Box<dyn hawdb_core::RuntimeMemoryPhase>, RuntimeMemoryError>> {
        Some(
            ElasticMemoryPhase::enter(self.0.clone(), bytes.get() as u64)
                .map(|phase| Box::new(phase) as Box<dyn hawdb_core::RuntimeMemoryPhase>)
                .map_err(|error| match error {
                    ElasticMemoryError::Closed => RuntimeMemoryError::Closed,
                    ElasticMemoryError::Governor(error) => RuntimeMemoryError::AdmissionDenied {
                        requested_bytes: error.requested,
                        available_bytes: error.available,
                        retryable: error.retryable,
                    },
                    _ => {
                        let local = lock(&self.0.state);
                        let floor = (self.0.policy.floor + local.phase_floor_bytes).max(local.used);
                        let available = (self.0.policy.hard - floor).min(
                            local
                                .granted
                                .saturating_sub(floor)
                                .saturating_add(self.0.pool.spare.load(Ordering::Acquire)),
                        );
                        RuntimeMemoryError::AdmissionDenied {
                            requested_bytes: bytes.get() as u64,
                            available_bytes: available,
                            retryable: error == ElasticMemoryError::Capacity,
                        }
                    }
                }),
        )
    }

    fn query_memory_closed_signal(&self) -> Option<Arc<AtomicBool>> {
        Some(self.0.closed.clone())
    }

    fn query_memory_hard_limit(&self) -> Option<u64> {
        Some(self.0.policy.hard)
    }

    fn reserve(
        &self,
        bytes: u64,
        ceiling: u64,
    ) -> Result<Box<dyn RuntimeMemoryPermit>, RuntimeMemoryError> {
        self.0.reserve_runtime(bytes, ceiling)?;
        Ok(Box::new(ElasticMemoryLease {
            query: self.0.clone(),
            bytes,
        }))
    }

    fn pooled_admission(&self) -> Option<u64> {
        if self.0.closed.load(Ordering::Acquire) || self.0.pool.paused.load(Ordering::Acquire) {
            return None;
        }
        Some(self.0.pool.pressure_epoch.load(Ordering::Acquire))
    }
}

impl Query {
    fn host_target(&self, hard_limit: u64) -> u64 {
        self.pool
            .feedback
            .as_ref()
            .map_or(hard_limit, |target| target.target_bytes(hard_limit))
    }
}

impl RuntimeMemoryTarget for Query {
    fn target_bytes(&self, hard_limit: u64) -> u64 {
        // Idle capacity can be borrowed before spilling. This is only a hint;
        // growth still goes through the fair, globally bounded grant decision.
        let hard_limit = self.host_target(hard_limit);
        self.target
            .load(Ordering::Acquire)
            .saturating_add(self.pool.spare.load(Ordering::Acquire))
            .min(self.policy.hard)
            .min(hard_limit)
    }
}

impl RuntimeMemoryPermit for ElasticMemoryLease {
    fn try_grow(&mut self, bytes: u64, ceiling: u64) -> Option<Result<(), RuntimeMemoryError>> {
        Some(self.query.reserve_runtime(bytes, ceiling).map(|()| {
            self.bytes += bytes;
        }))
    }

    fn bytes(&self) -> u64 {
        self.bytes
    }

    fn merge(
        &mut self,
        mut incoming: Box<dyn RuntimeMemoryPermit>,
    ) -> Result<(), Box<dyn RuntimeMemoryPermit>> {
        let Some(other) = incoming
            .as_any_mut()
            .and_then(|value| value.downcast_mut::<Self>())
        else {
            return Err(incoming);
        };
        if !Arc::ptr_eq(&self.query, &other.query) {
            return Err(incoming);
        }
        let Some(bytes) = self.bytes.checked_add(other.bytes) else {
            return Err(incoming);
        };
        self.bytes = bytes;
        other.bytes = 0;
        Ok(())
    }

    fn shrink_to(&mut self, bytes: u64) -> bool {
        if bytes > self.bytes {
            return false;
        }
        self.shrink(self.bytes - bytes);
        true
    }

    fn as_any_mut(&mut self) -> Option<&mut dyn std::any::Any> {
        Some(self)
    }
}

#[derive(Debug)]
struct QueryTarget {
    query: Arc<Query>,
    controller: Arc<dyn RuntimeMemoryController>,
    quantum: NonZeroUsize,
}

impl RuntimeMemoryTarget for QueryTarget {
    fn external_graph_spill_enabled(&self) -> bool {
        self.query.pool.external_graph_spill.load(Ordering::Acquire)
    }

    fn benefit_target_bytes(&self, hard_limit: u64) -> u64 {
        let query = &self.query;
        // Host feedback may invoke user code. Sample it outside the pool lock.
        let ceiling = query.host_target(hard_limit);
        let pool = lock(&query.pool.state);
        if pool.all_demands_fit
            && !pool.paused
            && pool.pending_count == 0
            && pool.active_benefit_count == 0
            && let Some(entry) = pool
                .entries
                .get(query.slot)
                .and_then(Option::as_ref)
                .filter(|entry| entry.id == query.id && entry.phase == Phase::Active)
        {
            let current = u128::from(entry.demand.saturating_sub(entry.policy.floor));
            let projected = u128::from(entry.policy.hard.saturating_sub(entry.policy.floor));
            let extra = query
                .pool
                .limit
                .saturating_sub(pool.sum_retained_granted)
                .saturating_sub(pool.sum_active_floors);
            if pool.sum_active_desired - current + projected <= u128::from(extra) {
                let spare = pool.spare.load(Ordering::Relaxed);
                let attainable = entry
                    .policy
                    .hard
                    .max(entry.policy.floor)
                    .clamp(entry.granted, entry.granted.saturating_add(spare));
                return ceiling.min(attainable);
            }
        }
        let mut attainable = 0;
        let _ = pool.distribute(query.pool.limit, Some(query.id), |entry, target| {
            if entry.id == query.id && entry.phase == Phase::Active {
                // Already granted bytes remain available even above the fair
                // share. A higher target still needs physically free credits.
                let spare = pool.spare.load(Ordering::Acquire);
                attainable = target.clamp(entry.granted, entry.granted.saturating_add(spare));
            }
        });
        ceiling.min(attainable)
    }

    fn memory_benefit_enabled(&self) -> bool {
        self.query.pool.benefits_enabled.load(Ordering::Acquire)
    }

    fn observe_memory_benefit(
        &self,
        benefit: hawdb_core::RuntimeMemoryBenefit,
    ) -> Option<Box<dyn hawdb_core::RuntimeMemoryBenefitGuard>> {
        benefit::observe(self.query.clone(), benefit)
            .ok()
            .map(|guard| Box::new(guard) as Box<dyn hawdb_core::RuntimeMemoryBenefitGuard>)
    }
    fn reclaim_unused(&self) -> u64 {
        self.query.reclaim_unused()
    }

    fn target_bytes(&self, hard_limit: u64) -> u64 {
        self.query.target_bytes(hard_limit)
    }

    fn query_memory_controller(&self) -> Option<(&Arc<dyn RuntimeMemoryController>, NonZeroUsize)> {
        Some((&self.controller, self.quantum))
    }
}
