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
    reclaiming: AtomicBool,
    async_waiters: AtomicUsize,
    benefits_enabled: AtomicBool,
    external_graph_spill: AtomicBool,
}

#[derive(Debug)]
struct PoolState {
    entries: Vec<Option<Entry>>,
    next_id: u64,
    granted: u64,
    paused: bool,
    pressure_epoch: u64,
    grant_changes: u64,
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
    state: Mutex<QueryState>,
    closed: Arc<AtomicBool>,
    requested_at: Instant,
}

#[derive(Debug, Default)]
struct QueryState {
    backing: Option<RuntimeRetainedMemory>,
    granted: u64,
    used: u64,
    peak: u64,
    phase_floor_bytes: u64,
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
                reclaiming: AtomicBool::new(false),
                async_waiters: AtomicUsize::new(0),
                benefits_enabled: AtomicBool::new(false),
                external_graph_spill: AtomicBool::new(false),
                #[cfg(not(all(target_arch = "wasm32", target_os = "unknown")))]
                wake: wake.clone(),
                state: Mutex::new(PoolState {
                    entries,
                    next_id: 0,
                    granted: 0,
                    paused: false,
                    pressure_epoch: 0,
                    grant_changes: 0,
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
            state: Mutex::new(QueryState::default()),
            requested_at: Instant::now(),
            closed: Arc::new(AtomicBool::new(false)),
        });
        let mut state = lock(&self.inner.state);
        let slot = state
            .entries
            .iter()
            .position(Option::is_none)
            .ok_or(ElasticMemoryError::Capacity)?;
        let id = state
            .next_id
            .checked_add(1)
            .ok_or(ElasticMemoryError::IdentityExhausted)?;
        let identity = Arc::get_mut(&mut query).expect("unpublished query owner is unique");
        identity.slot = slot;
        identity.id = id;
        state.next_id = id;
        state.entries[slot] = Some(Entry {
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
        });
        state.retarget(self.inner.limit);
        Ok(ElasticMemoryRequest { query: Some(query) })
    }

    /// Pausing blocks admission and growth, not valid existing allocations.
    /// Recovery hysteresis and process sample freshness belong to the caller.
    pub fn set_growth_paused(&self, paused: bool) {
        let mut state = lock(&self.inner.state);
        if state.paused != paused {
            state.pressure_epoch = state.pressure_epoch.saturating_add(1);
            state.paused = paused;
        }
        state.retarget(self.inner.limit);
        drop(state);
        if !paused {
            self.inner.notify_selected_async();
        }
    }

    pub fn snapshot(&self) -> ElasticMemoryPoolSnapshot {
        let state = lock(&self.inner.state);
        let count = |phase| {
            state
                .entries
                .iter()
                .flatten()
                .filter(|e| e.phase == phase)
                .count()
        };
        ElasticMemoryPoolSnapshot {
            limit_bytes: self.inner.limit,
            granted_bytes: state.granted,
            active_queries: count(Phase::Active),
            pending_queries: count(Phase::Pending),
            retained_owners: count(Phase::Retained),
            growth_paused: state.paused,
            pressure_epoch: state.pressure_epoch,
            grant_changes: state.grant_changes,
        }
    }
}

impl Pool {
    fn reclaim(&self, requester: usize, bytes: u64) -> Option<u64> {
        if self.reclaiming.swap(true, Ordering::AcqRel) {
            return None;
        }
        struct Reset<'a>(&'a AtomicBool);
        impl Drop for Reset<'_> {
            fn drop(&mut self) {
                self.0.store(false, Ordering::Release);
            }
        }
        let _reset = Reset(&self.reclaiming);
        let slots = {
            let pool = lock(&self.state);
            if pool.paused
                || pool
                    .entries
                    .get(requester)
                    .and_then(Option::as_ref)
                    .is_some_and(|entry| {
                        entry.phase == Phase::Pending
                            && (pool.oldest_pending() != Some(entry.id)
                                || pool.entries.iter().flatten().fold(
                                    entry.policy.floor,
                                    |total, owner| {
                                        total.saturating_add(match owner.phase {
                                            Phase::Active => owner.policy.floor,
                                            Phase::Retained => owner.granted,
                                            Phase::Pending => 0,
                                        })
                                    },
                                ) > self.limit)
                    })
            {
                return None;
            }
            pool.entries.len()
        };
        let mut donated: Option<u64> = None;
        let mut remaining = bytes;
        for slot in 0..slots {
            if remaining == 0 {
                break;
            }
            if slot == requester {
                continue;
            }
            let donor = {
                let pool = lock(&self.state);
                pool.entries[slot].as_ref().and_then(|entry| {
                    if entry.phase != Phase::Active {
                        return None;
                    }
                    let callback = entry.reclaimer.as_ref()?.upgrade()?;
                    Some((callback, entry.id, entry.granted, pool.granted))
                })
            };
            if let Some((donor, id, grant, before)) = donor {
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
        }
        donated
    }
}

impl Pool {
    fn notify_selected_async(&self) {
        if self.async_waiters.load(Ordering::Acquire) == 0 {
            return;
        }
        let signal = {
            let state = lock(&self.state);
            if state.paused {
                return;
            }
            state.selected_pending(self.limit).and_then(|id| {
                state
                    .entries
                    .iter()
                    .flatten()
                    .find(|entry| entry.id == id)
                    .and_then(|entry| entry.async_signal.clone())
            })
        };
        if let Some(signal) = signal {
            signal.notify();
        }
    }
}

impl PoolState {
    fn entry_mut(&mut self, slot: usize, id: u64) -> Result<&mut Entry, ElasticMemoryError> {
        self.entries
            .get_mut(slot)
            .and_then(Option::as_mut)
            .filter(|e| e.id == id)
            .ok_or(ElasticMemoryError::Closed)
    }

    fn oldest_pending(&self) -> Option<u64> {
        self.entries
            .iter()
            .flatten()
            .filter(|e| e.phase == Phase::Pending)
            .map(|e| e.id)
            .min()
    }

    /// At most four successful small admissions may bypass a blocked head.
    /// After that, returned capacity is protected until it fits or leaves.
    fn selected_pending(&self, limit: u64) -> Option<u64> {
        let head = self.oldest_pending()?;
        let first = self
            .entries
            .iter()
            .flatten()
            .find(|entry| entry.id == head)?;
        let available = limit - self.granted;
        if first.policy.floor <= available {
            return Some(head);
        }
        if first.bypasses >= 4 {
            return None;
        }
        self.entries
            .iter()
            .flatten()
            .filter(|entry| entry.phase == Phase::Pending && entry.policy.floor <= available)
            .map(|entry| entry.id)
            .min()
    }

    /// Equal max-min targets above progress floors, capped by declared demand.
    /// No allocation or callbacks: bounded by owner count and 64 search steps.
    fn retarget(&self, limit: u64) {
        self.distribute(limit, None, |entry, target| {
            entry.target.store(target, Ordering::Release);
        });
    }

    // Projecting one owner's maximum demand gives the fair ceiling for its
    // next draw. A projection must never publish targets, spare or wakeups.
    fn distribute(&self, limit: u64, projected: Option<u64>, mut visit: impl FnMut(&Entry, u64)) {
        let entries = || self.entries.iter().flatten();
        // Use one freshness decision for the fit check and every water level.
        let active_benefits = benefit::active_policy(self);
        let demand_for = |entry: &Entry| {
            if projected == Some(entry.id) {
                entry.policy.hard
            } else {
                entry.effective_demand(active_benefits)
            }
        };
        let desired = |e: &Entry| demand_for(e).saturating_sub(e.policy.floor);
        let mut retained = 0;
        let mut floors = 0;
        let mut demand = Some(0u64);
        let mut oldest: Option<&Entry> = None;
        for entry in entries() {
            match entry.phase {
                Phase::Retained => retained += entry.granted,
                Phase::Active => {
                    floors += entry.policy.floor;
                    demand = demand.and_then(|sum| sum.checked_add(desired(entry)));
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
            if oldest.is_some() {
                self.wake.notify_all();
            }
            self.spare.store(
                if self.paused {
                    0
                } else {
                    limit
                        .saturating_sub(self.granted)
                        .saturating_sub(pending_floor)
                },
                Ordering::Release,
            );
        }
        let extra = if self.paused {
            0
        } else {
            available - pending_floor
        };
        // With enough capacity, weights cannot alter any owner's target.
        // Skip the water-level search when all effective demands fit.
        if demand.is_some_and(|demand| demand <= extra) {
            for entry in entries() {
                let target = match entry.phase {
                    Phase::Active => demand_for(entry).max(entry.policy.floor),
                    Phase::Pending => entry.policy.floor,
                    Phase::Retained => entry.granted,
                };
                visit(entry, target);
            }
            return;
        }
        let weight_divisor = if active_benefits.is_some() {
            entries()
                .filter(|entry| entry.phase == Phase::Active)
                .map(|entry| benefit::weight(entry, active_benefits))
                .fold(0, |mut a, mut b| {
                    while b != 0 {
                        (a, b) = (b, a % b);
                    }
                    a
                })
                .max(1)
        } else {
            1
        };
        let weight = |entry: &Entry| benefit::weight(entry, active_benefits) / weight_divisor;
        let desired_at =
            |entry: &Entry, water: u64| water.saturating_mul(weight(entry)).min(desired(entry));
        let fits = |water: u64| {
            let mut remaining = extra;
            for e in entries().filter(|e| e.phase == Phase::Active) {
                let wanted = desired_at(e, water);
                if wanted > remaining {
                    return false;
                }
                remaining -= wanted;
            }
            true
        };
        let maximum_demand = entries()
            .filter(|e| e.phase == Phase::Active)
            .map(desired)
            .max()
            .unwrap_or(0);
        let mut high = extra.min(maximum_demand);
        // Uncontended growth is the common in-memory path. No water-level
        // search is needed when every demand fits; keep the same targets.
        let mut low = if fits(high) { high } else { 0 };
        while low < high {
            let mid = low + (high - low).div_ceil(2);
            if fits(mid) {
                low = mid;
            } else {
                high = mid - 1;
            }
        }
        let assigned = entries()
            .filter(|e| e.phase == Phase::Active)
            .map(|e| desired_at(e, low))
            .sum::<u64>();
        let mut remainder = extra - assigned;
        for e in entries() {
            let target = match e.phase {
                Phase::Pending => e.policy.floor,
                Phase::Retained => e.granted,
                Phase::Active => {
                    let desired = desired(e);
                    let mut part = desired_at(e, low);
                    if part < desired && remainder > 0 {
                        let increment = weight(e).min(desired - part).min(remainder);
                        part += increment;
                        remainder -= increment;
                    }
                    e.policy.floor + part
                }
            };
            visit(e, target);
        }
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
        pool.retarget(query.pool.limit);
        drop(pool);
        drop(local);
        query.pool.notify_selected_async();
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
        pool.retarget(query.pool.limit);
        drop(pool);
        let grant = match query.back_grant(&mut local, grant, floor) {
            Ok(grant) => grant,
            Err(error) => {
                let mut pool = lock(&query.pool.state);
                pool.change_grant(query.slot, query.id, 0)?;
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
        local.diagnostics.initial_grant_bytes = grant;
        local.diagnostics.peak_grant_bytes = grant;
        local.diagnostics.queue_duration = query.requested_at.elapsed();
        pool.retarget(query.pool.limit);
        drop(pool);
        drop(local);
        drop(signal);
        query.pool.notify_selected_async();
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
                let removed = pool.entries[query.slot].take().unwrap();
                if removed.async_signal.is_some() {
                    query.pool.async_waiters.fetch_sub(1, Ordering::Release);
                }
                pool.retarget(query.pool.limit);
                drop(pool);
                drop(local);
                drop(removed);
                query.pool.notify_selected_async();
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
        entry.reclaimer = Some(reclaimer);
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
        if !local.closed {
            let mut pool = lock(&self.inner.pool.state);
            if let Ok(entry) = pool.entry_mut(self.inner.slot, self.inner.id) {
                entry.reset_demand(local.used.max(floor));
            }
            pool.retarget(self.inner.pool.limit);
        }
        let refund = self.inner.reclaim_to(&mut local, floor);
        drop(local);
        self.inner.finish_refund(refund)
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
        {
            let mut pool = lock(&self.inner.pool.state);
            if let Ok(entry) = pool.entry_mut(self.inner.slot, self.inner.id) {
                entry.reset_demand(local.used.max(entry.policy.floor));
            }
            pool.retarget(self.inner.pool.limit);
        }
        let refund = self.inner.reclaim(&mut local);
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
        // Pressure sampling belongs at an explicit safe point, not every lease
        // release. Preserve the admitted floor even when feedback asks for less.
        let target = self.target.load(Ordering::Acquire);
        let target = self.pool.feedback.as_ref().map_or(target, |feedback| {
            target.min(feedback.target_bytes(self.policy.hard))
        });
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
                {
                    let mut pool = lock(&self.pool.state);
                    pool.change_grant(self.slot, self.id, minimum)?;
                    pool.retarget(self.pool.limit);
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
        self.reserve(bytes).map_err(|error| match error {
            ElasticMemoryError::Closed => RuntimeMemoryError::Closed,
            ElasticMemoryError::Governor(error) => RuntimeMemoryError::AdmissionDenied {
                requested_bytes: error.requested,
                available_bytes: error.available,
                retryable: error.retryable,
            },
            _ => {
                let local = lock(&self.state);
                let pool = lock(&self.pool.state);
                let available = if pool.paused {
                    0
                } else {
                    (self.policy.hard - local.used)
                        .min(local.granted - local.used + self.pool.limit - pool.granted)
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
        let result = self.reserve_once(bytes).inspect_err(|error| {
            self.record_refusal(*error, false);
        });
        if (matches!(result, Err(ElasticMemoryError::Capacity))
            || matches!(result, Err(ElasticMemoryError::Governor(error)) if error.retryable))
            && self.reclaim_donors(bytes)
        {
            let retried = self.reserve_once(bytes).inspect_err(|error| {
                self.record_refusal(*error, false);
            });
            if retried.is_ok() {
                self.record_recovered_retry();
            }
            return retried;
        }
        result
    }

    fn reserve_once(&self, bytes: u64) -> Result<(), ElasticMemoryError> {
        let mut local = lock(&self.state);
        if local.closed {
            return Err(ElasticMemoryError::Closed);
        }
        let next = local
            .used
            .checked_add(bytes)
            .filter(|n| *n <= self.policy.hard)
            .ok_or(ElasticMemoryError::HardLimit)?;
        if next > local.granted {
            let mut pool = lock(&self.pool.state);
            if pool.paused {
                local.diagnostics.growth_refusals =
                    local.diagnostics.growth_refusals.saturating_add(1);
                return Err(ElasticMemoryError::Capacity);
            }
            let desired =
                next.saturating_add(self.pool.quantum - 1) / self.pool.quantum * self.pool.quantum;
            let desired = desired.max(next).min(self.policy.hard);
            let entry = pool.entry_mut(self.slot, self.id)?;
            entry.demand = entry.demand.max(desired);
            pool.retarget(self.pool.limit);
            let target = self.target.load(Ordering::Acquire);
            let available = self.pool.limit - pool.granted;
            let grant = desired
                .min(local.granted.saturating_add(available))
                .min(target);
            if grant < next {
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
                    let mut pool = lock(&self.pool.state);
                    local.diagnostics.growth_refusals =
                        local.diagnostics.growth_refusals.saturating_add(1);
                    pool.change_grant(self.slot, self.id, local.granted)?;
                    pool.retarget(self.pool.limit);
                    return Err(error);
                }
            };
            local.diagnostics.peak_grant_bytes =
                local.diagnostics.peak_grant_bytes.max(local.granted);
        }
        local.used = next;
        local.peak = local.peak.max(next);
        Ok(())
    }

    fn reclaim(&self, local: &mut QueryState) -> (u64, Option<RuntimeRetainedMemory>) {
        self.reclaim_to(local, self.target.load(Ordering::Acquire))
    }

    fn reclaim_to(
        &self,
        local: &mut QueryState,
        target: u64,
    ) -> (u64, Option<RuntimeRetainedMemory>) {
        let target = if local.closed { 0 } else { target };
        let next = local.granted.min(local.used.max(target));
        if next == local.granted {
            return (0, None);
        }
        let mut pool = lock(&self.pool.state);
        // A stale target may surrender extra unused capacity; it cannot revoke
        // a live allocation or change an entry after slot reuse.
        if pool.change_grant(self.slot, self.id, next).is_err() {
            return (0, None);
        }
        let released = local.granted - next;
        local.diagnostics.released_grant_bytes = local
            .diagnostics
            .released_grant_bytes
            .saturating_add(released);
        local.granted = next;
        if local.closed && next == 0 {
            pool.entries[self.slot] = None;
        }
        pool.retarget(self.pool.limit);
        drop(pool);
        let refund = if next == 0 {
            local.backing.take()
        } else {
            local
                .backing
                .as_mut()
                .map(|backing| backing.split_refund(released))
        };
        (released, refund)
    }

    fn finish_refund(&self, (released, refund): (u64, Option<RuntimeRetainedMemory>)) -> u64 {
        // The selected waiter needs both domain and governor capacity back.
        drop(refund);
        if released > 0 {
            self.pool.notify_selected_async();
        }
        released
    }

    fn release(&self, bytes: u64) {
        if bytes == 0 {
            return;
        }
        let mut local = lock(&self.state);
        local.used -= bytes;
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
        {
            let mut pool = lock(&self.inner.pool.state);
            if let Ok(entry) = pool.entry_mut(self.inner.slot, self.inner.id) {
                entry.phase = Phase::Retained;
                entry.policy.floor = 0;
            }
            pool.retarget(self.inner.pool.limit);
        }
        let refund = self.inner.reclaim(&mut local);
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
        (!self.0.closed.load(Ordering::Acquire)).then_some(0)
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
        let mut attainable = 0;
        pool.distribute(query.pool.limit, Some(query.id), |entry, target| {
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
