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

//! Query-owned hierarchical memory accounting.

use hawdb_core::{
    HawDBError, ResourceBudgetError, ResourceBudgetKind, ResourceBudgetScope, Result,
};
use std::num::NonZeroUsize;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, Weak};

/// Optional query-scoped cache registered with a [`QueryMemoryLedger`] so
/// mandatory reservations (`reserve`, `grow`) can reclaim cached memory
/// incrementally before refusing with `ResourceBudgetExceeded`.
///
/// Implementations must release any dropped `QueryMemoryLease`s *outside*
/// their own internal mutexes to keep lock ordering acyclic, and must never
/// invoke mandatory `reserve` / `grow` recursively inside `reclaim`.
pub trait QueryMemoryReclaimer: Send + Sync {
    /// Releases up to (or at least) `needed_bytes` of cached query memory and
    /// returns the number of bytes reclaimed.
    fn reclaim(&self, needed_bytes: usize) -> usize;
}

/// Unregisters a [`QueryMemoryReclaimer`] from its [`QueryMemoryLedger`] when
/// dropped.
pub struct QueryMemoryReclaimerGuard {
    ledger: Arc<QueryMemoryLedgerInner>,
    id: u64,
}

impl std::fmt::Debug for QueryMemoryReclaimerGuard {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("QueryMemoryReclaimerGuard")
            .field("id", &self.id)
            .finish()
    }
}

impl Drop for QueryMemoryReclaimerGuard {
    fn drop(&mut self) {
        let mut reclaimers = lock_recover(&self.ledger.reclaimers);
        reclaimers.retain(|(id, _)| *id != self.id);
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum QueryMemoryClass {
    PipelineBatch,
    BlockingState,
    ExternalRead,
    SpillStaging,
    MorselOutput,
    ResultMaterialization,
}

impl QueryMemoryClass {
    /// Every class in declaration (and therefore `Ord`) order.
    const ALL: [Self; 6] = [
        Self::PipelineBatch,
        Self::BlockingState,
        Self::ExternalRead,
        Self::SpillStaging,
        Self::MorselOutput,
        Self::ResultMaterialization,
    ];

    const fn index(self) -> usize {
        self as usize
    }

    pub const fn as_str(self) -> &'static str {
        match self {
            Self::PipelineBatch => "pipeline_batch",
            Self::BlockingState => "blocking_state",
            Self::ExternalRead => "external_read",
            Self::SpillStaging => "spill_staging",
            Self::MorselOutput => "morsel_output",
            Self::ResultMaterialization => "result_materialization",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct QueryMemoryClassSnapshot {
    pub class: QueryMemoryClass,
    pub used_bytes: usize,
    pub peak_bytes: usize,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct QueryMemoryLedgerSnapshot {
    pub budget_bytes: usize,
    pub used_bytes: usize,
    pub peak_bytes: usize,
    pub account_count: usize,
    pub classes: Vec<QueryMemoryClassSnapshot>,
}

#[derive(Debug, Clone)]
pub struct QueryMemoryLedger {
    inner: Arc<QueryMemoryLedgerInner>,
    file_descriptors: Option<hawdb_storage_contracts::spill_io::SpillIoContext>,
}

struct QueryMemoryLedgerInner {
    budget_bytes: usize,
    budget_option: &'static str,
    elastic_quantum: usize,
    elastic_closed: Option<Arc<std::sync::atomic::AtomicBool>>,
    reclaiming_local: std::sync::atomic::AtomicUsize,
    state: Mutex<QueryMemoryLedgerState>,
    next_reclaimer_id: AtomicU64,
    reclaimers: Mutex<Vec<(u64, Weak<dyn QueryMemoryReclaimer>)>>,
}

impl std::fmt::Debug for QueryMemoryLedgerInner {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("QueryMemoryLedgerInner")
            .field("budget_bytes", &self.budget_bytes)
            .field("budget_option", &self.budget_option)
            .field("state", &self.state)
            .finish()
    }
}

/// Operators register their accounts while the plan is set up. Reserving room
/// for a typical plan when the query starts keeps that registration from
/// reallocating the table under the ledger lock.
const INITIAL_ACCOUNT_CAPACITY: usize = 16;

/// Adaptive ledger credit refills scale up to 64 KiB as an exact multiple of
/// `quantum` once `quantum >= 1024`, query budget is at least 512 KiB, and the
/// query grows repeatedly without shrinking, avoiding per-4-KiB query-lock
/// traffic on medium/large queries while keeping narrow contended budgets
/// strictly 1-quantum fine-grained.
const MIN_ADAPTIVE_LEDGER_QUANTUM: usize = 1024;
const MIN_ADAPTIVE_LEDGER_BUDGET_BYTES: usize = 512 * 1024;
const MAX_ADAPTIVE_LEDGER_STEP_BYTES: usize = 64 * 1024;

#[derive(Debug)]
struct ElasticLedgerAdmission {
    controller: Arc<dyn hawdb_core::RuntimeMemoryController>,
    quantum: usize,
    refill_streak: u8,
    last_step: usize,
    closed: Option<Arc<std::sync::atomic::AtomicBool>>,
    admitted: Option<Box<dyn hawdb_core::RuntimeMemoryPermit>>,
    admitted_bytes: usize,
    in_flight_bytes: usize,
}

impl ElasticLedgerAdmission {
    fn sync_admitted_bytes(&mut self) {
        self.admitted_bytes = self
            .admitted
            .as_ref()
            .map_or(0, |lease| lease.bytes() as usize)
            .saturating_add(self.in_flight_bytes);
    }

    fn merge_permit(&mut self, permit: Box<dyn hawdb_core::RuntimeMemoryPermit>) -> Result<()> {
        if let Some(existing) = &mut self.admitted {
            existing.merge(permit).map_err(|_| {
                HawDBError::Execution(
                    "query memory controller does not support compatible credit merging".into(),
                )
            })?;
        } else {
            self.admitted = Some(permit);
        }
        self.sync_admitted_bytes();
        Ok(())
    }
}

// Accounts are never deregistered, so an account id is its dense index.
// Classes are a closed enum indexed by discriminant; a class appears in
// snapshots once it has been charged, exactly as an ordered map would show it.
// Every charge and release is per-row hot path work under one lock (#1615).
#[derive(Debug, Default)]
struct QueryMemoryLedgerState {
    used_bytes: usize,
    peak_bytes: usize,
    elastic: Option<Box<ElasticLedgerAdmission>>,
    accounts: Vec<QueryMemoryAccountState>,
    classes: [Option<QueryMemoryClassState>; QueryMemoryClass::ALL.len()],
}

fn elastic_admission_error(
    error: hawdb_core::RuntimeMemoryError,
    requested: usize,
    used: usize,
) -> HawDBError {
    match error {
        hawdb_core::RuntimeMemoryError::Stopped(reason) => {
            return HawDBError::RuntimeTaskStopped(reason)
        }
        hawdb_core::RuntimeMemoryError::Closed => {
            return HawDBError::Execution("elastic query memory owner is closed".into())
        }
        _ => {}
    }
    HawDBError::from(ResourceBudgetError {
        scope: ResourceBudgetScope::SharedPool,
        resource: ResourceBudgetKind::MemoryBytes,
        owner: "elastic query memory".into(),
        memory_class: None,
        requested: requested as u64,
        used: used as u64,
        budget: (used as u64).saturating_add(match error {
            hawdb_core::RuntimeMemoryError::AdmissionDenied {
                available_bytes, ..
            }
            | hawdb_core::RuntimeMemoryError::ReservationExceeded {
                available_bytes, ..
            } => available_bytes,
            _ => 0,
        }),
        budget_option: "ElasticMemoryPool.available_query_capacity",
        message: error.to_string(),
        retryable: matches!(
            error,
            hawdb_core::RuntimeMemoryError::AdmissionDenied {
                retryable: true,
                ..
            }
        ),
    })
}

impl QueryMemoryLedgerState {
    fn account(&self, account_id: u64) -> Option<&QueryMemoryAccountState> {
        usize::try_from(account_id)
            .ok()
            .and_then(|index| self.accounts.get(index))
    }

    fn account_mut(&mut self, account_id: u64) -> Option<&mut QueryMemoryAccountState> {
        usize::try_from(account_id)
            .ok()
            .and_then(|index| self.accounts.get_mut(index))
    }

    fn registered_account(&self, account_id: u64) -> &QueryMemoryAccountState {
        self.account(account_id)
            .expect("query memory account handles always name a registered account")
    }

    fn class_mut(&mut self, class: QueryMemoryClass) -> &mut QueryMemoryClassState {
        self.classes[class.index()].get_or_insert_with(QueryMemoryClassState::default)
    }

    #[cfg(test)]
    fn charged_classes(&self) -> impl Iterator<Item = (QueryMemoryClass, &QueryMemoryClassState)> {
        QueryMemoryClass::ALL
            .into_iter()
            .zip(&self.classes)
            .filter_map(|(class, state)| state.as_ref().map(|state| (class, state)))
    }
}

#[derive(Debug)]
struct QueryMemoryAccountState {
    class: QueryMemoryClass,
    owner: Arc<str>,
    budget_bytes: usize,
    budget_option: &'static str,
    used_bytes: usize,
    peak_bytes: usize,
}

#[derive(Debug, Default)]
struct QueryMemoryClassState {
    used_bytes: usize,
    peak_bytes: usize,
}

impl QueryMemoryAccountState {
    fn budget_error(
        &self,
        scope: ResourceBudgetScope,
        requested: usize,
        used: usize,
        budget: usize,
        budget_option: &'static str,
        message: String,
    ) -> HawDBError {
        HawDBError::from(ResourceBudgetError {
            resource: ResourceBudgetKind::MemoryBytes,
            scope,
            owner: self.owner.to_string(),
            memory_class: Some(self.class.as_str()),
            requested: requested as u64,
            used: used as u64,
            budget: budget as u64,
            budget_option,
            message,
            retryable: false,
        })
    }

    fn account_budget_error(&self, requested: usize, message: String) -> HawDBError {
        self.budget_error(
            ResourceBudgetScope::Account,
            requested,
            self.used_bytes,
            self.budget_bytes,
            self.budget_option,
            message,
        )
    }
}

impl QueryMemoryLedger {
    pub(crate) fn spill_observer(&self) -> Option<Arc<dyn hawdb_core::RuntimeMemoryController>> {
        if self.inner.elastic_quantum == 0 {
            return None;
        }
        lock_recover(&self.inner.state)
            .elastic
            .as_ref()
            .map(|elastic| elastic.controller.clone())
    }

    pub(crate) fn elastic_batch_policy(
        &self,
    ) -> Option<(usize, Arc<std::sync::atomic::AtomicBool>)> {
        self.inner
            .elastic_closed
            .as_ref()
            .map(|closed| (self.inner.elastic_quantum, closed.clone()))
    }

    /// Creates a query root with the effective host or runtime-granted limit.
    #[doc(hidden)]
    pub fn for_query(
        memory: &crate::ExecutionMemoryConfig,
        task_context: Option<&hawdb_core::RuntimeTaskContext>,
    ) -> Result<Self> {
        let mut ledger = Self::new_with_budget_option(
            crate::memory::enforced_query_memory_budget(memory, task_context)?,
            if task_context
                .and_then(hawdb_core::RuntimeTaskContext::memory_reservation)
                .is_some()
            {
                "RuntimeTaskContext.memory_reservation.memory_bytes"
            } else if task_context
                .and_then(hawdb_core::RuntimeTaskContext::query_memory_controller)
                .and_then(|(controller, _)| controller.query_memory_hard_limit())
                .is_some_and(|hard| hard < memory.query_memory_bytes.get() as u64)
            {
                "ElasticMemoryPolicy.hard_limit"
            } else {
                "ExecutionMemoryConfig.query_memory_bytes"
            },
        );
        if let Some((controller, quantum)) =
            task_context.and_then(hawdb_core::RuntimeTaskContext::query_memory_controller)
        {
            if task_context.is_some_and(|task| {
                task.memory_controller()
                    .is_some_and(|other| !Arc::ptr_eq(other, controller))
                    || task.memory_reservation().is_some()
            }) {
                return Err(HawDBError::Execution(
                    "elastic query memory cannot replace a governor admission".into(),
                ));
            }
            let inner = Arc::get_mut(&mut ledger.inner).expect("new ledger is unique");
            inner.elastic_quantum = quantum.get();
            inner.elastic_closed = controller.query_memory_closed_signal();
            inner
                .state
                .get_mut()
                .expect("new ledger is not poisoned")
                .elastic = Some(Box::new(ElasticLedgerAdmission {
                controller: controller.clone(),
                quantum: quantum.get(),
                refill_streak: 0,
                last_step: quantum.get(),
                closed: inner.elastic_closed.clone(),
                admitted: None,
                admitted_bytes: 0,
                in_flight_bytes: 0,
            }));
        }
        Ok(ledger)
    }

    pub(crate) fn budget_bytes(&self) -> NonZeroUsize {
        NonZeroUsize::new(self.inner.budget_bytes).unwrap()
    }

    pub(crate) fn source_account(
        &self,
        owner: &'static str,
        source_budget: NonZeroUsize,
        retained_budget: NonZeroUsize,
    ) -> QueryMemoryAccount {
        self.source_account_retaining(
            owner,
            source_budget,
            self.account(QueryMemoryClass::BlockingState, owner, retained_budget),
        )
    }

    pub(crate) fn source_account_retaining(
        &self,
        owner: &'static str,
        source_budget: NonZeroUsize,
        retained: QueryMemoryAccount,
    ) -> QueryMemoryAccount {
        self.account(QueryMemoryClass::ExternalRead, owner, source_budget)
            .with_retained_state(retained)
    }

    pub fn new(budget_bytes: NonZeroUsize) -> Self {
        Self::new_with_budget_option(budget_bytes, "QueryMemoryLedger::new(budget_bytes)")
    }

    /// Names the configuration option or runtime grant supplying this limit.
    pub fn new_with_budget_option(budget_bytes: NonZeroUsize, budget_option: &'static str) -> Self {
        Self {
            inner: Arc::new(QueryMemoryLedgerInner {
                budget_bytes: budget_bytes.get(),
                budget_option,
                elastic_quantum: 0,
                elastic_closed: None,
                reclaiming_local: std::sync::atomic::AtomicUsize::new(0),
                state: Mutex::new(QueryMemoryLedgerState {
                    accounts: Vec::with_capacity(INITIAL_ACCOUNT_CAPACITY),
                    ..QueryMemoryLedgerState::default()
                }),
                next_reclaimer_id: AtomicU64::new(1),
                reclaimers: Mutex::new(Vec::new()),
            }),
            file_descriptors: None,
        }
    }

    /// Registers an optional cache reclaimer that mandatory reservations will
    /// ask to evict incrementally before returning `ResourceBudgetExceeded`.
    pub fn register_reclaimer(
        &self,
        reclaimer: Weak<dyn QueryMemoryReclaimer>,
    ) -> QueryMemoryReclaimerGuard {
        self.inner.register_reclaimer(reclaimer)
    }

    /// Bind query IO to its store while retaining the existing memory ledger.
    #[doc(hidden)]
    pub fn with_file_descriptors(
        mut self,
        context: Option<hawdb_storage_contracts::spill_io::SpillIoContext>,
    ) -> Self {
        self.file_descriptors = context.or(self.file_descriptors);
        self
    }

    pub(crate) fn file_descriptor_context(
        &self,
    ) -> Option<&hawdb_storage_contracts::spill_io::SpillIoContext> {
        self.file_descriptors.as_ref()
    }

    pub fn account(
        &self,
        class: QueryMemoryClass,
        owner: impl Into<Arc<str>>,
        budget_bytes: NonZeroUsize,
    ) -> QueryMemoryAccount {
        self.account_with_budget_option(
            class,
            owner,
            budget_bytes,
            "QueryMemoryLedger::account(budget_bytes)",
        )
    }

    /// Creates an account with an explicit origin for its effective byte limit.
    pub fn account_with_budget_option(
        &self,
        class: QueryMemoryClass,
        owner: impl Into<Arc<str>>,
        budget_bytes: NonZeroUsize,
        budget_option: &'static str,
    ) -> QueryMemoryAccount {
        // Caller code must run before locking: conversion can panic or re-enter the ledger.
        let owner = owner.into();
        let mut state = lock_recover(&self.inner.state);
        let account_id = state.accounts.len() as u64;
        state.accounts.push(QueryMemoryAccountState {
            class,
            owner,
            budget_bytes: budget_bytes.get(),
            budget_option,
            used_bytes: 0,
            peak_bytes: 0,
        });
        QueryMemoryAccount {
            ledger: self.clone(),
            account_id,
            backing: None,
            retained_state: None,
        }
    }

    /// Returns speculative adaptive elastic credit above one quantum when
    /// transitioning from active execution to retained-result ownership.
    pub fn trim_elastic_to_quantum(&self) {
        let mut state = lock_recover(&self.inner.state);
        self.inner.trim_elastic_with_hysteresis(&mut state, false);
    }

    pub fn snapshot(&self) -> QueryMemoryLedgerSnapshot {
        let state = lock_recover(&self.inner.state);
        QueryMemoryLedgerSnapshot {
            budget_bytes: self.inner.budget_bytes,
            used_bytes: state.used_bytes,
            peak_bytes: state.peak_bytes,
            account_count: state.accounts.len(),
            classes: QueryMemoryClass::ALL
                .into_iter()
                .zip(&state.classes)
                .filter_map(|(class, state)| {
                    state.as_ref().map(|state| QueryMemoryClassSnapshot {
                        class,
                        used_bytes: state.used_bytes,
                        peak_bytes: state.peak_bytes,
                    })
                })
                .collect(),
        }
    }

    /// Test observation of the actual owner, rather than unrelated root charges.
    #[cfg(test)]
    pub(crate) fn test_owner_used_bytes(&self, class: QueryMemoryClass, owner: &str) -> usize {
        lock_recover(&self.inner.state)
            .accounts
            .iter()
            .filter(|account| account.class == class && account.owner.as_ref() == owner)
            .map(|account| account.used_bytes)
            .sum()
    }
}

impl QueryMemoryLedgerInner {
    fn register_reclaimer(
        self: &Arc<Self>,
        reclaimer: Weak<dyn QueryMemoryReclaimer>,
    ) -> QueryMemoryReclaimerGuard {
        let id = self.next_reclaimer_id.fetch_add(1, Ordering::Relaxed);
        let mut reclaimers = lock_recover(&self.reclaimers);
        reclaimers.retain(|(_, existing)| existing.strong_count() > 0);
        reclaimers.push((id, reclaimer));
        QueryMemoryReclaimerGuard {
            ledger: Arc::clone(self),
            id,
        }
    }

    fn reclaim(&self, needed_bytes: usize) -> usize {
        if needed_bytes == 0 {
            return 0;
        }
        let live: Vec<Arc<dyn QueryMemoryReclaimer>> = {
            let mut reclaimers = lock_recover(&self.reclaimers);
            let mut active = Vec::with_capacity(reclaimers.len());
            reclaimers.retain(|(_, weak)| {
                if let Some(strong) = weak.upgrade() {
                    active.push(strong);
                    true
                } else {
                    false
                }
            });
            active
        };
        let mut reclaimed = 0usize;
        struct LocalReclaimGuard<'a>(&'a std::sync::atomic::AtomicUsize);
        impl Drop for LocalReclaimGuard<'_> {
            fn drop(&mut self) {
                self.0.fetch_sub(1, std::sync::atomic::Ordering::Release);
            }
        }
        self.reclaiming_local
            .fetch_add(1, std::sync::atomic::Ordering::AcqRel);
        let _reclaiming = LocalReclaimGuard(&self.reclaiming_local);
        for reclaimer in live {
            if reclaimed >= needed_bytes {
                break;
            }
            let remaining = needed_bytes.saturating_sub(reclaimed);
            reclaimed = reclaimed.saturating_add(reclaimer.reclaim(remaining));
        }
        reclaimed
    }

    #[inline]
    fn elastic_needs_refill(&self, state: &QueryMemoryLedgerState, next: usize) -> Result<bool> {
        if next > state.used_bytes
            && self
                .elastic_closed
                .as_ref()
                .is_some_and(|closed| closed.load(std::sync::atomic::Ordering::Acquire))
        {
            return Err(HawDBError::Execution(
                "elastic query memory owner is closed".into(),
            ));
        }
        let Some(elastic) = &state.elastic else {
            return Ok(false);
        };
        if next > state.used_bytes
            && elastic.closed.is_none()
            && elastic.controller.pooled_admission().is_none()
        {
            return Err(HawDBError::Execution(
                "elastic query memory owner is closed".into(),
            ));
        }
        Ok(next > elastic.admitted_bytes)
    }

    /// Refills elastic credit outside `self.state` so external donor callbacks
    /// never execute while the query memory ledger lock is held. Returns the
    /// re-acquired ledger lock so callers can retry without an extra lock cycle.
    #[cold]
    fn refill_elastic_unlocked<'a>(
        &'a self,
        mut state: std::sync::MutexGuard<'a, QueryMemoryLedgerState>,
        next: usize,
    ) -> Result<std::sync::MutexGuard<'a, QueryMemoryLedgerState>> {
        let (controller, quantum, refill_streak, held, taken, taken_bytes) = {
            let elastic = state
                .elastic
                .as_mut()
                .expect("elastic refill requires a controller");
            if next <= elastic.admitted_bytes {
                return Ok(state);
            }
            let held = elastic.admitted_bytes;
            let taken = elastic.admitted.take();
            let taken_bytes = taken.as_ref().map_or(0, |lease| lease.bytes() as usize);
            elastic.in_flight_bytes = elastic.in_flight_bytes.saturating_add(taken_bytes);
            (
                elastic.controller.clone(),
                elastic.quantum,
                elastic.refill_streak,
                held,
                taken,
                taken_bytes,
            )
        };
        drop(state);

        struct RestorePermit<'a> {
            ledger: &'a QueryMemoryLedgerInner,
            taken: Option<Box<dyn hawdb_core::RuntimeMemoryPermit>>,
            taken_bytes: usize,
        }
        impl Drop for RestorePermit<'_> {
            fn drop(&mut self) {
                let mut state = lock_recover(&self.ledger.state);
                if let Some(elastic) = &mut state.elastic {
                    elastic.in_flight_bytes =
                        elastic.in_flight_bytes.saturating_sub(self.taken_bytes);
                    elastic.refill_streak = 0;
                    elastic.last_step = elastic.quantum;
                    if let Some(permit) = self.taken.take() {
                        let _ = elastic.merge_permit(permit);
                    } else {
                        elastic.sync_admitted_bytes();
                    }
                }
            }
        }

        let mut restore = RestorePermit {
            ledger: self,
            taken,
            taken_bytes,
        };
        let max_step = MAX_ADAPTIVE_LEDGER_STEP_BYTES.min(self.budget_bytes / 16);
        let step = if refill_streak > 0
            && self.budget_bytes >= MIN_ADAPTIVE_LEDGER_BUDGET_BYTES
            && (MIN_ADAPTIVE_LEDGER_QUANTUM..max_step).contains(&quantum)
        {
            let max_mult = (max_step / quantum).max(1);
            let mult = (1usize << refill_streak.min(4)).min(max_mult);
            quantum.saturating_mul(mult)
        } else {
            quantum
        };
        let rounding_bound = next.saturating_add(step - 1);
        let desired = if step.is_power_of_two() {
            rounding_bound & !(step - 1)
        } else {
            rounding_bound / step * step
        };
        let desired = desired.max(next).min(self.budget_bytes);
        let budget = self.budget_bytes as u64;
        let try_reserve = |taken: &mut Option<Box<dyn hawdb_core::RuntimeMemoryPermit>>,
                           delta: u64| {
            if let Some(lease) = taken.as_mut()
                && let Some(result) = lease.try_grow(delta, budget)
            {
                return result.map(|()| None);
            }
            controller.reserve(delta, budget).map(Some)
        };
        // A speculative refill must not reject an otherwise viable exact draw.
        let mut exact_fallback = false;
        let extra = try_reserve(&mut restore.taken, (desired - held) as u64)
            .or_else(|error| {
                if desired > next {
                    exact_fallback = true;
                    try_reserve(&mut restore.taken, (next - held) as u64)
                } else {
                    Err(error)
                }
            })
            .map_err(|error| elastic_admission_error(error, next - held, held))?;
        let mut state = lock_recover(&self.state);
        if let Some(elastic) = &mut state.elastic {
            elastic.in_flight_bytes = elastic.in_flight_bytes.saturating_sub(restore.taken_bytes);
            restore.taken_bytes = 0;
            if exact_fallback {
                elastic.refill_streak = 0;
                elastic.last_step = elastic.quantum;
            } else {
                elastic.refill_streak = elastic.refill_streak.saturating_add(1);
                elastic.last_step = step;
            }
            if let Some(permit) = restore.taken.take() {
                elastic.merge_permit(permit)?;
            }
            if let Some(permit) = extra {
                elastic.merge_permit(permit)?;
            }
            elastic.sync_admitted_bytes();
        }
        std::mem::forget(restore);
        Ok(state)
    }

    #[inline]
    fn trim_elastic(&self, state: &mut QueryMemoryLedgerState) {
        self.trim_elastic_with_hysteresis(state, true);
    }

    #[inline]
    fn trim_elastic_with_hysteresis(
        &self,
        state: &mut QueryMemoryLedgerState,
        allow_adaptive_hysteresis: bool,
    ) {
        let Some(elastic) = &mut state.elastic else {
            return;
        };
        if elastic.in_flight_bytes != 0
            || self
                .reclaiming_local
                .load(std::sync::atomic::Ordering::Acquire)
                != 0
        {
            return;
        }
        let Some(lease) = &mut elastic.admitted else {
            return;
        };
        let held = elastic.admitted_bytes;
        if state.used_bytes == 0 {
            // Keep live bytes charged even if the backend cannot shrink.
            if lease.shrink_to(0) {
                elastic.admitted_bytes = 0;
                elastic.refill_streak = 0;
                elastic.last_step = elastic.quantum;
            }
        } else {
            let quantum = elastic.quantum;
            let closed = elastic
                .closed
                .as_ref()
                .is_some_and(|flag| flag.load(std::sync::atomic::Ordering::Acquire));
            let threshold = if !allow_adaptive_hysteresis || closed || quantum <= 1 {
                1
            } else {
                // Retain hysteresis above the active refill step when quantum > 1
                // to avoid shrink/refill lock ping-pong across batch boundaries.
                elastic.last_step.max(quantum).saturating_mul(2)
            };
            if held.saturating_sub(state.used_bytes) >= threshold {
                let rounding_bound = state.used_bytes.saturating_add(quantum - 1);
                let target = if quantum.is_power_of_two() {
                    rounding_bound & !(quantum - 1)
                } else {
                    rounding_bound / quantum * quantum
                };
                let target = target.max(state.used_bytes).min(held);
                if target < held && lease.shrink_to(target as u64) {
                    elastic.admitted_bytes = target;
                    elastic.refill_streak = 0;
                    elastic.last_step = quantum;
                }
            }
        }
    }

    fn reserve(&self, account_id: u64, bytes: usize) -> Result<()> {
        match self.reserve_once(account_id, bytes) {
            Ok(()) => Ok(()),
            Err((_, Some(shortfall))) if self.reclaim(shortfall) > 0 => self
                .reserve_once(account_id, bytes)
                .map_err(|(retry_error, _)| retry_error),
            Err((error, _)) => Err(error),
        }
    }

    fn reserve_without_reclaim(&self, account_id: u64, bytes: usize) -> Result<()> {
        self.reserve_once(account_id, bytes)
            .map_err(|(error, _)| error)
    }

    fn reserve_once(
        &self,
        account_id: u64,
        bytes: usize,
    ) -> std::result::Result<(), (HawDBError, Option<usize>)> {
        if bytes == 0 {
            return Ok(());
        }
        let mut state = lock_recover(&self.state);
        loop {
            let account = state.account(account_id).ok_or_else(|| {
                (
                    HawDBError::Execution(
                        "query memory account is no longer registered".to_string(),
                    ),
                    None,
                )
            })?;
            let class = account.class;
            let owner = &account.owner;
            let account_budget = account.budget_bytes;
            let account_next = account.used_bytes.checked_add(bytes).ok_or_else(|| {
                (
                    account.account_budget_error(
                        bytes,
                        format!(
                            "query memory account {owner} ({}) byte accounting overflow",
                            class.as_str()
                        ),
                    ),
                    None,
                )
            })?;
            if account_next > account_budget {
                let shortfall = account_next.saturating_sub(account_budget);
                return Err((
                    account.account_budget_error(
                        bytes,
                        format!(
                            "query memory account {owner} ({}) would use {account_next} bytes, exceeding its {account_budget}-byte budget",
                            class.as_str()
                        ),
                    ),
                    Some(shortfall),
                ));
            }
            let query_error = |message| {
                account.budget_error(
                    ResourceBudgetScope::Query,
                    bytes,
                    state.used_bytes,
                    self.budget_bytes,
                    self.budget_option,
                    message,
                )
            };
            let root_next = state.used_bytes.checked_add(bytes).ok_or_else(|| {
                (
                    query_error(format!(
                        "query memory ledger byte accounting overflow while charging {owner} ({})",
                        class.as_str()
                    )),
                    None,
                )
            })?;
            if root_next > self.budget_bytes {
                let shortfall = root_next.saturating_sub(self.budget_bytes);
                return Err((
                    query_error(format!(
                        "query memory ledger would use {root_next} bytes while charging {owner} ({}), exceeding query_memory_bytes {}",
                        class.as_str(),
                        self.budget_bytes
                    )),
                    Some(shortfall),
                ));
            }

            let needs_refill = self
                .elastic_needs_refill(&state, root_next)
                .map_err(|error| (error, None))?;
            if needs_refill {
                state = self
                    .refill_elastic_unlocked(state, root_next)
                    .map_err(|error| {
                        let shortfall = match &error {
                            HawDBError::ResourceBudgetExceeded(cause)
                                if cause.resource == ResourceBudgetKind::MemoryBytes =>
                            {
                                usize::try_from(cause.requested)
                                    .ok()
                                    .filter(|bytes| *bytes > 0)
                            }
                            _ => None,
                        };
                        (error, shortfall)
                    })?;
                continue;
            }

            // All checks precede the hierarchical counter updates.
            let account = state
                .account_mut(account_id)
                .expect("validated query memory account remains registered");
            account.used_bytes = account_next;
            account.peak_bytes = account.peak_bytes.max(account_next);
            state.used_bytes = root_next;
            state.peak_bytes = state.peak_bytes.max(root_next);
            let class_state = state.class_mut(class);
            class_state.used_bytes = class_state.used_bytes.saturating_add(bytes);
            class_state.peak_bytes = class_state.peak_bytes.max(class_state.used_bytes);
            return Ok(());
        }
    }

    fn can_reserve(&self, account_id: u64, bytes: usize) -> bool {
        let state = lock_recover(&self.state);
        let Some(account) = state.account(account_id) else {
            return false;
        };
        let Some(account_next) = account.used_bytes.checked_add(bytes) else {
            return false;
        };
        let Some(root_next) = state.used_bytes.checked_add(bytes) else {
            return false;
        };
        account_next <= account.budget_bytes && root_next <= self.budget_bytes
    }

    fn reserve_up_to_units(
        &self,
        account_id: u64,
        max_units: usize,
        unit_bytes: usize,
        reserve_headroom_bytes: usize,
        cached_only: bool,
    ) -> usize {
        if max_units == 0 || unit_bytes == 0 {
            return 0;
        }
        let mut target_units = max_units;
        let mut state = lock_recover(&self.state);
        loop {
            let Some(account) = state.account(account_id) else {
                return 0;
            };
            let account_avail = account.budget_bytes.saturating_sub(account.used_bytes);
            let ceiling = if cached_only {
                let Some(elastic) = &state.elastic else {
                    return 0;
                };
                self.budget_bytes.min(elastic.admitted_bytes)
            } else {
                self.budget_bytes
            };
            let root_avail = ceiling
                .saturating_sub(state.used_bytes)
                .saturating_sub(reserve_headroom_bytes);
            let granted_units = target_units.min(account_avail.min(root_avail) / unit_bytes);
            if granted_units == 0 {
                return 0;
            }
            let bytes = granted_units * unit_bytes;
            let root_next = state.used_bytes + bytes;
            match self.elastic_needs_refill(&state, root_next) {
                Err(_) => return 0,
                Ok(true) => {
                    if let Ok(reacquired) = self.refill_elastic_unlocked(state, root_next) {
                        state = reacquired;
                        target_units = granted_units;
                        continue;
                    }
                    target_units = granted_units / 2;
                    if target_units == 0 {
                        return 0;
                    }
                    state = lock_recover(&self.state);
                    continue;
                }
                Ok(false) => {}
            }
            let class = account.class;
            let account_next = account.used_bytes + bytes;
            let account = state
                .account_mut(account_id)
                .expect("validated query memory account remains registered");
            account.used_bytes = account_next;
            account.peak_bytes = account.peak_bytes.max(account_next);
            state.used_bytes = root_next;
            state.peak_bytes = state.peak_bytes.max(root_next);
            let class_state = state.class_mut(class);
            class_state.used_bytes = class_state.used_bytes.saturating_add(bytes);
            class_state.peak_bytes = class_state.peak_bytes.max(class_state.used_bytes);
            return granted_units;
        }
    }

    fn release(&self, account_id: u64, bytes: usize) {
        if bytes == 0 {
            return;
        }
        let mut state = lock_recover(&self.state);
        let Some(account) = state.account_mut(account_id) else {
            return;
        };
        let released = bytes.min(account.used_bytes);
        let class = account.class;
        account.used_bytes -= released;
        state.used_bytes = state.used_bytes.saturating_sub(released);
        if let Some(class_state) = &mut state.classes[class.index()] {
            class_state.used_bytes = class_state.used_bytes.saturating_sub(released);
        }
        self.trim_elastic(&mut state);
    }

    fn transfer(
        &self,
        source_account_id: u64,
        source_bytes: usize,
        target_account_id: u64,
        target_bytes: usize,
    ) -> Result<()> {
        if source_account_id == target_account_id {
            return Err(HawDBError::Execution(
                "query memory transfer requires distinct accounts".to_string(),
            ));
        }
        let mut state = lock_recover(&self.state);
        loop {
            let (source_class, source_used) = state
                .account(source_account_id)
                .map(|account| (account.class, account.used_bytes))
                .ok_or_else(|| {
                    HawDBError::Execution(
                        "source query memory account is no longer registered".to_string(),
                    )
                })?;
            if source_bytes > source_used {
                return Err(HawDBError::Execution(format!(
                    "query memory transfer tried to release {source_bytes} bytes from a source account using {source_used} bytes"
                )));
            }
            let target_account = state.account(target_account_id).ok_or_else(|| {
                HawDBError::Execution(
                    "target query memory account is no longer registered".to_string(),
                )
            })?;
            let target_class = target_account.class;
            let target_owner = &target_account.owner;
            let target_budget = target_account.budget_bytes;
            let target_used = target_account.used_bytes;
            let target_next = target_used.checked_add(target_bytes).ok_or_else(|| {
                target_account.account_budget_error(
                    target_bytes,
                    format!(
                        "query memory account {target_owner} ({}) byte accounting overflow",
                        target_class.as_str()
                    ),
                )
            })?;
            if target_next > target_budget {
                return Err(target_account.account_budget_error(target_bytes, format!(
                    "query memory account {target_owner} ({}) would use {target_next} bytes, exceeding its {target_budget}-byte budget",
                    target_class.as_str()
                )));
            }
            let root_after_release =
                state.used_bytes.checked_sub(source_bytes).ok_or_else(|| {
                    HawDBError::Execution(
                        "query memory ledger underflow during ownership transfer".to_string(),
                    )
                })?;
            let query_error = |message| {
                target_account.budget_error(
                    ResourceBudgetScope::Query,
                    target_bytes.saturating_sub(source_bytes),
                    state.used_bytes,
                    self.budget_bytes,
                    self.budget_option,
                    message,
                )
            };
            let root_next = root_after_release.checked_add(target_bytes).ok_or_else(|| {
                query_error(format!(
                    "query memory ledger byte accounting overflow while transferring ownership to {target_owner} ({})",
                    target_class.as_str()
                ))
            })?;
            if root_next > self.budget_bytes {
                return Err(query_error(format!(
                    "query memory ledger would use {root_next} bytes while transferring ownership to {target_owner} ({}), exceeding query_memory_bytes {}",
                    target_class.as_str(),
                    self.budget_bytes
                )));
            }

            if self.elastic_needs_refill(&state, root_next)? {
                state = self.refill_elastic_unlocked(state, root_next)?;
                continue;
            }

            let source = state
                .account_mut(source_account_id)
                .expect("validated source query memory account remains registered");
            source.used_bytes -= source_bytes;
            let target = state
                .account_mut(target_account_id)
                .expect("validated target query memory account remains registered");
            target.used_bytes = target_next;
            target.peak_bytes = target.peak_bytes.max(target_next);
            state.used_bytes = root_next;
            state.peak_bytes = state.peak_bytes.max(root_next);
            if let Some(class_state) = &mut state.classes[source_class.index()] {
                class_state.used_bytes = class_state.used_bytes.saturating_sub(source_bytes);
            }
            let class_state = state.class_mut(target_class);
            class_state.used_bytes = class_state.used_bytes.saturating_add(target_bytes);
            class_state.peak_bytes = class_state.peak_bytes.max(class_state.used_bytes);
            self.trim_elastic(&mut state);
            return Ok(());
        }
    }
}

#[derive(Debug, Clone)]
pub struct QueryMemoryAccount {
    ledger: QueryMemoryLedger,
    account_id: u64,
    // A child ledger owns an up-front reservation in its parent. Every account
    // and outstanding lease keeps that reservation alive.
    backing: Option<Arc<QueryMemoryLease>>,
    retained_state: Option<Arc<QueryMemoryAccount>>,
}

impl QueryMemoryAccount {
    pub(crate) fn is_prepaid(&self) -> bool {
        self.backing.is_some()
    }

    pub(crate) fn elastic_batch_policy(
        &self,
    ) -> Option<(usize, Arc<std::sync::atomic::AtomicBool>)> {
        self.ledger.elastic_batch_policy()
    }

    pub(crate) fn is_elastic(&self) -> bool {
        self.ledger.inner.elastic_quantum != 0
    }

    /// Protect phase capacity without charging the workspace twice. The
    /// controller is called after releasing the root ledger lock.
    pub(crate) fn enter_phase(
        &self,
        bytes: NonZeroUsize,
    ) -> Result<Option<Box<dyn hawdb_core::RuntimeMemoryPhase>>> {
        let controller = {
            let state = lock_recover(&self.ledger.inner.state);
            state
                .elastic
                .as_ref()
                .map(|elastic| elastic.controller.clone())
        };
        let Some(controller) = controller else {
            return Ok(None);
        };
        controller
            .enter_query_phase(bytes)
            .transpose()
            .map_err(|error| elastic_admission_error(error, bytes.get(), 0))
    }

    pub(crate) fn query_budget_bytes(&self) -> NonZeroUsize {
        self.ledger.budget_bytes()
    }

    pub(crate) fn with_retained_state(mut self, account: Self) -> Self {
        self.retained_state = Some(Arc::new(account));
        self
    }

    pub(crate) fn retained_state(&self) -> Option<&Self> {
        self.retained_state.as_deref()
    }

    /// Shares the retained-state account without cloning its handles; graph
    /// reads keep it once per admitted record (#1615).
    pub(crate) fn retained_state_shared(&self) -> Option<Arc<Self>> {
        self.retained_state.clone()
    }

    /// Reserve the entire child allowance before dispatch, without charging
    /// individual child allocations to the query root a second time.
    pub(crate) fn sub_account(&self, budget: NonZeroUsize) -> Result<Self> {
        let backing = Arc::new(self.reserve(budget.get())?);
        let (class, owner) = {
            let state = lock_recover(&self.ledger.inner.state);
            let account = state.registered_account(self.account_id);
            (account.class, Arc::clone(&account.owner))
        };
        let origin = "QueryMemoryAccount::sub_account(budget)";
        let mut child_ledger = QueryMemoryLedger::new_with_budget_option(budget, origin);
        // Prepayment replaces admission, not task lifetime. Propagate only the
        // close signal; injecting the parent's controller would charge twice.
        Arc::get_mut(&mut child_ledger.inner)
            .expect("new child ledger is unique")
            .elastic_closed = self.ledger.inner.elastic_closed.clone();
        let mut child = child_ledger.account_with_budget_option(class, owner, budget, origin);
        child.backing = Some(backing);
        Ok(child)
    }

    pub(crate) fn budget_bytes(&self) -> NonZeroUsize {
        NonZeroUsize::new(
            lock_recover(&self.ledger.inner.state)
                .registered_account(self.account_id)
                .budget_bytes,
        )
        .unwrap()
    }

    /// Remaining capacity in both this account and its shared query root.
    /// This is a sizing observation; the following reservation still arbitrates
    /// concurrent owners and can fail without advancing the producer.
    #[doc(hidden)]
    pub fn available_bytes(&self) -> usize {
        let state = lock_recover(&self.ledger.inner.state);
        let account = state.registered_account(self.account_id);
        account.budget_bytes.saturating_sub(account.used_bytes).min(
            self.ledger
                .inner
                .budget_bytes
                .saturating_sub(state.used_bytes),
        )
    }

    pub(crate) fn peak_bytes(&self) -> usize {
        lock_recover(&self.ledger.inner.state)
            .registered_account(self.account_id)
            .peak_bytes
    }

    pub(crate) fn used_bytes(&self) -> usize {
        lock_recover(&self.ledger.inner.state)
            .registered_account(self.account_id)
            .used_bytes
    }

    pub(crate) fn query_available_bytes(&self) -> usize {
        let state = lock_recover(&self.ledger.inner.state);
        self.ledger
            .inner
            .budget_bytes
            .saturating_sub(state.used_bytes)
    }

    pub(crate) fn sibling(
        &self,
        class: QueryMemoryClass,
        owner: impl Into<Arc<str>>,
        budget_bytes: NonZeroUsize,
    ) -> Self {
        self.sibling_with_budget_option(
            class,
            owner,
            budget_bytes,
            "QueryMemoryAccount::sibling(budget_bytes)",
        )
    }

    pub(crate) fn sibling_with_budget_option(
        &self,
        class: QueryMemoryClass,
        owner: impl Into<Arc<str>>,
        budget_bytes: NonZeroUsize,
        budget_option: &'static str,
    ) -> Self {
        let mut account =
            self.ledger
                .account_with_budget_option(class, owner, budget_bytes, budget_option);
        account.backing = self.backing.clone();
        account
    }

    #[doc(hidden)]
    pub fn can_reserve(&self, bytes: usize) -> bool {
        self.ledger.inner.can_reserve(self.account_id, bytes)
    }

    pub fn register_reclaimer(
        &self,
        reclaimer: Weak<dyn QueryMemoryReclaimer>,
    ) -> QueryMemoryReclaimerGuard {
        self.ledger.register_reclaimer(reclaimer)
    }

    pub fn reserve(&self, bytes: usize) -> Result<QueryMemoryLease> {
        self.ledger.inner.reserve(self.account_id, bytes)?;
        Ok(QueryMemoryLease {
            owner: LeaseOwner {
                ledger: Arc::clone(&self.ledger.inner),
                account_id: self.account_id,
                _backing: self.backing.clone(),
            },
            bytes,
        })
    }

    /// Reserves optional cache memory without invoking registered reclaimers,
    /// so opportunistic cache inserts never evict peer caches or reenter
    /// reclamation.
    pub fn try_reserve_opportunistic(&self, bytes: usize) -> Result<QueryMemoryLease> {
        self.ledger
            .inner
            .reserve_without_reclaim(self.account_id, bytes)?;
        Ok(QueryMemoryLease {
            owner: LeaseOwner {
                ledger: Arc::clone(&self.ledger.inner),
                account_id: self.account_id,
                _backing: self.backing.clone(),
            },
            bytes,
        })
    }
}

/// The parts of an account a charge needs to settle itself. Leases are created
/// and dropped per admitted row, so they hold only the ledger they charge and
/// any parent reservation backing it, not every handle of the account (#1615).
#[derive(Debug, Clone)]
struct LeaseOwner {
    ledger: Arc<QueryMemoryLedgerInner>,
    account_id: u64,
    // Held only for ownership: a child ledger's up-front reservation in its
    // parent stays charged while any account or lease of that child exists.
    _backing: Option<Arc<QueryMemoryLease>>,
}

impl LeaseOwner {
    fn is(&self, ledger: &Arc<QueryMemoryLedgerInner>, account_id: u64) -> bool {
        self.account_id == account_id && Arc::ptr_eq(&self.ledger, ledger)
    }
}

#[derive(Debug)]
pub struct QueryMemoryLease {
    owner: LeaseOwner,
    bytes: usize,
}

impl QueryMemoryLease {
    pub(crate) fn has_elastic_owner(&self) -> bool {
        let ledger = &self.owner.ledger;
        ledger.elastic_quantum != 0 || ledger.elastic_closed.is_some()
    }

    pub(crate) fn reserve_related(&self, bytes: usize) -> Result<Self> {
        self.owner.ledger.reserve(self.owner.account_id, bytes)?;
        Ok(Self {
            owner: self.owner.clone(),
            bytes,
        })
    }

    pub(crate) fn operator_budget_error(
        &self,
        requested: usize,
        used: usize,
        budget: usize,
        budget_option: &'static str,
        message: String,
    ) -> HawDBError {
        let state = lock_recover(&self.owner.ledger.state);
        state
            .registered_account(self.owner.account_id)
            .budget_error(
                ResourceBudgetScope::Operator,
                requested,
                used,
                budget,
                budget_option,
                message,
            )
    }

    pub(crate) fn belongs_to(&self, account: &QueryMemoryAccount) -> bool {
        self.owner.is(&account.ledger.inner, account.account_id)
    }

    pub fn bytes(&self) -> usize {
        self.bytes
    }

    /// Transfers part of this already admitted charge to an independent owner.
    /// The ledger charge never disappears or grows during the handoff.
    pub(crate) fn split_off(&mut self, bytes: usize) -> Result<Self> {
        if bytes > self.bytes {
            return Err(HawDBError::Execution(
                "query memory lease split exceeds its admitted charge".into(),
            ));
        }
        self.bytes -= bytes;
        Ok(Self {
            owner: self.owner.clone(),
            bytes,
        })
    }

    /// Takes over another lease's charge on the same account. The ledger
    /// charge is unchanged; a lease from another account is returned intact.
    pub(crate) fn absorb(&mut self, mut other: Self) -> std::result::Result<(), Self> {
        if !self.owner.is(&other.owner.ledger, other.owner.account_id) {
            return Err(other);
        }
        self.bytes = self.bytes.saturating_add(other.bytes);
        other.bytes = 0;
        Ok(())
    }

    pub fn grow(&mut self, bytes: usize) -> Result<()> {
        self.owner.ledger.reserve(self.owner.account_id, bytes)?;
        self.bytes = self.bytes.saturating_add(bytes);
        Ok(())
    }

    /// Opportunistically grows this lease without invoking reclaimers so
    /// optional optimizations (such as spill key interning) degrade gracefully
    /// under tight budgets instead of evicting peer caches or failing writes.
    pub(crate) fn try_grow_opportunistic(&mut self, bytes: usize) -> bool {
        if bytes == 0 {
            return true;
        }
        if self
            .owner
            .ledger
            .reserve_without_reclaim(self.owner.account_id, bytes)
            .is_err()
        {
            return false;
        }
        self.bytes = self.bytes.saturating_add(bytes);
        true
    }

    /// Try one exact charge without refilling the root or starting reclamation.
    /// The admission check and debit share the ledger lock.
    pub(crate) fn try_grow_from_credit(&mut self, bytes: usize) -> bool {
        if bytes == 0 {
            return true;
        }
        if self
            .owner
            .ledger
            .reserve_up_to_units(self.owner.account_id, 1, bytes, 0, true)
            == 0
        {
            return false;
        }
        self.bytes += bytes;
        true
    }

    pub(crate) fn grow_up_to_units(
        &mut self,
        max_units: usize,
        unit_bytes: usize,
        reserve_headroom_bytes: usize,
    ) -> usize {
        let granted = self.owner.ledger.reserve_up_to_units(
            self.owner.account_id,
            max_units,
            unit_bytes,
            reserve_headroom_bytes,
            false,
        );
        self.bytes = self
            .bytes
            .saturating_add(granted.saturating_mul(unit_bytes));
        granted
    }

    pub fn shrink(&mut self, bytes: usize) {
        let released = bytes.min(self.bytes);
        self.owner.ledger.release(self.owner.account_id, released);
        self.bytes -= released;
    }

    pub fn reset(&mut self) {
        self.shrink(self.bytes);
    }

    pub(crate) fn transfer_to(
        &mut self,
        source_bytes: usize,
        target: &mut Self,
        target_bytes: usize,
    ) -> Result<()> {
        if !Arc::ptr_eq(&self.owner.ledger, &target.owner.ledger) {
            return Err(HawDBError::Execution(
                "query memory transfer requires accounts from the same ledger".to_string(),
            ));
        }
        if source_bytes > self.bytes {
            return Err(HawDBError::Execution(format!(
                "query memory transfer tried to release {source_bytes} bytes from a {}-byte lease",
                self.bytes,
            )));
        }
        self.owner.ledger.transfer(
            self.owner.account_id,
            source_bytes,
            target.owner.account_id,
            target_bytes,
        )?;
        self.bytes -= source_bytes;
        target.bytes = target.bytes.saturating_add(target_bytes);
        Ok(())
    }
}

impl Drop for QueryMemoryLease {
    fn drop(&mut self) {
        self.owner.ledger.release(self.owner.account_id, self.bytes);
        self.bytes = 0;
    }
}

fn lock_recover<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    // State never escapes the ledger. Checks and allocation precede counter updates,
    // and no caller code runs under this lock. Recovering poisoning preserves that
    // valid state; it is not a repair mechanism for arbitrary accounting corruption.
    mutex
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
}

#[cfg(test)]
#[path = "memory_ledger_hardening_tests.rs"]
mod hardening_tests;

#[cfg(test)]
#[path = "memory_ledger_budget_tests.rs"]
mod budget_tests;

#[cfg(test)]
#[path = "memory_ledger_reference_tests.rs"]
mod reference_tests;

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn splitting_a_full_lease_preserves_charge_and_independent_drop() {
        let budget = NonZeroUsize::new(8).unwrap();
        let ledger = QueryMemoryLedger::new(budget);
        let account = ledger.account(QueryMemoryClass::ResultMaterialization, "retained", budget);
        let mut owner = account.reserve(8).unwrap();
        assert!(owner.split_off(9).is_err());
        assert_eq!(owner.bytes(), 8);
        let view = owner.split_off(3).unwrap();
        assert_eq!(owner.bytes(), 5);
        assert_eq!(view.bytes(), 3);
        assert_eq!(ledger.snapshot().used_bytes, 8);
        assert_eq!(ledger.snapshot().peak_bytes, 8);
        drop(owner);
        assert_eq!(ledger.snapshot().used_bytes, 3);
        drop(view);
        assert_eq!(ledger.snapshot().used_bytes, 0);
    }

    #[test]
    fn source_account_reuses_retained_cap_without_registering_an_unused_account() {
        let ledger = QueryMemoryLedger::new(NonZeroUsize::new(1024).unwrap());
        let retained = ledger.account(
            QueryMemoryClass::BlockingState,
            "shared state",
            NonZeroUsize::new(512).unwrap(),
        );
        let source =
            ledger.source_account_retaining("source", ledger.budget_bytes(), retained.clone());
        assert_eq!(ledger.snapshot().account_count, 2);
        let mut grant = crate::store::admit_graph_read(&source, None, 512).unwrap();
        grant.retain_state().unwrap();
        assert!(retained.reserve(1).is_err());
        assert_eq!(ledger.snapshot().used_bytes, 512);
        drop(grant);
        let reused = retained.reserve(512).unwrap();
        assert_eq!(ledger.snapshot().account_count, 2);
        drop(reused);
        assert_eq!(ledger.snapshot().used_bytes, 0);
    }

    #[test]
    fn sub_accounts_reserve_parent_capacity_without_double_charging() {
        let budget = NonZeroUsize::new(100).unwrap();
        let ledger = QueryMemoryLedger::new(budget);
        let parent = ledger.account(QueryMemoryClass::BlockingState, "merge", budget);
        let retained = parent.reserve(10).unwrap();
        let left = parent.sub_account(NonZeroUsize::new(60).unwrap()).unwrap();
        let right = parent.sub_account(NonZeroUsize::new(30).unwrap()).unwrap();
        assert_eq!(parent.available_bytes(), 0);
        assert!(parent.sub_account(NonZeroUsize::MIN).is_err());
        let mut left_lease = left.reserve(60).unwrap();
        let right_lease = right.reserve(30).unwrap();
        assert!(left_lease.grow(1).is_err());
        assert_eq!(ledger.snapshot().used_bytes, 100);
        drop((left, right, retained));
        assert_eq!(ledger.snapshot().used_bytes, 90);
        drop(left_lease);
        assert_eq!(ledger.snapshot().used_bytes, 30);
        drop(right_lease);
        assert_eq!(ledger.snapshot().used_bytes, 0);
        assert_eq!(ledger.snapshot().peak_bytes, 100);
    }

    #[test]
    fn nested_accounts_and_siblings_keep_backing_until_last_owner_drops() {
        let budget = NonZeroUsize::new(8).unwrap();
        let ledger = QueryMemoryLedger::new(budget);
        let parent = ledger.account(QueryMemoryClass::BlockingState, "merge", budget);
        let child = parent.sub_account(budget).unwrap();
        let sibling = child.sibling(QueryMemoryClass::SpillStaging, "staging", budget);
        let nested = child.sub_account(NonZeroUsize::new(4).unwrap()).unwrap();
        assert!(sibling.reserve(5).is_err());
        let lease = nested.reserve(4).unwrap();
        drop((parent, child, nested));
        assert_eq!(ledger.snapshot().used_bytes, 8);
        drop(lease);
        assert_eq!(ledger.snapshot().used_bytes, 8);
        let sibling_lease = sibling.reserve(8).unwrap();
        drop(sibling);
        assert_eq!(ledger.snapshot().used_bytes, 8);
        drop(sibling_lease);
        assert_eq!(ledger.snapshot().used_bytes, 0);
    }

    #[test]
    fn failed_sub_account_admission_does_not_leak_root_capacity() {
        let budget = NonZeroUsize::new(100).unwrap();
        let ledger = QueryMemoryLedger::new(budget);
        let parent = ledger.account(QueryMemoryClass::BlockingState, "merge", budget);
        let other = ledger.account(QueryMemoryClass::PipelineBatch, "input", budget);
        let retained = other.reserve(70).unwrap();
        assert!(parent.sub_account(NonZeroUsize::new(31).unwrap()).is_err());
        assert_eq!(ledger.snapshot().used_bytes, 70);
        let child = parent.sub_account(NonZeroUsize::new(30).unwrap()).unwrap();
        assert!(child.reserve(31).is_err());
        drop((child, retained));
        assert_eq!(ledger.snapshot().used_bytes, 0);
    }

    #[test]
    fn sibling_accounts_share_one_root_budget() {
        let ledger = QueryMemoryLedger::new(NonZeroUsize::new(10).unwrap());
        let left = ledger.account(
            QueryMemoryClass::BlockingState,
            "left",
            NonZeroUsize::new(10).unwrap(),
        );
        let right = ledger.account(
            QueryMemoryClass::PipelineBatch,
            "right",
            NonZeroUsize::new(10).unwrap(),
        );
        let left_lease = left.reserve(6).unwrap();
        let error = right.reserve(5).unwrap_err();

        assert!(error.to_string().contains("query_memory_bytes 10"));
        assert_eq!(ledger.snapshot().used_bytes, 6);
        drop(left_lease);
        assert_eq!(ledger.snapshot().used_bytes, 0);
    }

    #[test]
    fn capacity_preflight_checks_account_and_root_without_charging() {
        let ledger = QueryMemoryLedger::new(NonZeroUsize::new(10).unwrap());
        let left = ledger.account(
            QueryMemoryClass::BlockingState,
            "left",
            NonZeroUsize::new(8).unwrap(),
        );
        let right = ledger.account(
            QueryMemoryClass::PipelineBatch,
            "right",
            NonZeroUsize::new(10).unwrap(),
        );

        assert!(left.can_reserve(8));
        assert_eq!(ledger.snapshot().used_bytes, 0);
        let left_lease = left.reserve(6).unwrap();
        assert!(!left.can_reserve(3));
        assert!(right.can_reserve(4));
        assert!(!right.can_reserve(5));
        assert_eq!(ledger.snapshot().used_bytes, 6);

        drop(left_lease);
        assert_eq!(ledger.snapshot().used_bytes, 0);
    }

    #[test]
    fn derived_sibling_account_keeps_the_original_query_root() {
        let budget = NonZeroUsize::new(8).unwrap();
        let ledger = QueryMemoryLedger::new(budget);
        let state = ledger.account(QueryMemoryClass::BlockingState, "merge", budget);
        let output = state.sibling(QueryMemoryClass::PipelineBatch, "output", budget);
        let state_lease = state.reserve(6).unwrap();
        assert!(output
            .reserve(3)
            .unwrap_err()
            .to_string()
            .contains("query_memory_bytes 8"));
        let output_lease = output.reserve(2).unwrap();
        assert_eq!(ledger.snapshot().used_bytes, 8);
        drop((state_lease, output_lease));
        assert_eq!(ledger.snapshot().used_bytes, 0);
    }

    #[test]
    fn ownership_transfer_does_not_require_double_root_capacity() {
        let budget = NonZeroUsize::new(8).unwrap();
        let ledger = QueryMemoryLedger::new(budget);
        let source = ledger.account(QueryMemoryClass::BlockingState, "source", budget);
        let target = ledger.account(QueryMemoryClass::PipelineBatch, "target", budget);
        let mut source_lease = source.reserve(8).unwrap();
        let mut target_lease = target.reserve(0).unwrap();

        source_lease.transfer_to(8, &mut target_lease, 8).unwrap();

        assert_eq!(source_lease.bytes(), 0);
        assert_eq!(target_lease.bytes(), 8);
        let snapshot = ledger.snapshot();
        assert_eq!(snapshot.used_bytes, 8);
        assert_eq!(snapshot.peak_bytes, 8);
        drop((source_lease, target_lease));
        assert_eq!(ledger.snapshot().used_bytes, 0);
    }

    #[test]
    fn failed_ownership_transfer_preserves_source_charge() {
        let budget = NonZeroUsize::new(8).unwrap();
        let ledger = QueryMemoryLedger::new(budget);
        let source = ledger.account(QueryMemoryClass::BlockingState, "source", budget);
        let target = ledger.account(QueryMemoryClass::PipelineBatch, "target", budget);
        let mut source_lease = source.reserve(8).unwrap();
        let mut target_lease = target.reserve(0).unwrap();

        let error = source_lease
            .transfer_to(8, &mut target_lease, 9)
            .unwrap_err();

        assert!(error.to_string().contains("9 bytes"));
        assert_eq!(source_lease.bytes(), 8);
        assert_eq!(target_lease.bytes(), 0);
        assert_eq!(ledger.snapshot().used_bytes, 8);
    }

    #[test]
    fn account_budget_is_enforced_before_root_budget() {
        let ledger = QueryMemoryLedger::new(NonZeroUsize::new(100).unwrap());
        let account = ledger.account(
            QueryMemoryClass::BlockingState,
            "sort",
            NonZeroUsize::new(4).unwrap(),
        );

        let error = account.reserve(5).unwrap_err();

        assert!(error.to_string().contains("sort"));
        assert!(error.to_string().contains("4-byte budget"));
        assert_eq!(ledger.snapshot().used_bytes, 0);
    }

    #[test]
    fn lease_growth_shrink_and_drop_update_hierarchy() {
        let ledger = QueryMemoryLedger::new(NonZeroUsize::new(100).unwrap());
        let account = ledger.account(
            QueryMemoryClass::MorselOutput,
            "reorder",
            NonZeroUsize::new(80).unwrap(),
        );
        let mut lease = account.reserve(20).unwrap();
        lease.grow(30).unwrap();
        lease.shrink(10);
        assert_eq!(lease.bytes(), 40);
        assert_eq!(ledger.snapshot().used_bytes, 40);

        drop(lease);
        let snapshot = ledger.snapshot();
        assert_eq!(snapshot.used_bytes, 0);
        assert_eq!(snapshot.peak_bytes, 50);
        assert_eq!(snapshot.classes[0].peak_bytes, 50);
    }

    #[test]
    fn unwind_releases_query_memory_lease() {
        let ledger = QueryMemoryLedger::new(NonZeroUsize::new(100).unwrap());
        let account = ledger.account(
            QueryMemoryClass::SpillStaging,
            "spill",
            NonZeroUsize::new(100).unwrap(),
        );
        let result = std::panic::catch_unwind(|| {
            let _lease = account.reserve(80).unwrap();
            panic!("injected panic");
        });

        assert!(result.is_err());
        assert_eq!(ledger.snapshot().used_bytes, 0);
    }

    #[test]
    fn registered_reclaimer_evicts_incrementally_before_refusal() {
        struct StubCache {
            entries: Mutex<Vec<QueryMemoryLease>>,
        }

        impl QueryMemoryReclaimer for StubCache {
            fn reclaim(&self, needed_bytes: usize) -> usize {
                let mut dropped = Vec::new();
                let mut reclaimed = 0usize;
                {
                    let mut entries = self.entries.lock().unwrap();
                    while reclaimed < needed_bytes {
                        let Some(lease) = entries.pop() else {
                            break;
                        };
                        reclaimed += lease.bytes();
                        dropped.push(lease);
                    }
                }
                drop(dropped);
                reclaimed
            }
        }

        let ledger = QueryMemoryLedger::new(NonZeroUsize::new(100).unwrap());
        let cache_account = ledger.account(
            QueryMemoryClass::ExternalRead,
            "cache",
            NonZeroUsize::new(100).unwrap(),
        );
        let work_account = ledger.account(
            QueryMemoryClass::BlockingState,
            "work",
            NonZeroUsize::new(100).unwrap(),
        );
        let cache = Arc::new(StubCache {
            entries: Mutex::new(vec![
                cache_account.try_reserve_opportunistic(30).unwrap(),
                cache_account.try_reserve_opportunistic(30).unwrap(),
                cache_account.try_reserve_opportunistic(30).unwrap(),
            ]),
        });
        let guard =
            ledger.register_reclaimer(Arc::downgrade(&cache) as Weak<dyn QueryMemoryReclaimer>);

        // Opportunistic insert fails without evicting existing entries.
        assert!(cache_account.try_reserve_opportunistic(20).is_err());
        assert_eq!(cache.entries.lock().unwrap().len(), 3);

        // Mandatory reserve needs 20 bytes over the 10 bytes free -> evicts
        // just ONE 30-byte entry, leaving two cached entries intact.
        let work = work_account.reserve(30).unwrap();
        assert_eq!(cache.entries.lock().unwrap().len(), 2);
        assert_eq!(ledger.snapshot().used_bytes, 90);

        // Once unregistered, subsequent reserves do not touch the cache.
        drop(guard);
        assert!(work_account.reserve(20).is_err());
        assert_eq!(cache.entries.lock().unwrap().len(), 2);

        drop(work);
        cache.entries.lock().unwrap().clear();
        assert_eq!(ledger.snapshot().used_bytes, 0);
    }
}

#[cfg(test)]
#[path = "memory_ledger_elastic_tests.rs"]
mod elastic_tests;
