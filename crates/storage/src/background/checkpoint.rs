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

//! Cooperative admission for actual bounded checkpoint builder operations.

use hawdb_core::time::Instant;
use hawdb_core::{
    RuntimeCancellationReason, RuntimeIoWaveError, RuntimeIoWavePermit, RuntimeMemoryError,
    RuntimeMemoryPermit, RuntimeTaskContext,
};
use hawdb_qos::{
    LocalQosBatchPermit, LocalQosScheduler, QosAdmission, QosTelemetrySink, QosUnitEvent,
    QosUnitPhase, WorkClass, WorkRequest,
};
use std::error::Error;
use std::fmt::{Display, Formatter};
use std::num::NonZeroUsize;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

mod buffer;
pub(crate) use buffer::CheckpointBytes;
pub use buffer::CheckpointSharedBytes;

mod values;
pub(crate) use values::{reserve_checkpoint_vector, CheckpointSharedValues, CheckpointValues};

mod allocation;
mod attribution;
mod charge;
mod group;
mod oversized;
mod served;
pub(crate) use allocation::{
    CheckpointAllocationLookup, CheckpointAllocationOwner, CheckpointAllocationToken,
};
pub use attribution::{
    attributed_live_bytes, CheckpointChargeLedger, CheckpointChargeScaling, CheckpointChargeScope,
    CheckpointChargeSource, CheckpointChargeTotals,
};
#[cfg(test)]
pub(crate) use charge::tests as charge_tests;
pub use charge::CheckpointMemoryCharge;
pub use group::{
    checkpoint_unit_group_stats, CheckpointUnitGroupStats, CHECKPOINT_GROUP_HOLD_BUCKETS,
    CHECKPOINT_UNITS_PER_GROUP, CHECKPOINT_UNIT_GROUP_TIME_CAP,
};
pub use oversized::{CheckpointOversizedRecord, CheckpointOversizedRecordLog};
pub use served::CheckpointServedCharges;

/// Maximum number of bounded builder units charged to one local QoS
/// admission (#1616). Each unit is already bounded by its builder's record,
/// element or 64 KiB block limit, so one batch is bounded by this many units.
pub const CHECKPOINT_UNITS_PER_ADMISSION: usize = 64;

/// The task already admitted by the owner, optionally with batched local QoS.
/// This never creates a governor or reserves the owner's memory a second time.
/// Builders must keep each unit bounded by their record/page limits. One unit
/// must never stand for a complete dataset build or an unbounded merge loop.
///
/// With a scheduler, one one-operation background batch permit covers at most
/// [`CHECKPOINT_UNITS_PER_ADMISSION`] consecutive units of this context and
/// its clones (#1616). Cancellation is still observed at every unit; the
/// deadline, scheduler admission and the clock are consulted once per batch.
/// The batch charges the scheduler only while a unit runs: between units it
/// is idle, invisible to the scheduler state and reclaimed by any competing
/// background admission it would otherwise refuse. A batch also ends at the
/// end of [`Self::classify`], on [`Self::release_unit_batch`], when a unit is
/// abandoned, and when the last clone is dropped.
///
/// A context is a shared handle (#1651): its task, scheduler and unit
/// accounting are immutable once built and are shared by every clone, so a
/// clone or drop is one reference count, not one per task controller.
/// Builders that store a context compare handles with
/// [`Self::rebind`] instead of cloning the same attempt's context per record.
#[doc(hidden)]
#[derive(Debug, Clone, Default)]
pub struct CheckpointWorkContext {
    shared: Arc<WorkShared>,
    /// Scoped by [`Self::classify`]; not shared with the enclosing context.
    recorded_failure: Option<Arc<Mutex<Option<CheckpointWorkError>>>>,
}

/// The immutable part of a context, shared by its clones. The builder
/// methods copy it on write, so a published value never changes.
///
/// Every mutation must go through `Arc::make_mut` on a context's own handle.
/// `CheckpointWorkContext::is_same` (used by `rebind`) treats pointer
/// equality as context equality, which holds only while no published value
/// is ever modified in place.
type RecordedFailureSlot = Arc<Mutex<Option<CheckpointWorkError>>>;

const FAILURE_SLOT_POOL_CAP: usize = 4;

/// Bounded inline free-list of single-owner failure slots so nested or
/// sequential [`CheckpointWorkContext::classify`] calls reuse their
/// `Arc<Mutex<Option<CheckpointWorkError>>>` allocation on the happy path
/// without sharing state with any live or escaped context clone.
struct FailureSlotPool {
    slots: Mutex<[Option<RecordedFailureSlot>; FAILURE_SLOT_POOL_CAP]>,
}

impl Default for FailureSlotPool {
    fn default() -> Self {
        Self {
            slots: Mutex::new([const { None }; FAILURE_SLOT_POOL_CAP]),
        }
    }
}

impl Clone for FailureSlotPool {
    fn clone(&self) -> Self {
        Self::default()
    }
}

impl std::fmt::Debug for FailureSlotPool {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("FailureSlotPool")
    }
}

impl FailureSlotPool {
    fn take(&self) -> RecordedFailureSlot {
        let mut slots = self
            .slots
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        for slot in slots.iter_mut() {
            if let Some(existing) = slot.take() {
                return existing;
            }
        }
        drop(slots);
        Arc::new(Mutex::new(None))
    }

    fn put(&self, slot: RecordedFailureSlot) {
        if slot.is_poisoned() || Arc::strong_count(&slot) != 1 {
            return;
        }
        let mut slots = self
            .slots
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        for entry in slots.iter_mut() {
            if entry.is_none() {
                *entry = Some(slot);
                return;
            }
        }
    }
}

#[derive(Debug, Clone, Default)]
struct WorkShared {
    task: RuntimeTaskContext,
    scheduler: Option<LocalQosScheduler>,
    /// Held by each unit that has a batch to end or progress to count.
    units: Option<Arc<UnitAccounting>>,
    /// Receives the canonical records larger than one segment (#2081).
    oversized: Option<Arc<CheckpointOversizedRecordLog>>,
    /// Records the catch-up leases whose charge ends when a store serves
    /// them (#2124); `task` reserves through it.
    served: Option<Arc<CheckpointServedCharges>>,
    /// The task's own I/O wave controller while `task` carries the
    /// group-ending wrapper of a grouped context (#2163).
    unwrapped_io: Option<Arc<dyn hawdb_core::RuntimeIoWaveController>>,
    /// Reusable failure slots scoped to individual [`CheckpointWorkContext::classify`] calls.
    failure_pool: FailureSlotPool,
}

/// What a started unit needs when it ends. Kept apart from the task so a
/// unit retains no task controller.
#[derive(Debug, Default)]
struct UnitAccounting {
    batch: Option<Arc<UnitBatch>>,
    progress: Option<Arc<AtomicU64>>,
    /// Groups consecutive builder units into one accounted unit of `batch`
    /// ([`CheckpointWorkContext::with_grouped_units`], #2163).
    group: Option<group::UnitGroup>,
}

impl Drop for UnitAccounting {
    fn drop(&mut self) {
        // No context shares this accounting any more: end a group left open
        // before the batch reference is released.
        if let (Some(group), Some(batch)) = (&mut self.group, &self.batch) {
            group.end_on_drop(self.progress.as_deref(), batch);
        }
    }
}

/// Counters of the batched local admission shared by a context and its clones.
#[doc(hidden)]
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct CheckpointUnitBatchStats {
    /// Accounted units started (admitted to a batch), including later
    /// abandoned ones. Without grouping every builder unit is one accounted
    /// unit; a grouped context charges up to [`CHECKPOINT_UNITS_PER_GROUP`]
    /// builder units as one (#2163).
    pub units: u64,
    /// Accounted units that ended successfully.
    pub finished_units: u64,
    /// Accounted units dropped without finishing, or groups with an
    /// abandoned builder unit.
    pub abandoned_units: u64,
    /// Builder units covered by the accounted units that have ended. Equals
    /// `finished_units + abandoned_units` without grouping.
    pub builder_units: u64,
    /// Scheduler admission attempts, including refused ones.
    pub admissions: u64,
    /// Scheduler refusals.
    pub refusals: u64,
    /// Monotonic clock reads taken by batch boundaries.
    pub clock_reads: u64,
}

#[derive(Debug)]
struct UnitBatch {
    scheduler: LocalQosScheduler,
    state: Mutex<UnitBatchState>,
}

#[derive(Debug, Default)]
struct UnitBatchState {
    permit: Option<LocalQosBatchPermit>,
    /// Unit observer sampled at admission (see `QosTelemetrySink::observes_units`).
    observer: Option<Arc<dyn QosTelemetrySink>>,
    /// Units started under the current permit.
    started: usize,
    /// Units started and not yet ended.
    active: usize,
    /// A unit in this batch was dropped unfinished.
    failed: bool,
    /// Release the permit as soon as no unit is active.
    closing: bool,
    stats: CheckpointUnitBatchStats,
}

/// A unit admitted to a batch by [`UnitBatch::start`].
struct StartedUnit {
    observer: Option<Arc<dyn QosTelemetrySink>>,
    /// One-based position in its batch.
    unit_in_batch: usize,
    /// This unit admitted a new batch.
    admitted: bool,
}

impl UnitBatch {
    fn new(scheduler: LocalQosScheduler) -> Self {
        Self {
            scheduler,
            state: Mutex::new(UnitBatchState::default()),
        }
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, UnitBatchState> {
        self.state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    /// Start one unit, admitting a new batch first when none is held or the
    /// held one is exhausted. Exactly one clock read serves the previous
    /// batch's completion time, the deadline and the new admission time.
    ///
    /// Units of one context (and its clones) run sequentially or nested:
    /// they share this batch's single background slot. Units of clones run
    /// in parallel would all run under that one slot, so the scheduler
    /// would account them as a single background operation.
    fn start(&self, task: &RuntimeTaskContext) -> Result<StartedUnit, CheckpointWorkError> {
        let mut state = self.lock();
        // A running batch cannot be reclaimed: nested units join it.
        let resumed = state.active > 0
            || (state.started < CHECKPOINT_UNITS_PER_ADMISSION
                && !state.closing
                && state
                    .permit
                    .as_ref()
                    .is_some_and(LocalQosBatchPermit::resume));
        if !resumed {
            let now = Instant::now();
            state.stats.clock_reads += 1;
            if let Some(permit) = state.permit.take() {
                permit.finish_with_outcome_at(!state.failed, now);
            }
            state.started = 0;
            state.failed = false;
            state.closing = false;
            state.observer = None;
            task.check_deadline_at(now)
                .map_err(CheckpointWorkError::Stopped)?;
            state.stats.admissions += 1;
            match self
                .scheduler
                .try_start_batch_at(WorkRequest::background(WorkClass::Mutation, 1), now)
            {
                Ok(permit) => state.permit = Some(permit),
                Err(admission) => {
                    state.stats.refusals += 1;
                    return Err(CheckpointWorkError::Admission(admission));
                }
            }
            state.observer = self
                .scheduler
                .telemetry_sink()
                .filter(|sink| sink.observes_units());
        }
        state.started += 1;
        state.active += 1;
        state.stats.units += 1;
        Ok(StartedUnit {
            observer: state.observer.clone(),
            unit_in_batch: state.started,
            admitted: !resumed,
        })
    }

    /// End one accounted unit covering `builder_units` builder units.
    fn end(&self, success: bool, builder_units: u64) {
        let mut state = self.lock();
        state.active -= 1;
        state.stats.builder_units += builder_units;
        if success {
            state.stats.finished_units += 1;
        } else {
            state.stats.abandoned_units += 1;
            state.failed = true;
        }
        if state.active == 0 {
            if state.failed || state.closing {
                Self::release_locked(&mut state);
            } else if let Some(permit) = &state.permit {
                permit.idle();
            }
        }
    }

    /// Release the held permit now if idle, otherwise when the last active
    /// unit ends. A later unit admits a fresh batch.
    fn close(&self, failed: bool) {
        let mut state = self.lock();
        state.failed |= failed;
        if state.active == 0 {
            Self::release_locked(&mut state);
        } else {
            state.closing = true;
        }
    }

    fn release_locked(state: &mut UnitBatchState) {
        if let Some(permit) = state.permit.take() {
            if !permit.is_reclaimed() {
                state.stats.clock_reads += 1;
            }
            permit.finish_with_outcome(!state.failed);
        }
        state.started = 0;
        state.failed = false;
        state.closing = false;
        state.observer = None;
    }
}

impl Drop for UnitBatch {
    fn drop(&mut self) {
        let state = self
            .state
            .get_mut()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if let Some(permit) = state.permit.take() {
            permit.finish_with_outcome(!state.failed);
        }
    }
}

impl CheckpointWorkContext {
    #[inline]
    pub(crate) fn task_context(&self) -> &RuntimeTaskContext {
        &self.shared.task
    }

    pub fn new(task: RuntimeTaskContext) -> Self {
        Self {
            shared: Arc::new(WorkShared {
                task,
                scheduler: None,
                units: None,
                oversized: None,
                served: None,
                unwrapped_io: None,
                failure_pool: FailureSlotPool::default(),
            }),
            recorded_failure: None,
        }
    }

    /// Reports canonical records larger than one segment to `log` (#2081).
    pub fn with_oversized_record_log(mut self, log: Arc<CheckpointOversizedRecordLog>) -> Self {
        Arc::make_mut(&mut self.shared).oversized = Some(log);
        self
    }

    /// Admits a canonical record larger than one segment before it is
    /// encoded or buffered (#2081): its payload and an exactly sized buffer,
    /// beyond what the owner's up-front floor still covers. A refusal is the
    /// governor's typed memory refusal, recorded on this context like every
    /// other; the record and the bytes it needs go to the oversized log.
    pub(crate) fn admit_oversized_record(
        &self,
        mut record: CheckpointOversizedRecord,
    ) -> Result<(), CheckpointWorkError> {
        let result = self
            .shared
            .task
            .reserve_working_memory_ahead(record.needed_bytes);
        match result {
            Ok(admitted) => record.admitted_bytes = admitted,
            Err(refusal) => record.refusal = Some(refusal),
        }
        let refusal = record.refusal;
        if let Some(log) = &self.shared.oversized {
            log.record(record);
        }
        match refusal {
            None => Ok(()),
            Some(RuntimeMemoryError::Stopped(reason)) => {
                Err(self.record_failure(CheckpointWorkError::Stopped(reason)))
            }
            Some(refusal) => Err(self.record_failure(CheckpointWorkError::Memory(refusal))),
        }
    }

    /// Records every lease this context reserves in `charges`, whose
    /// governor charge ends when a store serves the candidate's data
    /// (#2124). For a candidate's catch-up only: preparation builds the new
    /// base, whose memory is ordinary checkpoint working memory.
    pub fn with_served_charges(mut self, charges: Arc<CheckpointServedCharges>) -> Self {
        let shared = Arc::make_mut(&mut self.shared);
        shared.task = charges.attribute(shared.task.clone());
        shared.served = Some(charges);
        self
    }

    pub(crate) fn served_charges(&self) -> Option<Arc<CheckpointServedCharges>> {
        self.shared.served.clone()
    }

    /// Charge up to `per_group` consecutive builder units of this context
    /// and its clones as one accounted unit of the scheduler batch (#2163;
    /// semantics in `checkpoint/group.rs`). Only with a scheduler; every
    /// builder unit still observes cancellation. For fine-grained work such
    /// as catch-up, whose units are one value or key each.
    pub fn with_grouped_units(mut self, per_group: usize) -> Self {
        Arc::make_mut(&mut self.shared)
            .set_units(|units| units.group = Some(group::UnitGroup::new(per_group)));
        self
    }

    /// [`Self::with_grouped_units`] with another time cap and group clock.
    #[cfg(test)]
    fn with_grouped_units_clocked(
        mut self,
        per_group: usize,
        cap: std::time::Duration,
        clock: Arc<dyn group::GroupClock>,
    ) -> Self {
        Arc::make_mut(&mut self.shared).set_units(|units| {
            units.group = Some(group::UnitGroup::with_clock(per_group, cap, clock))
        });
        self
    }

    pub fn with_scheduler(mut self, scheduler: LocalQosScheduler) -> Self {
        let batch = Some(Arc::new(UnitBatch::new(scheduler.clone())));
        let shared = Arc::make_mut(&mut self.shared);
        shared.scheduler = Some(scheduler);
        shared.set_units(|units| units.batch = batch);
        self
    }

    /// End the current local admission batch. The permit is released now
    /// when no unit is active, otherwise when the last active unit ends.
    /// Owners call this before they wait or park outside builder work.
    pub fn release_unit_batch(&self) {
        self.end_unit_batch(false);
    }

    /// [`Self::release_unit_batch`] after the owner's operation ended, ending
    /// an open unit group abandoned when the operation `failed` (#2163).
    pub(crate) fn end_unit_batch(&self, failed: bool) {
        if let Some(batch) = self.batch() {
            self.end_group(batch, failed);
            batch.close(false);
        }
    }

    /// End an open unit group before its batch is released.
    #[inline]
    fn end_group(&self, batch: &UnitBatch, failed: bool) {
        if let Some(units) = &self.shared.units
            && let Some(group) = &units.group
        {
            group.end(units.progress.as_deref(), batch, failed);
        }
    }

    /// Admission counters shared by this context and its clones.
    pub fn unit_batch_stats(&self) -> CheckpointUnitBatchStats {
        self.batch()
            .map(|batch| batch.lock().stats)
            .unwrap_or_default()
    }

    /// Observes completed builder units without counting failed admission or
    /// classification alone as progress. This does not reserve any resources.
    pub fn with_progress_counter(mut self, progress: Arc<AtomicU64>) -> Self {
        Arc::make_mut(&mut self.shared).set_units(|units| units.progress = Some(progress));
        self
    }

    /// Whether `other` is this same context: the same shared handle and the
    /// same classification scope. Such contexts are interchangeable, because
    /// a context's shared part never changes after it is built.
    #[inline]
    pub(crate) fn is_same(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.shared, &other.shared)
            && match (&self.recorded_failure, &other.recorded_failure) {
                (None, None) => true,
                (Some(left), Some(right)) => Arc::ptr_eq(left, right),
                _ => false,
            }
    }

    /// Store `work` in a builder field unless the field already holds this
    /// same context. Retained builders are re-bound to the caller's context
    /// before every record or attempt; within one attempt that is the same
    /// context, so the common case costs one pointer comparison (#1651).
    #[inline]
    pub(crate) fn rebind(&mut self, work: &Self) {
        if !self.is_same(work) {
            #[cfg(test)]
            tests::REBINDS.with(|rebinds| rebinds.set(rebinds.get() + 1));
            *self = work.clone();
        }
    }

    /// A distinct handle over the same task, scheduler, batch and progress:
    /// what every per-record clone produced before #1651. Tests use it to
    /// force the re-binding path and compare its counts with the shared one.
    #[cfg(test)]
    pub(crate) fn fork_handle(&self) -> Self {
        Self {
            shared: Arc::new((*self.shared).clone()),
            recorded_failure: self.recorded_failure.clone(),
        }
    }

    #[inline]
    fn batch(&self) -> Option<&Arc<UnitBatch>> {
        self.shared.units.as_ref()?.batch.as_ref()
    }

    pub(crate) fn scheduler(&self) -> Option<LocalQosScheduler> {
        self.shared.scheduler.clone()
    }

    pub(crate) fn memory_ceiling(&self) -> u64 {
        self.shared
            .task
            .memory_reservation()
            .map_or(u64::MAX, |reservation| reservation.memory_bytes())
    }

    #[inline]
    pub fn checkpoint(&self) -> Result<(), CheckpointWorkError> {
        self.shared
            .task
            .checkpoint()
            .map_err(CheckpointWorkError::Stopped)
            .map_err(|error| self.record_failure(error))
    }

    /// Preserve typed work failures through an existing codec's string errors.
    /// Ordinary operation errors retain their original diagnostic and class.
    #[doc(hidden)]
    pub fn classify<T, E>(
        &self,
        operation: impl FnOnce(&Self) -> Result<T, E>,
    ) -> Result<T, CheckpointOperationError<E>> {
        let unit = self.start_unit().map_err(CheckpointOperationError::Work)?;
        let recorded = self.shared.failure_pool.take();
        let mut scoped = self.clone();
        scoped.recorded_failure = Some(recorded.clone());
        unit.finish_without_progress();
        let result = operation(&scoped);
        drop(scoped);
        let failure = recorded
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .take();
        self.shared.failure_pool.put(recorded);
        // A classified operation is the owner's admission scope: never let
        // its batch outlive it, whatever clones the operation retained. A
        // unit group ends abandoned when the operation failed (#2163).
        self.end_unit_batch(failure.is_some() || result.is_err());
        match failure {
            Some(error) => Err(CheckpointOperationError::Work(self.record_failure(error))),
            None => result.map_err(CheckpointOperationError::Operation),
        }
    }

    /// Preserve a provider failure, including cleanup failures, in the active work scope.
    #[cold]
    pub fn record_failure(&self, error: CheckpointWorkError) -> CheckpointWorkError {
        if let Some(recorded) = &self.recorded_failure {
            let mut first = recorded
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            if first.is_none() {
                *first = Some(error.clone());
            }
        }
        error
    }

    /// Start one bounded unit. Without a scheduler this is inlined into the
    /// builder: a cancellation (and deadline) check plus, with a progress
    /// counter, one reference count (#1651).
    #[inline]
    pub(crate) fn start_unit(&self) -> Result<CheckpointWorkUnit, CheckpointWorkError> {
        if let Some(units) = &self.shared.units
            && let Some(batch) = &units.batch
        {
            return match &units.group {
                Some(group) => self.start_grouped_unit(units, group, batch),
                None => self.start_batched_unit(batch),
            };
        }
        self.checkpoint()?;
        Ok(CheckpointWorkUnit {
            // Only a progress counter needs the unit to hold anything.
            accounting: self.shared.units.clone(),
            observer: None,
            grouped: false,
        })
    }

    /// A builder unit of a grouped context: a cancellation check, one
    /// compare-exchange while its group is open and not full, and one
    /// reference to the accounting (#2163). The unit is live in its group
    /// until it ends; the group's accounted unit is ended by the group.
    #[inline]
    fn start_grouped_unit(
        &self,
        units: &UnitAccounting,
        group: &group::UnitGroup,
        batch: &Arc<UnitBatch>,
    ) -> Result<CheckpointWorkUnit, CheckpointWorkError> {
        if let Err(reason) = self.shared.task.check_cancellation() {
            // Do not keep the group's accounted unit or an idle permit for a
            // stopped task. Its completed units succeeded.
            self.end_group(batch, false);
            batch.close(false);
            return Err(self.record_failure(CheckpointWorkError::Stopped(reason)));
        }
        if !group.try_join() {
            self.start_group(units, group, batch)?;
        }
        Ok(CheckpointWorkUnit {
            accounting: self.shared.units.clone(),
            observer: None,
            grouped: true,
        })
    }

    /// End the full group, if any, and open the next one with this builder
    /// unit, starting its accounted unit on the batch. Live units of the
    /// previous group move to the new one, whose accounted unit starts
    /// before the previous one ends.
    #[inline(never)]
    fn start_group(
        &self,
        units: &UnitAccounting,
        group: &group::UnitGroup,
        batch: &Arc<UnitBatch>,
    ) -> Result<(), CheckpointWorkError> {
        let (held, handover) = match group.slow_start(units.progress.as_deref(), batch) {
            group::SlowStart::Joined => return Ok(()),
            group::SlowStart::Open { held, handover } => (held, handover),
        };
        // The deadline is observed at every group, not only at every batch
        // of groups: one clock read per group, and only for a task that has
        // a deadline (#2163).
        let task = &self.shared.task;
        if task.deadline().is_some()
            && let Err(reason) = task.check_deadline_at(Instant::now())
        {
            drop(held);
            batch.close(false);
            return Err(self.record_failure(CheckpointWorkError::Stopped(reason)));
        }
        let mut accounted = self.start_batched_unit(batch)?;
        // The group now holds the accounted unit and ends it.
        accounted.accounting = None;
        group.open(
            held,
            accounted.observer.take(),
            handover,
            units.progress.as_deref(),
            batch,
        );
        Ok(())
    }

    #[inline(never)]
    fn start_batched_unit(
        &self,
        batch: &Arc<UnitBatch>,
    ) -> Result<CheckpointWorkUnit, CheckpointWorkError> {
        let task = &self.shared.task;
        if let Err(reason) = task.check_cancellation() {
            // Do not keep an idle permit for a stopped task. Its completed
            // units succeeded; an active unit's drop marks the batch failed.
            batch.close(false);
            return Err(self.record_failure(CheckpointWorkError::Stopped(reason)));
        }
        let StartedUnit {
            observer,
            unit_in_batch,
            admitted,
        } = match batch.start(task) {
            Ok(started) => started,
            Err(error) => return Err(self.record_failure(error)),
        };
        let unit = CheckpointWorkUnit {
            accounting: self.shared.units.clone(),
            observer: observer.map(|observer| (observer, unit_in_batch)),
            grouped: false,
        };
        if let Some((observer, unit_in_batch)) = &unit.observer {
            observer.record_qos_unit(QosUnitEvent {
                phase: QosUnitPhase::Started,
                class: WorkClass::Mutation,
                unit_in_batch: *unit_in_batch,
            });
        }
        // An admission or unit telemetry callback can cancel while the unit
        // is being started. Dropping the unit marks the batch failed.
        if admitted || unit.observer.is_some() {
            task.check_cancellation()
                .map_err(CheckpointWorkError::Stopped)
                .map_err(|error| self.record_failure(error))?;
        }
        Ok(unit)
    }

    /// Ordinary iterator callbacks keep their original consumer admission.
    /// Controlled readers own real fetch units/waves; consumers admit only
    /// after fetching so one-unit/one-wave reservations remain usable.
    pub(crate) fn next_input<I: Iterator>(
        &self,
        input: &mut I,
        source_admits: bool,
    ) -> Result<(Option<I::Item>, CheckpointWorkUnit), CheckpointWorkError> {
        self.checkpoint()?;
        if source_admits {
            let item = input.next();
            let unit = self.start_unit()?;
            Ok((item, unit))
        } else {
            let unit = self.start_unit()?;
            let item = {
                let _wave = self.io_wave()?;
                input.next()
            };
            Ok((item, unit))
        }
    }

    pub(crate) fn io_wave(
        &self,
    ) -> Result<Option<Box<dyn RuntimeIoWavePermit>>, CheckpointWorkError> {
        self.shared
            .task
            .acquire_io_wave(NonZeroUsize::MIN)
            .map_err(CheckpointWorkError::Io)
            .map_err(|error| self.record_failure(error))
    }

    /// [`Self::reserve_memory`] without recording a refusal on the context,
    /// for an optional larger reservation that falls back to the exact one.
    pub(crate) fn try_reserve_memory_unrecorded(
        &self,
        bytes: usize,
    ) -> Option<Option<Box<dyn RuntimeMemoryPermit>>> {
        self.shared
            .task
            .reserve_working_memory(u64::try_from(bytes).ok()?)
            .ok()
    }

    /// Admit backend-owned memory before allocation. Keep the returned permit
    /// until after physical release. `None` means no host controller is attached;
    /// cancellation and any configured task ceiling are still checked.
    /// Refusals retain their typed cause and are recorded on this checkpoint.
    pub fn reserve_memory(
        &self,
        bytes: usize,
    ) -> Result<Option<Box<dyn RuntimeMemoryPermit>>, CheckpointWorkError> {
        let bytes = u64::try_from(bytes).map_err(|_| {
            CheckpointWorkError::Memory(RuntimeMemoryError::ReservationExceeded {
                requested_bytes: u64::MAX,
                available_bytes: 0,
            })
        })?;
        self.shared
            .task
            .reserve_working_memory(bytes)
            .map_err(CheckpointWorkError::Memory)
            .map_err(|error| self.record_failure(error))
    }

    /// Hash a borrowed metadata buffer in bounded units without copying it.
    pub(crate) fn integrity(
        &self,
        bytes: &[u8],
    ) -> Result<hawdb_integrity::IntegrityDigest, CheckpointWorkError> {
        let mut hasher = hawdb_integrity::IntegrityHasher::new();
        for block in bytes.chunks(64 * 1024) {
            let unit = self.start_unit()?;
            hasher.update(block);
            unit.finish();
        }
        self.checkpoint()?;
        Ok(hasher.finish())
    }

    /// Existing text envelopes use CRC32C, without a SHA-256 field.
    pub(crate) fn checksum(&self, bytes: &[u8]) -> Result<u64, CheckpointWorkError> {
        let mut hasher = hawdb_integrity::Crc32cHasher::new();
        for block in bytes.chunks(64 * 1024) {
            let unit = self.start_unit()?;
            hasher.update(block);
            unit.finish();
        }
        self.checkpoint()?;
        Ok(hasher.finish())
    }

    /// Copy into immutable shared ownership, retaining admitted exact byte
    /// capacity and the shared cell through the last clone. Initialization
    /// uses bounded units and does not detach the allocation from its lease.
    pub(crate) fn arc_bytes(
        &self,
        bytes: &[u8],
    ) -> Result<CheckpointSharedBytes, CheckpointWorkError> {
        CheckpointSharedBytes::copy(bytes, self)
    }
}

impl WorkShared {
    /// Replace the unit accounting with an edited copy. Units already
    /// started keep the accounting they were started with.
    fn set_units(&mut self, edit: impl FnOnce(&mut UnitAccounting)) {
        let mut units = UnitAccounting::default();
        if let Some(current) = &self.units {
            units.batch = current.batch.clone();
            units.progress = current.progress.clone();
            // The configuration only: a group open on the current accounting
            // stays there and is ended by its own units or owner.
            units.group = current.group.as_ref().map(group::UnitGroup::fresh);
        }
        edit(&mut units);
        self.units = (units.batch.is_some() || units.progress.is_some() || units.group.is_some())
            .then(|| Arc::new(units));
        self.wrap_io_waves();
    }

    /// A grouped context ends its open unit group before every I/O wave
    /// (#2163): the wave may wait for an I/O slot, and the I/O it covers may
    /// block, so no group keeps the local QoS slot through either. Rebuilt
    /// whenever the accounting is replaced, around the task's own controller.
    fn wrap_io_waves(&mut self) {
        let grouped = self
            .units
            .as_ref()
            .filter(|units| units.group.is_some() && units.batch.is_some());
        let inner = self
            .unwrapped_io
            .clone()
            .or_else(|| self.task.io_wave_controller().cloned());
        let Some(inner) = inner else {
            return;
        };
        match grouped {
            Some(units) => {
                self.task = self.task.clone().with_io_wave_controller(Arc::new(
                    group::GroupEndingIoWaves::new(inner.clone(), Arc::downgrade(units)),
                ));
                self.unwrapped_io = Some(inner);
            }
            None => {
                if let Some(inner) = self.unwrapped_io.take() {
                    self.task = self.task.clone().with_io_wave_controller(inner);
                }
            }
        }
    }
}

/// One bounded builder unit. Finishing it counts progress; dropping it
/// unfinished marks its admission batch failed and releases that batch as
/// soon as no other unit is active. It holds one reference to its context's
/// unit accounting, or nothing when there is neither batch nor progress.
/// A builder unit of a grouped context is live in its group until it ends:
/// its group's accounted unit is held while it runs and ends with the group;
/// its progress is published, and its abandonment fails the group, when the
/// group ends (#2163).
pub(crate) struct CheckpointWorkUnit {
    accounting: Option<Arc<UnitAccounting>>,
    observer: Option<(Arc<dyn QosTelemetrySink>, usize)>,
    grouped: bool,
}

impl CheckpointWorkUnit {
    #[inline]
    pub(crate) fn finish(mut self) {
        if self.grouped {
            self.end_grouped(true, true);
            return;
        }
        if let Some(progress) = self
            .accounting
            .as_ref()
            .and_then(|units| units.progress.as_ref())
        {
            progress.fetch_add(1, Ordering::Relaxed);
        }
        self.end(true);
    }

    fn finish_without_progress(mut self) {
        if self.grouped {
            self.end_grouped(true, false);
            return;
        }
        self.end(true);
    }

    /// Inlined, so ending or dropping a unit that holds nothing is one test.
    #[inline]
    fn end(&mut self, success: bool) {
        if self.grouped {
            self.end_grouped(success, false);
        } else if let Some(accounting) = self.accounting.take() {
            self.end_accounted(accounting, success);
        }
    }

    #[inline]
    fn end_grouped(&mut self, success: bool, counted: bool) {
        if let Some(accounting) = self.accounting.take()
            && let (Some(group), Some(batch)) = (&accounting.group, &accounting.batch)
        {
            group.unit_ended(success, counted, accounting.progress.as_deref(), batch);
        }
    }

    #[inline(never)]
    fn end_accounted(&mut self, accounting: Arc<UnitAccounting>, success: bool) {
        let Some(batch) = &accounting.batch else {
            return;
        };
        batch.end(success, 1);
        if let Some((observer, unit_in_batch)) = self.observer.take() {
            observer.record_qos_unit(QosUnitEvent {
                phase: if success {
                    QosUnitPhase::Finished
                } else {
                    QosUnitPhase::Abandoned
                },
                class: WorkClass::Mutation,
                unit_in_batch,
            });
        }
    }
}

impl Drop for CheckpointWorkUnit {
    #[inline]
    fn drop(&mut self) {
        self.end(false);
    }
}

#[doc(hidden)]
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CheckpointWorkError {
    Stopped(RuntimeCancellationReason),
    Admission(QosAdmission),
    Io(RuntimeIoWaveError),
    Memory(RuntimeMemoryError),
    FileDescriptors(hawdb_core::error::FileDescriptorError),
    Contended(&'static str),
    Allocation { bytes: u64, reason: String },
}

#[doc(hidden)]
#[derive(Debug)]
pub enum CheckpointOperationError<E> {
    Work(CheckpointWorkError),
    Operation(E),
}

impl<E> From<E> for CheckpointOperationError<E> {
    fn from(error: E) -> Self {
        Self::Operation(error)
    }
}

impl Display for CheckpointWorkError {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Stopped(reason) => write!(formatter, "checkpoint build stopped: {reason}"),
            Self::Admission(reason) => {
                write!(formatter, "checkpoint unit admission deferred: {reason:?}")
            }
            Self::Io(error) => write!(formatter, "checkpoint build I/O stopped: {error}"),
            Self::Memory(error) => {
                write!(formatter, "checkpoint memory admission deferred: {error}")
            }
            Self::FileDescriptors(error) => {
                write!(
                    formatter,
                    "checkpoint descriptor admission deferred: {error}"
                )
            }
            Self::Contended(resource) => {
                write!(formatter, "checkpoint resource is busy: {resource}")
            }
            Self::Allocation { bytes, reason } => write!(
                formatter,
                "checkpoint allocation of {bytes} bytes failed: {reason}"
            ),
        }
    }
}

impl Error for CheckpointWorkError {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        match self {
            Self::Stopped(reason) => Some(reason),
            Self::Io(error) => Some(error),
            Self::Admission(_) => None,
            Self::Memory(error) => Some(error),
            Self::FileDescriptors(error) => Some(error),
            Self::Contended(_) => None,
            Self::Allocation { .. } => None,
        }
    }
}

impl CheckpointWorkError {
    /// The cancellation/deadline reason carried by this work refusal, if any.
    ///
    /// Checkpoint callers use this before flattening an internal work error
    /// into an admission message. Keeping the reason typed lets the public
    /// boundary distinguish a stopped task from a capacity refusal.
    pub(crate) const fn stop_reason(&self) -> Option<RuntimeCancellationReason> {
        match self {
            Self::Stopped(reason)
            | Self::Io(RuntimeIoWaveError::Stopped(reason))
            | Self::Memory(RuntimeMemoryError::Stopped(reason)) => Some(*reason),
            Self::Admission(_)
            | Self::Io(_)
            | Self::Memory(_)
            | Self::FileDescriptors(_)
            | Self::Contended(_)
            | Self::Allocation { .. } => None,
        }
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use hawdb_core::{RuntimeCancellationToken, RuntimeIoWaveController};
    use hawdb_qos::{QosTelemetryEvent, QosTelemetryOutcome, QosTelemetryPhase, QosTelemetrySink};
    use std::cell::Cell;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Arc;

    thread_local! {
        /// Builder fields actually re-bound to another context by
        /// [`CheckpointWorkContext::rebind`] on this thread (#1651).
        pub(crate) static REBINDS: Cell<u64> = const { Cell::new(0) };
    }

    pub(crate) fn rebinds() -> u64 {
        REBINDS.with(Cell::get)
    }

    #[test]
    fn progress_counts_completed_work_but_not_classification_denial_or_abandonment() {
        let progress = Arc::new(AtomicU64::new(0));
        let scheduler = LocalQosScheduler::new(hawdb_qos::LocalQosPolicy {
            max_background_operations: Some(1),
            max_total_background_operations: Some(1),
            ..Default::default()
        });
        let work = CheckpointWorkContext::default()
            .with_scheduler(scheduler.clone())
            .with_progress_counter(progress.clone());
        work.classify(|_| Ok::<_, ()>(())).unwrap();
        assert_eq!(progress.load(Ordering::Relaxed), 0);
        drop(work.start_unit().unwrap());
        assert_eq!(progress.load(Ordering::Relaxed), 0);
        let occupied = scheduler
            .try_start(WorkRequest::background(WorkClass::Mutation, 1))
            .unwrap();
        assert!(matches!(
            work.start_unit(),
            Err(CheckpointWorkError::Admission(_))
        ));
        assert_eq!(progress.load(Ordering::Relaxed), 0);
        drop(occupied);
        work.start_unit().unwrap().finish();
        assert_eq!(progress.load(Ordering::Relaxed), 1);
        assert_eq!(Arc::strong_count(&progress), 2);
        drop(work);
        assert_eq!(Arc::strong_count(&progress), 1);
    }

    #[test]
    fn classify_reuses_failure_slot_and_preserves_first_error_isolation() {
        let work = CheckpointWorkContext::default();
        let mut first_ptr = 0usize;
        let mut second_ptr = 0usize;
        work.classify(|scoped| -> Result<(), ()> {
            let slot = scoped
                .recorded_failure
                .as_ref()
                .expect("classify installs failure slot");
            first_ptr = Arc::as_ptr(slot) as usize;
            Ok(())
        })
        .unwrap();
        work.classify(|scoped| -> Result<(), ()> {
            let slot = scoped
                .recorded_failure
                .as_ref()
                .expect("classify installs failure slot");
            second_ptr = Arc::as_ptr(slot) as usize;
            Ok(())
        })
        .unwrap();
        assert_eq!(first_ptr, second_ptr, "sequential classify must reuse slot");

        // Nested classify records its first failure independently and propagates it outward.
        let nested_err = work
            .classify(|outer| -> Result<(), ()> {
                let inner_res = outer.classify(|inner| -> Result<(), ()> {
                    let first = CheckpointWorkError::Allocation {
                        bytes: 16,
                        reason: "first".into(),
                    };
                    let second = CheckpointWorkError::Allocation {
                        bytes: 32,
                        reason: "second".into(),
                    };
                    inner.record_failure(first);
                    inner.record_failure(second);
                    Err(())
                });
                assert!(matches!(
                    inner_res,
                    Err(CheckpointOperationError::Work(
                        CheckpointWorkError::Allocation { bytes: 16, .. }
                    ))
                ));
                Ok(())
            })
            .expect_err("inner failure must propagate to outer classify");
        assert!(matches!(
            nested_err,
            CheckpointOperationError::Work(CheckpointWorkError::Allocation { bytes: 16, .. })
        ));

        // Subsequent classify starts clean.
        work.classify(|scoped| -> Result<(), ()> {
            let slot = scoped.recorded_failure.as_ref().unwrap();
            assert!(slot.lock().unwrap().is_none());
            Ok(())
        })
        .unwrap();

        // An escaped clone prevents slot recycling so future classify calls never alias it.
        let mut escaped = None;
        work.classify(|scoped| -> Result<(), ()> {
            escaped = Some(scoped.clone());
            Ok(())
        })
        .unwrap();
        let escaped_ctx = escaped.unwrap();
        let escaped_ptr = Arc::as_ptr(escaped_ctx.recorded_failure.as_ref().unwrap()) as usize;
        let mut after_escape_ptr = 0usize;
        work.classify(|scoped| -> Result<(), ()> {
            after_escape_ptr = Arc::as_ptr(scoped.recorded_failure.as_ref().unwrap()) as usize;
            scoped.record_failure(CheckpointWorkError::Allocation {
                bytes: 64,
                reason: "after-escape".into(),
            });
            Err(())
        })
        .expect_err("after-escape failure");
        assert_ne!(
            escaped_ptr, after_escape_ptr,
            "escaped clone must prevent slot recycling"
        );
        assert!(escaped_ctx
            .recorded_failure
            .as_ref()
            .unwrap()
            .lock()
            .unwrap()
            .is_none());
    }

    /// Observes both batched admissions (`active_units`, `peak_units`,
    /// `admissions`) and the individual units they cover (`started`,
    /// `completed`). `completed` counts every ended unit, as the former
    /// per-unit permit completion did, and drives `cancel_after`.
    #[derive(Debug, Default)]
    pub(crate) struct CheckpointWorkProbe {
        pub(crate) cancellation: RuntimeCancellationToken,
        pub(crate) completed: AtomicUsize,
        pub(crate) started: AtomicUsize,
        pub(crate) admissions: AtomicUsize,
        pub(crate) active_units: AtomicUsize,
        pub(crate) peak_units: AtomicUsize,
        pub(crate) io_waves: AtomicUsize,
        pub(crate) active_io: Arc<AtomicUsize>,
        pub(crate) cancel_after: AtomicUsize,
        pub(crate) cancel_on_io_wave: AtomicUsize,
    }

    impl CheckpointWorkProbe {
        pub(crate) fn context(
            self: &Arc<Self>,
            scheduler: LocalQosScheduler,
        ) -> CheckpointWorkContext {
            scheduler.set_telemetry_sink(Some(self.clone()));
            let task = RuntimeTaskContext::without_deadline(self.cancellation.clone())
                .with_io_wave_controller(self.clone());
            CheckpointWorkContext::new(task).with_scheduler(scheduler)
        }

        /// No unit or I/O wave is active and no local operation is charged.
        /// An idle batch of a live context is not running work and is not
        /// visible in the scheduler state.
        pub(crate) fn assert_released(&self, scheduler: &LocalQosScheduler) {
            assert_eq!(
                self.started.load(Ordering::SeqCst),
                self.completed.load(Ordering::SeqCst),
                "a checkpoint unit is still active"
            );
            assert_eq!(self.active_io.load(Ordering::SeqCst), 0);
            assert_eq!(scheduler.state().running_background_operations, 0);
        }
    }

    impl QosTelemetrySink for CheckpointWorkProbe {
        fn record_qos(&self, event: QosTelemetryEvent) {
            assert_eq!(event.estimated_operations, 1);
            match (event.phase, event.outcome) {
                (QosTelemetryPhase::Admission, QosTelemetryOutcome::Admitted) => {
                    self.admissions.fetch_add(1, Ordering::SeqCst);
                    let active = self.active_units.fetch_add(1, Ordering::SeqCst) + 1;
                    self.peak_units.fetch_max(active, Ordering::SeqCst);
                }
                (QosTelemetryPhase::Completion, _) => {
                    // A batch admitted before this sink was installed can
                    // complete under it.
                    let _ = self.active_units.try_update(
                        Ordering::SeqCst,
                        Ordering::SeqCst,
                        |active| active.checked_sub(1),
                    );
                }
                _ => {}
            }
        }

        fn observes_units(&self) -> bool {
            true
        }

        fn record_qos_unit(&self, event: QosUnitEvent) {
            assert!(event.unit_in_batch >= 1);
            if event.phase == QosUnitPhase::Started {
                self.started.fetch_add(1, Ordering::SeqCst);
                return;
            }
            let completed = self.completed.fetch_add(1, Ordering::SeqCst) + 1;
            let limit = self.cancel_after.load(Ordering::SeqCst);
            if limit > 0 && completed >= limit {
                self.cancellation.cancel();
            }
        }
    }

    #[derive(Debug)]
    struct IoLease(Arc<AtomicUsize>);

    impl Drop for IoLease {
        fn drop(&mut self) {
            assert_eq!(self.0.fetch_sub(1, Ordering::SeqCst), 1);
        }
    }

    impl RuntimeIoWaveController for CheckpointWorkProbe {
        fn acquire(
            &self,
            slots: NonZeroUsize,
            task: &RuntimeTaskContext,
        ) -> Result<Box<dyn RuntimeIoWavePermit>, RuntimeIoWaveError> {
            assert_eq!(slots, NonZeroUsize::MIN);
            task.checkpoint().map_err(RuntimeIoWaveError::Stopped)?;
            let wave = self.io_waves.fetch_add(1, Ordering::SeqCst) + 1;
            if self.cancel_on_io_wave.load(Ordering::SeqCst) == wave {
                self.cancellation.cancel();
                task.checkpoint().map_err(RuntimeIoWaveError::Stopped)?;
            }
            assert_eq!(
                self.active_io.fetch_add(1, Ordering::SeqCst),
                0,
                "a builder must release its wave before another builder acquires one"
            );
            Ok(Box::new(IoLease(self.active_io.clone())))
        }

        fn try_acquire(
            &self,
            slots: NonZeroUsize,
            task: &RuntimeTaskContext,
        ) -> Result<Option<Box<dyn RuntimeIoWavePermit>>, RuntimeIoWaveError> {
            task.checkpoint().map_err(RuntimeIoWaveError::Stopped)?;
            if self.active_io.load(Ordering::SeqCst) > 0 {
                Ok(None)
            } else {
                self.acquire(slots, task).map(Some)
            }
        }
    }
}

#[cfg(test)]
mod batch_tests;

mod decode;
pub(crate) use decode::{
    allocation as checkpoint_decode_allocation, CheckpointDecodeContext, CheckpointVectorPush,
};

mod text;
#[doc(hidden)]
pub use text::CheckpointText;

pub(crate) fn decode_vector(
    encoded: Vec<u8>,
    work: Option<&CheckpointWorkContext>,
) -> hawdb_core::Result<hawdb_core::Vector> {
    hawdb_core::Vector::from_encoded_with_work(
        encoded,
        || vector_unit(work),
        |unit| finish_vector_unit(unit, work),
        |error| hawdb_core::HawDBError::Storage(error.to_string()),
    )
}

pub(crate) fn validate_vector<'a>(
    encoded: &'a [u8],
    work: Option<&CheckpointWorkContext>,
) -> hawdb_core::Result<hawdb_core::VectorRef<'a>> {
    hawdb_core::VectorRef::from_encoded_with_work(
        encoded,
        || vector_unit(work),
        |unit| finish_vector_unit(unit, work),
        |error| hawdb_core::HawDBError::Storage(error.to_string()),
    )
}

fn vector_unit(
    work: Option<&CheckpointWorkContext>,
) -> hawdb_core::Result<Option<CheckpointWorkUnit>> {
    work.map(CheckpointWorkContext::start_unit)
        .transpose()
        .map_err(hawdb_core::HawDBError::from_storage_error)
}

fn finish_vector_unit(
    unit: Option<CheckpointWorkUnit>,
    work: Option<&CheckpointWorkContext>,
) -> hawdb_core::Result<()> {
    if let Some(unit) = unit {
        unit.finish();
    }
    if let Some(work) = work {
        work.checkpoint()
            .map_err(hawdb_core::HawDBError::from_storage_error)?;
    }
    Ok(())
}
