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

//! Governor memory admission of caller-requested (explicit) checkpoint,
//! backup and compaction work (#2070).
//!
//! The automatic checkpoint owner admits Background maintenance with a memory
//! controller. Explicit work is admitted the same way but at Foreground
//! priority: a small fixed owner charge, the planner's estimate as the
//! incremental working ceiling, and every checkpoint allocation charged as it
//! is created. An up-front refusal, including one after the caller's admission
//! wait ends, is the typed retryable `RuntimeAdmissionRefused`; a charge
//! refused partway through is `ResourceBudgetExceeded`. Neither poisons.

use super::{CheckpointOperationError, CheckpointWorkContext, CheckpointWorkError};
use hawdb_core::{HawDBError, RuntimeAdmissionWait, RuntimeTaskContext, RuntimeWorkPriority};
use hawdb_qos::{RuntimeGovernor, RuntimeMaintenanceWork};

/// The fixed controller charge of an explicit checkpoint owner, as for the
/// automatic owner: shared control structures only.
pub const EXPLICIT_CHECKPOINT_OWNER_MEMORY_BYTES: u64 = 64 * 1024;

/// The checkpoint working-memory floor an explicit checkpoint, backup or
/// compaction reserves up front, owner charge included (#2081, #2070): the
/// same floor the automatic owner reserves for each round
/// (`hawdb::CHECKPOINT_WORKING_MEMORY_FLOOR_BYTES`). Explicit work is refused
/// at once, non-retryably, when the governor's memory capacity is below it.
pub const EXPLICIT_CHECKPOINT_WORKING_MEMORY_FLOOR_BYTES: u64 = {
    let derived = crate::canonical::CanonicalCheckpointWriterFloor::DEFAULT.total()
        + EXPLICIT_CHECKPOINT_OWNER_MEMORY_BYTES;
    if derived > 64 * 1024 * 1024 {
        derived
    } else {
        64 * 1024 * 1024
    }
};

/// The part of [`EXPLICIT_CHECKPOINT_WORKING_MEMORY_FLOOR_BYTES`] reserved
/// beside the owner's fixed charge.
pub const EXPLICIT_CHECKPOINT_FLOOR_BEYOND_OWNER_BYTES: u64 =
    EXPLICIT_CHECKPOINT_WORKING_MEMORY_FLOOR_BYTES - EXPLICIT_CHECKPOINT_OWNER_MEMORY_BYTES;

/// The planning scan's fixed charge and working ceiling. Planning keeps only
/// scalar totals, admitted in bounded units.
pub const EXPLICIT_CHECKPOINT_PLANNING_MEMORY_BYTES: u64 = 64 * 1024;

/// The admission wait of explicit maintenance under `task`: the caller's
/// policy when set (an explicit `Refuse` refuses at once), otherwise the
/// shared default wait of [`hawdb_core::DEFAULT_MAINTENANCE_ADMISSION_WAIT`].
/// Resolve this once per call so every admission of the call shares one
/// deadline.
pub fn explicit_maintenance_wait(task: &RuntimeTaskContext) -> RuntimeAdmissionWait {
    task.admission_wait_or_default(hawdb_core::DEFAULT_MAINTENANCE_ADMISSION_WAIT)
}

/// Admits explicit maintenance as Foreground (lowered by the task's admission
/// priority) Maintenance with a memory controller: `owner_memory_bytes` and
/// `floor_bytes` up front, together, and `working_ceiling_bytes` as the
/// incremental allocation ceiling. Its one I/O slot is reserved by the
/// admission for the whole operation (task-scoped), so a held I/O slot is
/// waited for here under `wait` and refused retryably as `io_saturated`
/// when the wait ends; the operation's I/O waves never wait on the governor
/// after the caller suspended the automatic owner or took a store lock.
/// When the owner charge plus the floor exceed the governor's memory
/// capacity it is refused at once with a non-retryable
/// `RuntimeAdmissionRefused`. Callers must not hold a lock that a permit
/// holder needs while this waits.
pub fn admit_explicit_maintenance(
    governor: &RuntimeGovernor,
    owner_memory_bytes: u64,
    floor_bytes: u64,
    working_ceiling_bytes: u64,
    blocking: bool,
    task: &RuntimeTaskContext,
    wait: RuntimeAdmissionWait,
) -> hawdb_core::Result<RuntimeMaintenanceWork> {
    let priority = RuntimeWorkPriority::Foreground.lowered_by(task.admission_priority());
    governor
        .admit_incremental_maintenance_with_floor_waiting(
            priority,
            owner_memory_bytes,
            floor_bytes,
            working_ceiling_bytes,
            1,
            blocking,
            task.clone(),
            wait,
        )
        .map_err(HawDBError::from)
}

/// The immediate, non-retryable refusal of an explicit checkpoint owner of
/// `owner_memory_bytes` on `governor`: the owner charge plus the checkpoint
/// working-memory floor exceed its memory capacity, so it can never be
/// admitted (#2070). Checked before planning, so nothing is admitted or held.
pub fn explicit_checkpoint_floor_refusal(
    governor: &RuntimeGovernor,
    owner_memory_bytes: u64,
) -> Option<HawDBError> {
    governor
        .maintenance_floor_refusal(
            owner_memory_bytes,
            EXPLICIT_CHECKPOINT_FLOOR_BEYOND_OWNER_BYTES,
        )
        .map(HawDBError::from)
}

/// An admitted explicit checkpoint owner (#2070): the Foreground maintenance
/// admission and the working ceiling planned before it was admitted.
#[derive(Debug)]
pub struct ExplicitCheckpointAdmission {
    owner: RuntimeMaintenanceWork,
    planned_ceiling_bytes: u64,
    ceiling_raises: u64,
}

impl ExplicitCheckpointAdmission {
    pub(crate) fn new(owner: RuntimeMaintenanceWork, planned_ceiling_bytes: u64) -> Self {
        Self {
            owner,
            planned_ceiling_bytes,
            ceiling_raises: 0,
        }
    }

    /// The owner's current admitted task. Take it again after a raise.
    pub fn task(&self) -> RuntimeTaskContext {
        explicit_work_task(&self.owner)
    }

    /// A checkpoint work context charging the owner's current task.
    pub fn work(&self) -> CheckpointWorkContext {
        CheckpointWorkContext::new(self.task())
    }

    /// Raises the owner's working ceiling to `bytes` (never lowers it), with
    /// no new admission. Returns whether it changed.
    pub fn raise_working_ceiling(&mut self, bytes: u64) -> bool {
        let raised = self.owner.raise_working_ceiling(bytes);
        self.ceiling_raises += u64::from(raised);
        raised
    }

    /// The working ceiling planned before admission.
    pub fn planned_ceiling_bytes(&self) -> u64 {
        self.planned_ceiling_bytes
    }

    /// How many times the ceiling was raised after admission.
    pub fn ceiling_raises(&self) -> u64 {
        self.ceiling_raises
    }

    /// Returns the part of the up-front working-memory floor that no live
    /// allocation holds. Call once the checkpoint is published: later
    /// allocations (the copy of a backup, the adopt step) are charged
    /// incrementally.
    pub fn release_unused_floor(&self) {
        self.owner.release_unused_floor();
    }

    pub fn memory_report(&self) -> hawdb_qos::RuntimeMaintenanceMemoryReport {
        self.owner.memory_report()
    }
}

/// Counts the working memory a checkpoint step charges without ever
/// refusing it (#2070): the exempt synchronous schema checkpoint and the
/// post-publication adopt step, both past any point where a refusal is safe.
#[derive(Debug, Clone, Default)]
pub struct CheckpointMemoryMeter(std::sync::Arc<MeterState>);

#[derive(Debug, Default)]
struct MeterState {
    live: std::sync::atomic::AtomicU64,
    peak: std::sync::atomic::AtomicU64,
}

#[derive(Debug)]
struct MeterPermit {
    state: std::sync::Arc<MeterState>,
    bytes: u64,
}

impl CheckpointMemoryMeter {
    pub fn peak_bytes(&self) -> u64 {
        self.0.peak.load(std::sync::atomic::Ordering::Acquire)
    }

    /// A work context whose charges are counted and never refused.
    pub fn work_context(&self) -> CheckpointWorkContext {
        CheckpointWorkContext::new(
            RuntimeTaskContext::default().with_memory_controller(std::sync::Arc::new(self.clone())),
        )
    }
}

impl hawdb_core::RuntimeMemoryController for CheckpointMemoryMeter {
    fn reserve(
        &self,
        bytes: u64,
        _ceiling: u64,
    ) -> Result<Box<dyn hawdb_core::RuntimeMemoryPermit>, hawdb_core::RuntimeMemoryError> {
        use std::sync::atomic::Ordering;
        let live = self
            .0
            .live
            .fetch_add(bytes, Ordering::AcqRel)
            .saturating_add(bytes);
        self.0.peak.fetch_max(live, Ordering::AcqRel);
        Ok(Box::new(MeterPermit {
            state: self.0.clone(),
            bytes,
        }))
    }
}

impl hawdb_core::RuntimeMemoryPermit for MeterPermit {
    fn bytes(&self) -> u64 {
        self.bytes
    }
}

impl Drop for MeterPermit {
    fn drop(&mut self) {
        self.state
            .live
            .fetch_sub(self.bytes, std::sync::atomic::Ordering::AcqRel);
    }
}

/// Cumulative working-memory accounting for Cypher `CHECKPOINT` running under
/// an already-admitted caller permit (#2078).
///
/// When the caller's task already carries a `RuntimeMemoryController`, it is
/// reused unchanged. Otherwise, a cumulative controller bounded by the permit's
/// `memory_reservation` is attached (delegating to the governor-backed
/// controller from `RuntimeTaskContext::target_reserved_memory_controller` when
/// available so refusals notify the governor and `pooled_admission` tracks its
/// epoch without double-charging `admitted_memory_bytes`).
#[derive(Debug)]
pub struct CallerPermitCheckpointWork {
    work: CheckpointWorkContext,
    ledger: Option<std::sync::Arc<CallerPermitMemoryLedger>>,
}

#[derive(Debug)]
struct CallerPermitMemoryLedger {
    ceiling_bytes: u64,
    inner: Option<std::sync::Arc<dyn hawdb_core::RuntimeMemoryController>>,
    closed: std::sync::atomic::AtomicBool,
    state: std::sync::Mutex<CallerPermitMemoryState>,
}

#[derive(Debug, Default)]
struct CallerPermitMemoryState {
    closed: bool,
    live: u64,
    peak: u64,
}

#[derive(Debug)]
struct DelegatedCallerPermit {
    ledger: std::sync::Arc<CallerPermitMemoryLedger>,
    bytes: u64,
    inner: Option<Box<dyn hawdb_core::RuntimeMemoryPermit>>,
}

#[derive(Debug)]
struct StandaloneCallerPermit {
    ledger: std::sync::Arc<CallerPermitMemoryLedger>,
    bytes: u64,
    charged_bytes: u64,
}

#[derive(Debug)]
struct CallerPermitController(std::sync::Arc<CallerPermitMemoryLedger>);

impl CallerPermitCheckpointWork {
    /// Builds a checkpoint work context for `task` with its I/O wave
    /// controller dropped and cumulative working-memory accounting ensured.
    pub fn new(task: &RuntimeTaskContext) -> Self {
        let task = task.clone().without_io_wave_controller();
        if task.memory_controller().is_some() {
            return Self {
                work: CheckpointWorkContext::new(task),
                ledger: None,
            };
        }
        let ceiling_bytes = task
            .memory_reservation()
            .map_or(0, hawdb_core::RuntimeMemoryReservation::memory_bytes);
        let inner = task.target_reserved_memory_controller(ceiling_bytes);
        let ledger = std::sync::Arc::new(CallerPermitMemoryLedger {
            ceiling_bytes,
            inner,
            closed: std::sync::atomic::AtomicBool::new(false),
            state: std::sync::Mutex::new(CallerPermitMemoryState::default()),
        });
        let work =
            CheckpointWorkContext::new(task.with_memory_controller(std::sync::Arc::new(
                CallerPermitController(ledger.clone()),
            )));
        Self {
            work,
            ledger: Some(ledger),
        }
    }

    pub fn work(&self) -> &CheckpointWorkContext {
        &self.work
    }

    /// The task context carrying this checkpoint's cumulative memory controller.
    pub fn task(&self) -> &RuntimeTaskContext {
        self.work.task_context()
    }

    /// `(ceiling_bytes, peak_bytes)` when this call attached a cumulative
    /// ledger; `None` when the caller supplied its own `RuntimeMemoryController`.
    pub fn measured_memory(&self) -> Option<(u64, u64)> {
        self.ledger.as_ref().map(|ledger| {
            let peak = ledger
                .state
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner())
                .peak;
            (ledger.ceiling_bytes, peak)
        })
    }

    /// Closes the attached ledger so no further allocations can be charged
    /// through task clones after the checkpoint finishes. Existing leases
    /// still refund their charge when dropped.
    pub fn close(&self) {
        if let Some(ledger) = &self.ledger {
            ledger.close();
        }
    }
}

impl Drop for CallerPermitCheckpointWork {
    fn drop(&mut self) {
        self.close();
    }
}

impl CallerPermitMemoryLedger {
    fn close(&self) {
        let mut state = self
            .state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        state.closed = true;
        self.closed
            .store(true, std::sync::atomic::Ordering::Release);
    }
}

impl hawdb_core::RuntimeMemoryController for CallerPermitController {
    fn pooled_admission(&self) -> Option<u64> {
        if self.0.closed.load(std::sync::atomic::Ordering::Acquire) {
            return None;
        }
        self.0
            .inner
            .as_ref()
            .map_or(Some(0), |inner| inner.pooled_admission())
    }

    fn reserve(
        &self,
        bytes: u64,
        ceiling: u64,
    ) -> Result<Box<dyn hawdb_core::RuntimeMemoryPermit>, hawdb_core::RuntimeMemoryError> {
        if self.0.closed.load(std::sync::atomic::Ordering::Acquire) {
            return Err(hawdb_core::RuntimeMemoryError::Closed);
        }
        let limit = self.0.ceiling_bytes.min(ceiling);
        if let Some(inner) = &self.0.inner {
            let permit = inner.reserve(bytes, limit)?;
            let tracked = permit.bytes();
            let mut state = self
                .0
                .state
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            state.live = state.live.saturating_add(tracked);
            state.peak = state.peak.max(state.live);
            drop(state);
            return Ok(Box::new(DelegatedCallerPermit {
                ledger: self.0.clone(),
                bytes: tracked,
                inner: Some(permit),
            }));
        }
        let mut state = self
            .0
            .state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if state.closed {
            return Err(hawdb_core::RuntimeMemoryError::Closed);
        }
        let available = limit.saturating_sub(state.live);
        let permit_overhead = std::mem::size_of::<StandaloneCallerPermit>() as u64;
        let Some(charged) = bytes
            .checked_add(permit_overhead)
            .filter(|charged| *charged <= available)
        else {
            return Err(hawdb_core::RuntimeMemoryError::ReservationExceeded {
                requested_bytes: bytes.saturating_add(permit_overhead),
                available_bytes: available,
            });
        };
        state.live += charged;
        state.peak = state.peak.max(state.live);
        drop(state);
        Ok(Box::new(StandaloneCallerPermit {
            ledger: self.0.clone(),
            bytes,
            charged_bytes: charged,
        }))
    }

    fn reserve_ahead(&self, bytes: u64) -> Result<u64, hawdb_core::RuntimeMemoryError> {
        if self.0.closed.load(std::sync::atomic::Ordering::Acquire) {
            return Err(hawdb_core::RuntimeMemoryError::Closed);
        }
        self.0
            .inner
            .as_ref()
            .map_or(Ok(0), |inner| inner.reserve_ahead(bytes))
    }
}

impl hawdb_core::RuntimeMemoryPermit for DelegatedCallerPermit {
    fn bytes(&self) -> u64 {
        self.bytes
    }

    fn shrink_to(&mut self, bytes: u64) -> bool {
        let Some(released) = self.bytes.checked_sub(bytes) else {
            return false;
        };
        let Some(inner) = self.inner.as_mut() else {
            return false;
        };
        if !inner.shrink_to(bytes) {
            return false;
        }
        let mut state = self
            .ledger
            .state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        state.live = state.live.saturating_sub(released);
        self.bytes = bytes;
        true
    }

    fn as_any_mut(&mut self) -> Option<&mut dyn std::any::Any> {
        Some(self)
    }

    fn merge(
        &mut self,
        mut incoming: Box<dyn hawdb_core::RuntimeMemoryPermit>,
    ) -> Result<(), Box<dyn hawdb_core::RuntimeMemoryPermit>> {
        let Some(source) = incoming
            .as_any_mut()
            .and_then(|value| value.downcast_mut::<Self>())
        else {
            return Err(incoming);
        };
        if !std::sync::Arc::ptr_eq(&self.ledger, &source.ledger) {
            return Err(incoming);
        }
        let Some(bytes) = self.bytes.checked_add(source.bytes) else {
            return Err(incoming);
        };
        let Some(mut self_inner) = self.inner.take() else {
            return Err(incoming);
        };
        let Some(source_inner) = source.inner.take() else {
            self.inner = Some(self_inner);
            return Err(incoming);
        };
        match self_inner.merge(source_inner) {
            Ok(()) => {
                self.inner = Some(self_inner);
                self.bytes = bytes;
                source.bytes = 0;
                Ok(())
            }
            Err(returned) => {
                self.inner = Some(self_inner);
                source.inner = Some(returned);
                Err(incoming)
            }
        }
    }
}

impl Drop for DelegatedCallerPermit {
    fn drop(&mut self) {
        if self.inner.take().is_some() {
            let mut state = self
                .ledger
                .state
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            state.live = state.live.saturating_sub(self.bytes);
        }
    }
}

impl hawdb_core::RuntimeMemoryPermit for StandaloneCallerPermit {
    fn bytes(&self) -> u64 {
        self.bytes
    }

    fn shrink_to(&mut self, bytes: u64) -> bool {
        let Some(released) = self.bytes.checked_sub(bytes) else {
            return false;
        };
        let mut state = self
            .ledger
            .state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        state.live = state.live.saturating_sub(released);
        self.bytes = bytes;
        self.charged_bytes -= released;
        true
    }

    fn as_any_mut(&mut self) -> Option<&mut dyn std::any::Any> {
        Some(self)
    }

    fn merge(
        &mut self,
        mut incoming: Box<dyn hawdb_core::RuntimeMemoryPermit>,
    ) -> Result<(), Box<dyn hawdb_core::RuntimeMemoryPermit>> {
        let Some(source) = incoming
            .as_any_mut()
            .and_then(|value| value.downcast_mut::<Self>())
        else {
            return Err(incoming);
        };
        if !std::sync::Arc::ptr_eq(&self.ledger, &source.ledger) {
            return Err(incoming);
        }
        let Some(bytes) = self.bytes.checked_add(source.bytes) else {
            return Err(incoming);
        };
        let Some(charged) = self.charged_bytes.checked_add(source.charged_bytes) else {
            return Err(incoming);
        };
        self.bytes = bytes;
        self.charged_bytes = charged;
        source.bytes = 0;
        source.charged_bytes = 0;
        drop(incoming);
        let released = std::mem::size_of::<Self>() as u64;
        let mut state = self
            .ledger
            .state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        state.live = state.live.saturating_sub(released);
        drop(state);
        self.charged_bytes -= released;
        Ok(())
    }
}

impl Drop for StandaloneCallerPermit {
    fn drop(&mut self) {
        if self.charged_bytes > 0 {
            let mut state = self
                .ledger
                .state
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            state.live = state.live.saturating_sub(self.charged_bytes);
        }
    }
}

/// The admitted task of running explicit maintenance work.
pub fn explicit_work_task(work: &RuntimeMaintenanceWork) -> RuntimeTaskContext {
    work.task_context()
        .expect("explicit maintenance is admitted and running")
        .clone()
}

/// Runs `operation` as a classified checkpoint operation of `work` and types
/// its work failures: a refused memory charge is `ResourceBudgetExceeded`
/// owned by `owner`, a stop is `RuntimeTaskStopped`, anything else keeps the
/// storage error mapping. Operation errors are returned unchanged.
pub fn classify_explicit_checkpoint<T>(
    work: &CheckpointWorkContext,
    owner: &str,
    operation: impl FnOnce(&CheckpointWorkContext) -> hawdb_core::Result<T>,
) -> hawdb_core::Result<T> {
    work.classify(operation).map_err(|error| match error {
        CheckpointOperationError::Work(error) => checkpoint_memory_refusal(&error, owner),
        CheckpointOperationError::Operation(error) => error,
    })
}

/// A refused checkpoint working-memory charge, typed as the memory budget
/// refusal it is (#2065, #2070): never `Storage`, never poisoning. Other work
/// failures keep their storage error mapping (a stop stays
/// `RuntimeTaskStopped`).
pub fn checkpoint_memory_refusal(error: &CheckpointWorkError, owner: &str) -> HawDBError {
    // The governor decides retryability: a denial that fits its memory
    // capacity is crowded out by other work; one above it never fits. A
    // static reservation ceiling is never retryable (#2081).
    let (requested, budget, retryable) = match error {
        CheckpointWorkError::Memory(hawdb_core::RuntimeMemoryError::ReservationExceeded {
            requested_bytes,
            available_bytes,
        }) => (*requested_bytes, *available_bytes, false),
        CheckpointWorkError::Memory(hawdb_core::RuntimeMemoryError::AdmissionDenied {
            requested_bytes,
            available_bytes,
            retryable,
        }) => (*requested_bytes, *available_bytes, *retryable),
        CheckpointWorkError::Memory(hawdb_core::RuntimeMemoryError::Pressure) => (0, 0, true),
        error => return HawDBError::from_storage_error(error.clone()),
    };
    hawdb_core::ResourceBudgetError {
        resource: hawdb_core::ResourceBudgetKind::MemoryBytes,
        scope: hawdb_core::ResourceBudgetScope::Operator,
        owner: owner.into(),
        memory_class: Some(hawdb_core::MemoryClass::CheckpointWorkingMemory),
        requested,
        used: 0,
        budget,
        budget_option:
            hawdb_core::ResourceBudgetOption::RuntimeTaskContextMemoryReservationMemoryBytes,
        message: format!("{owner} exceeded the checkpoint memory reservation: {error}"),
        retryable,
    }
    .into()
}
