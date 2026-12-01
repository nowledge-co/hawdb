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

/// Conservative headroom for provider and non-canonical checkpoint stages.
/// Provider-specific allocations remain independently admitted at runtime.
pub const EXPLICIT_CHECKPOINT_HEADROOM_BYTES: u64 = 8 * 1024 * 1024;

/// The checkpoint working-memory floor an explicit checkpoint, backup or
/// compaction reserves up front, owner charge included (#2081, #2070): the
/// same floor the automatic owner reserves for each round
/// (`hawdb::CHECKPOINT_WORKING_MEMORY_FLOOR_BYTES`). Explicit work is refused
/// at once, non-retryably, when the governor's memory capacity is below it.
pub const EXPLICIT_CHECKPOINT_WORKING_MEMORY_FLOOR_BYTES: u64 =
    crate::canonical::CanonicalCheckpointWriterFloor::DEFAULT.total()
        + EXPLICIT_CHECKPOINT_OWNER_MEMORY_BYTES
        + EXPLICIT_CHECKPOINT_HEADROOM_BYTES;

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
        memory_class: Some("checkpoint_working_memory"),
        requested,
        used: 0,
        budget,
        budget_option: "RuntimeTaskContext.memory_reservation.memory_bytes",
        message: format!("{owner} exceeded the checkpoint memory reservation: {error}"),
        retryable,
    }
    .into()
}
