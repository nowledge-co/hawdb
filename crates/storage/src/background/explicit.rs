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
/// priority) Maintenance with a memory controller: `owner_memory_bytes` up
/// front and `working_ceiling_bytes` as the incremental allocation ceiling.
/// Callers must not hold a lock that a permit holder needs while this waits.
pub fn admit_explicit_maintenance(
    governor: &RuntimeGovernor,
    owner_memory_bytes: u64,
    working_ceiling_bytes: u64,
    blocking: bool,
    task: &RuntimeTaskContext,
    wait: RuntimeAdmissionWait,
) -> hawdb_core::Result<RuntimeMaintenanceWork> {
    let priority = RuntimeWorkPriority::Foreground.lowered_by(task.admission_priority());
    governor
        .admit_incremental_maintenance_waiting(
            priority,
            owner_memory_bytes,
            working_ceiling_bytes,
            1,
            blocking,
            task.clone(),
            wait,
        )
        .map_err(HawDBError::from)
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
