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

//! Resumable maintenance retains memory while execution is parked.

use super::*;

/// Allocation ownership accounted by one maintenance controller. Lease charges
/// include their concrete permit payload. This is not a process RSS sample or
/// proof that a caller passed every allocation through the controller.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RuntimeMaintenanceMemoryReport {
    pub incremental: bool,
    pub working_ceiling_bytes: u64,
    /// Reserved mode covers allocations within this charge. Incremental mode
    /// charges allocations in addition to this fixed controller reservation.
    pub upfront_reserved_bytes: u64,
    /// Incremental mode: memory admitted up front with the owner and drawn on
    /// by allocations before they charge the governor (#2081). Zero once
    /// released, except for the part live allocations still hold.
    pub upfront_floor_bytes: u64,
    pub live_accounted_bytes: u64,
    pub peak_accounted_bytes: u64,
}

/// One resumable background maintenance operation on a single governor.
///
/// Whole-reservation work retains its original conservative memory/process
/// charge. Incremental work retains a fixed controller charge and admits each
/// allocation separately, refunding it after the allocation is destroyed.
/// Pausing releases CPU and task capacity; physical I/O waves retain their own
/// charges until their guards drop. No second memory admission is needed to
/// resume. Callers must pause only at a cooperative execution boundary, after
/// workers have stopped using the current task context.
#[derive(Debug)]
pub struct RuntimeMaintenanceWork {
    governor: RuntimeGovernor,
    request: RuntimeWorkRequest,
    memory: Arc<working_memory::GovernorMemoryController>,
    execution: Option<RuntimePermit>,
    task: Option<RuntimeTaskContext>,
    /// The parent of the current binding, to rebind after a ceiling raise.
    parent: Option<RuntimeTaskContext>,
}

impl RuntimeGovernor {
    /// Admits resumable maintenance with one CPU slot and wave-scoped I/O.
    ///
    /// The supplied parent retains its cancellation, deadline and memory
    /// ceiling. Pausing cancels only the admitted child context.
    pub fn try_admit_resumable_maintenance(
        &self,
        memory_bytes: u64,
        io_slots: usize,
        parent: RuntimeTaskContext,
    ) -> Result<RuntimeMaintenanceWork, RuntimeAdmissionError> {
        self.try_admit_maintenance_memory(memory_bytes, None, io_slots, parent)
    }

    /// Admits a fixed maintenance owner and charges concrete allocations as
    /// their leases are created. `working_ceiling_bytes` limits simultaneous
    /// allocation ownership; it is a ceiling, not an upfront reservation.
    ///
    /// Every new allocation competes for the same governor/process memory as
    /// other work and sheds under critical background pressure. Leases may
    /// survive pause, resume and owner closure without keeping execution live.
    /// Callers must account all allocations through the returned context and
    /// include their shared control structures in `owner_memory_bytes`.
    pub fn try_admit_incremental_maintenance(
        &self,
        owner_memory_bytes: u64,
        working_ceiling_bytes: u64,
        io_slots: usize,
        parent: RuntimeTaskContext,
    ) -> Result<RuntimeMaintenanceWork, RuntimeAdmissionError> {
        self.try_admit_maintenance_memory(
            owner_memory_bytes,
            Some(working_ceiling_bytes),
            io_slots,
            parent,
        )
    }

    /// [`Self::try_admit_incremental_maintenance`] that also admits
    /// `floor_bytes` up front (#2081). Allocations draw on the floor before
    /// they charge the governor, so other work cannot crowd out the first
    /// `floor_bytes` of this owner's working memory; allocations beyond it are
    /// charged incrementally. Admission fails before any work starts when the
    /// owner and floor do not fit: not retryable when they exceed the memory
    /// capacity, retryable when other work holds the memory they need.
    /// [`RuntimeMaintenanceWork::release_unused_floor`] returns the unused part.
    pub fn try_admit_incremental_maintenance_with_floor(
        &self,
        owner_memory_bytes: u64,
        floor_bytes: u64,
        working_ceiling_bytes: u64,
        io_slots: usize,
        parent: RuntimeTaskContext,
    ) -> Result<RuntimeMaintenanceWork, RuntimeAdmissionError> {
        let capacity = self.snapshot().limits.memory_capacity_bytes;
        let total = owner_memory_bytes.saturating_add(floor_bytes);
        if total > capacity {
            // Never queue or start a round that can never fit.
            return Err(RuntimeAdmissionError {
                code: RuntimeAdmissionCode::MemorySaturated,
                requested: total,
                available: capacity,
                retryable: false,
            });
        }
        let work = self.try_admit_incremental_maintenance(
            owner_memory_bytes,
            working_ceiling_bytes,
            io_slots,
            parent,
        )?;
        if floor_bytes > 0 {
            let floor = self.inner.reserve_retained_memory_with_floor(
                RuntimeWorkPriority::Background,
                floor_bytes,
                owner_memory_bytes,
                false,
            )?;
            work.memory.set_floor(floor);
        }
        Ok(work)
    }

    /// Admits caller-requested (explicit) maintenance with a memory
    /// controller at `priority`, like [`Self::try_admit_incremental_maintenance`]
    /// but under the caller's admission wait (#2070).
    ///
    /// The owner request is `priority` Maintenance with one CPU slot,
    /// `owner_memory_bytes` and wave-scoped I/O. `wait` selects the
    /// admission: [`RuntimeAdmissionWait::Refuse`] tries once,
    /// `Until`/`Unbounded` queue through [`Self::admit_waiting`] under
    /// `parent`'s cancellation and deadline. Incremental charges are made at
    /// the admitted priority: Foreground charges are not shed under critical
    /// pressure and, while the owner is the governor's only active task, may
    /// exceed the dynamic budget within capacity and sensed availability.
    /// `blocking` also takes one of the governor's blocking-task slots, for
    /// callers whose maintenance permits were blocking before #2070.
    /// Callers must not hold locks a permit holder needs while waiting.
    /// `on_wake` runs each time a queued caller wakes; see
    /// [`Self::admit_waiting_with`].
    #[allow(clippy::too_many_arguments)]
    pub fn admit_incremental_maintenance_waiting(
        &self,
        priority: RuntimeWorkPriority,
        owner_memory_bytes: u64,
        working_ceiling_bytes: u64,
        io_slots: usize,
        blocking: bool,
        parent: RuntimeTaskContext,
        wait: RuntimeAdmissionWait,
        on_wake: &mut dyn FnMut() -> bool,
    ) -> Result<RuntimeMaintenanceWork, RuntimeAdmissionWaitError> {
        let request = RuntimeWorkRequest::new(priority, RuntimeWorkKind::Maintenance)
            .with_cpu_slots(1)
            .with_memory_bytes(owner_memory_bytes)
            .with_io_wave_slots(io_slots)
            .with_blocking(blocking);
        let execution = match wait {
            RuntimeAdmissionWait::Refuse => {
                let rank = Self::effective_queue_rank(priority, &parent);
                let permit = self.try_admit_ranked(request, rank).map_err(|error| {
                    RuntimeAdmissionWaitError::Refused {
                        error,
                        waited: None,
                    }
                })?;
                parent.record_admission(Duration::ZERO);
                permit
            }
            RuntimeAdmissionWait::Until(deadline) => {
                self.admit_waiting_with(request, &parent, Some(deadline), on_wake)?
            }
            RuntimeAdmissionWait::Unbounded => {
                self.admit_waiting_with(request, &parent, None, on_wake)?
            }
        };
        Ok(self.maintenance_work(request, execution, Some(working_ceiling_bytes), parent))
    }

    fn try_admit_maintenance_memory(
        &self,
        memory_bytes: u64,
        working_ceiling: Option<u64>,
        io_slots: usize,
        parent: RuntimeTaskContext,
    ) -> Result<RuntimeMaintenanceWork, RuntimeAdmissionError> {
        let request =
            RuntimeWorkRequest::background_maintenance(memory_bytes).with_io_wave_slots(io_slots);
        let execution = self.try_admit(request)?;
        Ok(self.maintenance_work(request, execution, working_ceiling, parent))
    }

    fn maintenance_work(
        &self,
        request: RuntimeWorkRequest,
        mut execution: RuntimePermit,
        working_ceiling: Option<u64>,
        parent: RuntimeTaskContext,
    ) -> RuntimeMaintenanceWork {
        // Transfer the memory owner before releasing any execution admission.
        // The initial charge remains in the governor and the host RSS policy.
        // Background maintenance permits already own a controller; any other
        // maintenance admitted here gets one with the same ownership rules.
        let mut memory = match execution.memory_controller.take() {
            Some(memory) => memory,
            None => Arc::new(working_memory::GovernorMemoryController::new(
                Arc::clone(&execution.governor),
                execution.request,
                execution.process_memory_reservation.take(),
            )),
        };
        if let Some(ceiling) = working_ceiling {
            Arc::get_mut(&mut memory)
                .expect("working memory has not been bound to a task")
                .enable_incremental(ceiling);
        }
        execution.request.memory_bytes = 0;
        let mut work = RuntimeMaintenanceWork {
            governor: self.clone(),
            request,
            memory,
            execution: Some(execution),
            task: None,
            parent: None,
        };
        work.bind(parent);
        work
    }
}

impl RuntimeMaintenanceWork {
    pub fn memory_report(&self) -> RuntimeMaintenanceMemoryReport {
        self.memory.report()
    }

    /// Returns the part of the up-front floor that no live allocation holds.
    /// Allocations made afterwards are charged incrementally; the part live
    /// allocations hold returns as they are destroyed.
    pub fn release_unused_floor(&self) {
        self.memory.release_unused_floor();
    }

    /// Raises an incremental owner's working ceiling to `bytes` without a
    /// new admission (#2070), for a caller whose source grew between planning
    /// and preparation. It never lowers the ceiling. The ceiling only caps
    /// this owner's own live allocations: each charge is still admitted
    /// against the governor individually, at the owner's priority and under
    /// the progress floor, so raising it reserves nothing. A running owner is
    /// rebound: take [`Self::task_context`] again afterwards; older clones
    /// keep the old reservation. Returns whether the ceiling changed.
    pub fn raise_working_ceiling(&mut self, bytes: u64) -> bool {
        if !self.memory.raise_ceiling(bytes) {
            return false;
        }
        if self.task.is_some()
            && let Some(parent) = self.parent.clone()
        {
            self.bind(parent);
        }
        true
    }

    /// Returns the current admitted context, or `None` while paused.
    pub fn task_context(&self) -> Option<&RuntimeTaskContext> {
        self.task.as_ref()
    }

    /// Parks execution without refunding memory owned by the candidate.
    ///
    /// Clones of the old context remain cancelled after a future resume.
    /// Calling this again while paused has no effect.
    pub fn pause(&mut self) {
        if let Some(task) = self.task.take() {
            task.cancellation().cancel();
        }
        self.memory.set_execution_live(false);
        self.execution.take();
    }

    /// Reacquires execution capacity on the original governor.
    ///
    /// A denial leaves this owner paused with its retained memory charges.
    /// An already running operation keeps its current context unchanged.
    pub fn try_resume(&mut self, parent: RuntimeTaskContext) -> Result<(), RuntimeAdmissionError> {
        if self.execution.is_none() {
            let request = self.request.with_memory_bytes(0);
            self.execution = Some(self.governor.try_admit(request)?);
            self.bind(parent);
        }
        Ok(())
    }

    fn bind(&mut self, parent: RuntimeTaskContext) {
        self.memory.set_execution_live(true);
        self.parent = Some(parent.clone());
        let reservation = RuntimeMemoryReservation::new(self.memory.ceiling(), 0);
        let reservation = parent
            .memory_reservation()
            .map_or(reservation, |ceiling| reservation.intersect(ceiling));
        self.task = Some(
            self.execution
                .as_ref()
                .expect("execution was admitted")
                .bind_task_context(parent.child())
                .with_memory_reservation(reservation)
                .with_memory_controller(Arc::new(working_memory::GovernorMemoryBinding(
                    self.memory.clone(),
                ))),
        );
    }
}

impl Drop for RuntimeMaintenanceWork {
    fn drop(&mut self) {
        self.pause();
        self.memory.close();
    }
}

#[cfg(test)]
mod tests;

#[cfg(test)]
mod incremental_tests;
