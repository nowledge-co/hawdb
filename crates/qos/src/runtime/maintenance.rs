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
    execution: Option<Arc<RuntimePermit>>,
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
        if let Some(refusal) = self.maintenance_floor_refusal(owner_memory_bytes, floor_bytes) {
            // Never queue or start a round that can never fit.
            return Err(refusal);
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

    /// [`Self::try_admit_incremental_maintenance_with_floor`] that queues for
    /// its execution admission until `wait_until` instead of refusing at once
    /// when the Background pool is short. `owner` is the owner's request as
    /// that function builds it (`RuntimeWorkRequest::background_maintenance`
    /// of the owner charge with wave-scoped I/O slots), optionally labelled.
    /// It queues at the rank of
    /// `parent` through [`Self::admit_waiting_beside`]: FIFO behind earlier
    /// waiters short of the same capacity, immediate requests that compete
    /// with it yield (`queued_ahead`), and it still proceeds past a selected
    /// waiter it does not compete with. Cancellation or the
    /// deadline of `parent` while queued returns
    /// [`RuntimeAdmissionWaitError::Stopped`]. Nothing is held while queued;
    /// callers must not hold locks a permit holder needs.
    pub fn admit_incremental_maintenance_with_floor_queued(
        &self,
        owner: RuntimeWorkRequest,
        floor_bytes: u64,
        working_ceiling_bytes: u64,
        parent: RuntimeTaskContext,
        wait_until: Option<Instant>,
    ) -> Result<RuntimeMaintenanceWork, RuntimeAdmissionWaitError> {
        let refused = |error| RuntimeAdmissionWaitError::Refused {
            error,
            waited: None,
        };
        let owner_memory_bytes = owner.memory_bytes;
        if let Some(refusal) = self.maintenance_floor_refusal(owner_memory_bytes, floor_bytes) {
            return Err(refused(refusal));
        }
        let request = owner;
        let execution = self.admit_waiting_beside(request, &parent, wait_until)?;
        let work = self.maintenance_work(request, execution, Some(working_ceiling_bytes), parent);
        if floor_bytes > 0 {
            let floor = self
                .inner
                .reserve_retained_memory_with_floor(
                    RuntimeWorkPriority::Background,
                    floor_bytes,
                    owner_memory_bytes,
                    false,
                )
                .map_err(refused)?;
            work.memory.set_floor(floor);
        }
        Ok(work)
    }

    /// The non-retryable refusal of a maintenance owner whose fixed charge
    /// plus up-front floor exceed the governor's memory capacity: such an
    /// owner can never be admitted, so it is refused before it queues or
    /// starts any work (#2081, #2070). `None` when they fit the capacity.
    pub fn maintenance_floor_refusal(
        &self,
        owner_memory_bytes: u64,
        floor_bytes: u64,
    ) -> Option<RuntimeAdmissionError> {
        let capacity = self.snapshot().limits.memory_capacity_bytes;
        let total = owner_memory_bytes.saturating_add(floor_bytes);
        (total > capacity).then_some(RuntimeAdmissionError {
            code: RuntimeAdmissionCode::MemorySaturated,
            requested: total,
            available: capacity,
            retryable: false,
        })
    }

    /// Admits caller-requested (explicit) maintenance with a memory
    /// controller at `priority`, like [`Self::try_admit_incremental_maintenance`]
    /// but under the caller's admission wait (#2070).
    ///
    /// The owner request is `priority` Maintenance with one CPU slot,
    /// `owner_memory_bytes` and `io_slots` task-scoped I/O slots: the slots
    /// are reserved by this admission for the owner's whole execution, so a
    /// saturated I/O pool is waited for here (and refused retryably as
    /// `IoSaturated` once the wait ends), never later at a physical wave.
    /// The owner's I/O waves draw on that reservation without waiting on the
    /// governor. `wait` selects the
    /// admission: [`RuntimeAdmissionWait::Refuse`] tries once,
    /// `Until`/`Unbounded` queue through [`Self::admit_waiting`] under
    /// `parent`'s cancellation and deadline. Incremental charges are made at
    /// the admitted priority: Foreground charges are not shed under critical
    /// pressure and, while the owner is the governor's only active task, may
    /// exceed the dynamic budget within capacity and sensed availability.
    /// Callers must not hold locks a permit holder needs while waiting.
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
    ) -> Result<RuntimeMaintenanceWork, RuntimeAdmissionWaitError> {
        self.admit_incremental_maintenance_with_floor_waiting(
            priority,
            owner_memory_bytes,
            0,
            working_ceiling_bytes,
            io_slots,
            blocking,
            parent,
            wait,
        )
    }

    /// [`Self::admit_incremental_maintenance_waiting`] that also admits
    /// `floor_bytes` up front, like
    /// [`Self::try_admit_incremental_maintenance_with_floor`] (#2081, #2070).
    ///
    /// The owner charge and the floor are admitted as one request, so the
    /// wait queues for both together and nothing is held while queued; once
    /// admitted, the floor part is handed to the owner's memory controller,
    /// whose allocations draw on it before charging the governor.
    /// [`RuntimeMaintenanceWork::release_unused_floor`] returns the unused
    /// part. When the owner charge plus the floor exceed the memory capacity
    /// the admission is refused at once, before any wait, with a
    /// non-retryable `MemorySaturated` refusal.
    #[allow(clippy::too_many_arguments)]
    pub fn admit_incremental_maintenance_with_floor_waiting(
        &self,
        priority: RuntimeWorkPriority,
        owner_memory_bytes: u64,
        floor_bytes: u64,
        working_ceiling_bytes: u64,
        io_slots: usize,
        blocking: bool,
        parent: RuntimeTaskContext,
        wait: RuntimeAdmissionWait,
    ) -> Result<RuntimeMaintenanceWork, RuntimeAdmissionWaitError> {
        let request = RuntimeWorkRequest::new(priority, RuntimeWorkKind::Maintenance)
            .with_cpu_slots(1)
            .with_io_slots(io_slots)
            .with_blocking(blocking);
        self.admit_incremental_maintenance_request_with_floor_waiting(
            request,
            owner_memory_bytes,
            floor_bytes,
            working_ceiling_bytes,
            parent,
            wait,
        )
    }

    /// [`Self::admit_incremental_maintenance_with_floor_waiting`] using a
    /// caller-built [`RuntimeWorkRequest`] (preserving its label, priority, and
    /// I/O/blocking settings) with memory set to `owner_memory_bytes + floor_bytes`.
    pub fn admit_incremental_maintenance_request_with_floor_waiting(
        &self,
        request: RuntimeWorkRequest,
        owner_memory_bytes: u64,
        floor_bytes: u64,
        working_ceiling_bytes: u64,
        parent: RuntimeTaskContext,
        wait: RuntimeAdmissionWait,
    ) -> Result<RuntimeMaintenanceWork, RuntimeAdmissionWaitError> {
        if floor_bytes > 0
            && let Some(error) = self.maintenance_floor_refusal(owner_memory_bytes, floor_bytes)
        {
            return Err(RuntimeAdmissionWaitError::Refused {
                error,
                waited: None,
            });
        }
        // Task-scoped I/O (#2070): the slots are reserved by the admission
        // itself, so an I/O wait happens here, under `wait`, before the
        // caller suspends anything or takes a lock. The admitted task's I/O
        // waves then draw on this reservation and never wait on the
        // governor; wave-scoped slots would defer that wait to the first
        // physical wave, where a context without a deadline waits forever.
        let request = request.with_memory_bytes(owner_memory_bytes.saturating_add(floor_bytes));
        let mut execution = match wait {
            RuntimeAdmissionWait::Refuse => {
                let rank = Self::effective_queue_rank(request.priority, &parent);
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
                self.admit_waiting(request, &parent, Some(deadline))?
            }
            RuntimeAdmissionWait::Unbounded => self.admit_waiting(request, &parent, None)?,
        };
        // Split the admitted floor off the permit: it stays counted in the
        // governor's admitted bytes (and the process reservation), now owned
        // by the controller's floor instead of its fixed owner charge.
        let floor = (floor_bytes > 0).then(|| {
            execution.request.memory_bytes -= floor_bytes;
            let process_memory = match &execution.memory_controller {
                Some(controller) => controller.split_floor_reservation(floor_bytes),
                None => execution
                    .process_memory_reservation
                    .as_mut()
                    .map(|reservation| reservation.split_off(floor_bytes)),
            };
            RuntimeRetainedMemory::from_admitted(
                Arc::clone(&execution.governor),
                floor_bytes,
                process_memory,
            )
        });
        let request = request.with_memory_bytes(owner_memory_bytes);
        let work = self.maintenance_work(request, execution, Some(working_ceiling_bytes), parent);
        if let Some(floor) = floor {
            work.memory.set_floor(floor);
        }
        Ok(work)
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
            execution.maintenance_memory = Some(Arc::clone(&memory));
        }
        execution.request.memory_bytes = 0;
        let mut work = RuntimeMaintenanceWork {
            governor: self.clone(),
            request,
            memory,
            execution: Some(Arc::new(execution)),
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

    /// Returns a handle to the active execution permit while running, or `None`
    /// while paused. Callers must drop cloned handles before pausing or
    /// dropping this work owner so CPU, task, and I/O slots release promptly.
    pub fn execution_permit(&self) -> Option<Arc<RuntimePermit>> {
        self.execution.clone()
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
            let mut execution = self.governor.try_admit(request)?;
            if self.memory.is_incremental() {
                execution.maintenance_memory = Some(Arc::clone(&self.memory));
            }
            self.execution = Some(Arc::new(execution));
            self.bind(parent);
        }
        Ok(())
    }

    /// [`Self::try_resume`] that queues until `wait_until` for execution
    /// capacity instead of refusing at once, under `parent`'s cancellation
    /// and deadline. A refusal or stop leaves this owner paused with its
    /// retained memory charges. Callers must not hold locks a permit holder
    /// needs while it waits.
    pub fn resume_queued(
        &mut self,
        parent: RuntimeTaskContext,
        wait_until: Option<Instant>,
    ) -> Result<(), RuntimeAdmissionWaitError> {
        if self.execution.is_none() {
            let request = self.request.with_memory_bytes(0);
            let mut execution = self
                .governor
                .admit_waiting_beside(request, &parent, wait_until)?;
            if self.memory.is_incremental() {
                execution.maintenance_memory = Some(Arc::clone(&self.memory));
            }
            self.execution = Some(Arc::new(execution));
            self.bind(parent);
        }
        Ok(())
    }

    /// Cooperatively releases execution capacity while keeping memory charges
    /// and child task identity intact when another waiter is queued on the
    /// governor, reacquiring behind queued waiters before returning.
    ///
    /// Callers must pass `on_pause` to drop any external `Arc<RuntimePermit>`
    /// clones so the underlying permit drops immediately, and only invoke this
    /// from single-thread cooperative execution boundaries.
    pub fn yield_if_queued_waiters_with(
        &mut self,
        on_pause: impl FnOnce(),
        on_resume: impl FnOnce(Arc<RuntimePermit>),
    ) -> Result<bool, RuntimeAdmissionWaitError> {
        if !self.governor.has_execution_contended_waiter(self.request) {
            return Ok(false);
        }
        let parent = self.parent.clone().unwrap_or_default();
        if let Err(reason) = parent.checkpoint() {
            return Err(RuntimeAdmissionWaitError::Stopped(reason));
        }
        on_pause();
        self.memory.set_execution_live(false);
        let execution = self.execution.take();
        debug_assert!(
            execution
                .as_ref()
                .is_none_or(|permit| Arc::strong_count(permit) == 1),
            "external RuntimePermit clones must drop before yielding"
        );
        drop(execution);

        let request = self.request.with_memory_bytes(0);
        match self
            .governor
            .admit_waiting_beside(request, &parent, parent.deadline())
        {
            Ok(mut execution) => {
                if self.memory.is_incremental() {
                    execution.maintenance_memory = Some(Arc::clone(&self.memory));
                }
                let permit = Arc::new(execution);
                on_resume(Arc::clone(&permit));
                self.execution = Some(permit);
                self.memory.set_execution_live(true);
                Ok(true)
            }
            Err(error) => {
                self.pause();
                if let Err(reason) = parent.checkpoint() {
                    return Err(RuntimeAdmissionWaitError::Stopped(reason));
                }
                Err(error)
            }
        }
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
        self.memory.release_unused_floor();
        self.memory.close();
    }
}

#[cfg(test)]
mod tests;

#[cfg(test)]
mod incremental_tests;
