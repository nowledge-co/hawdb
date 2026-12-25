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

use super::*;

/// Memory that may outlive active work without retaining execution slots.
///
/// The reservation is charged to both the originating governor and its
/// process-memory policy. It does not admit CPU, task or I/O work.
#[derive(Debug)]
pub struct RuntimeRetainedMemory {
    pub(super) governor: Arc<RuntimeGovernorInner>,
    bytes: u64,
    /// Subset of `bytes` charged via [`Self::charge_resident`] for superseded
    /// resident generations (#1855).
    resident_bytes: u64,
    /// Tracks whether this owner currently contributes 1 to
    /// `superseded_resident_generations` (invariant: true iff `resident_bytes > 0`, #1855).
    counts_resident_generation: bool,
    process_memory: Option<ProcessMemoryReservation>,
}

impl RuntimeRetainedMemory {
    /// Retained memory already counted in `governor`'s admitted bytes (and,
    /// with a process policy, backed by `process_memory`), for an owner that
    /// takes over part of an admitted permit's memory.
    pub(super) fn from_admitted(
        governor: Arc<RuntimeGovernorInner>,
        bytes: u64,
        process_memory: Option<ProcessMemoryReservation>,
    ) -> Self {
        Self {
            governor,
            bytes,
            resident_bytes: 0,
            counts_resident_generation: false,
            process_memory,
        }
    }

    pub const fn bytes(&self) -> u64 {
        self.bytes
    }

    /// Transfer refund custody without notifying while a caller holds its own
    /// ledger lock. Dropping the returned owner delivers notifications later.
    pub(crate) fn split_refund(&mut self, bytes: u64) -> Self {
        assert!(bytes <= self.bytes);
        let resident_split = bytes.min(self.resident_bytes);
        let remaining_resident = self.resident_bytes - resident_split;
        let child_counts = if resident_split == 0 {
            false
        } else if remaining_resident == 0 {
            std::mem::take(&mut self.counts_resident_generation)
        } else if self.counts_resident_generation {
            let mut state = mutex_lock(&self.governor.state);
            state.superseded_resident_generations =
                state.superseded_resident_generations.saturating_add(1);
            true
        } else {
            false
        };
        let process_memory = self
            .process_memory
            .as_mut()
            .map(|owner| owner.split_excess(self.bytes - bytes));
        self.bytes -= bytes;
        self.resident_bytes = remaining_resident;
        Self {
            governor: self.governor.clone(),
            bytes,
            resident_bytes: resident_split,
            counts_resident_generation: child_counts,
            process_memory,
        }
    }

    /// Check whether new work belongs to the governor paying for this state.
    /// This is an identity check only; it grants no execution or memory capacity.
    pub fn shares_governor_with(&self, permit: &RuntimePermit) -> bool {
        Arc::ptr_eq(&self.governor, &permit.governor)
    }

    /// Charges memory that is already allocated and that this owner keeps
    /// alive, without admission.
    ///
    /// Use this only for bytes that stay resident whatever admission decides,
    /// for example a superseded generation that a live reader still holds, so a
    /// refusal could not free them. The charge counts toward admitted memory
    /// and can exceed the current budget; new admissions then wait until it is
    /// released. No process-memory reservation is taken because the host's
    /// resident sample already includes these bytes.
    pub fn charge_resident(&mut self, bytes: u64) {
        if bytes == 0 {
            return;
        }
        {
            let mut state = mutex_lock(&self.governor.state);
            state.admitted_memory_bytes = state.admitted_memory_bytes.saturating_add(bytes);
            if !self.counts_resident_generation {
                state.superseded_resident_generations =
                    state.superseded_resident_generations.saturating_add(1);
                self.counts_resident_generation = true;
            }
            state.superseded_resident_bytes = state.superseded_resident_bytes.saturating_add(bytes);
            state.superseded_resident_charges = state.superseded_resident_charges.saturating_add(1);
        }
        self.bytes = self.bytes.saturating_add(bytes);
        self.resident_bytes = self.resident_bytes.saturating_add(bytes);
        self.governor.record(RuntimeTelemetryEvent {
            kind: RuntimeTelemetryEventKind::ResidentGenerationCharged,
            priority: None,
            work_kind: None,
            admission_code: None,
            retryable: None,
            elapsed_micros: 0,
            wait_target: None,
            wait_deadline_remaining_micros: None,
        });
    }

    pub(super) fn merge(&mut self, incoming: &mut Self) -> bool {
        if !Arc::ptr_eq(&self.governor, &incoming.governor) {
            return false;
        }
        let Some(bytes) = self.bytes.checked_add(incoming.bytes) else {
            return false;
        };
        match (&mut self.process_memory, &mut incoming.process_memory) {
            (None, None) => {}
            (Some(target), Some(source)) => {
                if !target.merge(source) {
                    return false;
                }
            }
            _ => return false,
        }
        let incoming_resident = incoming.resident_bytes;
        let incoming_counts = incoming.counts_resident_generation;
        if self.counts_resident_generation && incoming_counts {
            let mut state = mutex_lock(&self.governor.state);
            state.superseded_resident_generations =
                state.superseded_resident_generations.saturating_sub(1);
        }
        self.bytes = bytes;
        self.resident_bytes = self.resident_bytes.saturating_add(incoming_resident);
        self.counts_resident_generation |= incoming_counts;
        incoming.bytes = 0;
        incoming.resident_bytes = 0;
        incoming.counts_resident_generation = false;
        incoming.process_memory = None;
        true
    }

    pub(super) fn shrink_to(&mut self, bytes: u64) {
        let released = self.bytes - bytes;
        let resident_released = released.min(self.resident_bytes);
        if let Some(memory) = &mut self.process_memory {
            memory.shrink_to(bytes);
        }
        let next = {
            let mut state = mutex_lock(&self.governor.state);
            state.admitted_memory_bytes -= released;
            if resident_released > 0 {
                state.superseded_resident_bytes = state
                    .superseded_resident_bytes
                    .saturating_sub(resident_released);
                if resident_released == self.resident_bytes && self.counts_resident_generation {
                    state.superseded_resident_generations =
                        state.superseded_resident_generations.saturating_sub(1);
                    self.counts_resident_generation = false;
                }
            }
            selected_admission_signal_if_waiting(&state)
        };
        self.bytes = bytes;
        self.resident_bytes -= resident_released;
        if let Some(next) = next {
            next.notify();
        }
    }

    /// Admits `additional_bytes` on the same governor and process-memory policy
    /// and folds them into this reservation. On failure, existing charges stay
    /// intact and no admission bytes are leaked.
    pub fn try_grow(
        &mut self,
        priority: RuntimeWorkPriority,
        additional_bytes: u64,
    ) -> Result<(), RuntimeAdmissionError> {
        if additional_bytes == 0 {
            return Ok(());
        }
        let Some(total) = self.bytes.checked_add(additional_bytes) else {
            self.governor.note_memory_refusal();
            return Err(admission_error_value(
                RuntimeAdmissionCode::MemorySaturated,
                u64::MAX,
                0,
                false,
            ));
        };
        if self.governor.process_memory_policy.is_none() {
            // The existing owner can absorb this charge directly. A separate
            // reservation is needed only to transfer process-policy backing.
            let backing = self.governor.charge_retained_memory(
                priority,
                additional_bytes,
                self.bytes,
                false,
            )?;
            debug_assert!(backing.is_none());
            self.bytes = total;
            return Ok(());
        }
        let mut extra = self.governor.reserve_retained_memory_with_floor(
            priority,
            additional_bytes,
            self.bytes,
            false,
        )?;
        if !self.merge(&mut extra) {
            // Only occurs when `self` was created as a resident-only owner
            // without a process-memory reservation while `extra` carries one.
            if self.process_memory.is_none() && extra.process_memory.is_some() {
                self.process_memory = extra.process_memory.take();
                self.bytes += extra.bytes;
                extra.bytes = 0;
            } else {
                unreachable!("compatible retained reservation from same governor must merge");
            }
        }
        Ok(())
    }

    /// Releases bytes above `bytes` back to the governor and its process-memory
    /// policy, waking waiting admissions when capacity frees up. Returns `false`
    /// without modifying charges if `bytes > self.bytes()`.
    pub fn try_shrink_to(&mut self, bytes: u64) -> bool {
        if bytes > self.bytes {
            return false;
        }
        if bytes < self.bytes {
            self.shrink_to(bytes);
        }
        true
    }

    /// Releases the process-memory reservation outside the governor lock and
    /// drains the byte charge so a composite drop (such as `ResultCharge`) can
    /// fold the governor-state update into one critical section.
    pub(super) fn drain_for_fused_drop(&mut self) -> u64 {
        self.process_memory.take();
        let resident_released = std::mem::take(&mut self.resident_bytes);
        let counts_generation = std::mem::take(&mut self.counts_resident_generation);
        if resident_released > 0 || counts_generation {
            let mut state = mutex_lock(&self.governor.state);
            state.superseded_resident_bytes = state
                .superseded_resident_bytes
                .saturating_sub(resident_released);
            if counts_generation {
                state.superseded_resident_generations =
                    state.superseded_resident_generations.saturating_sub(1);
            }
        }
        std::mem::take(&mut self.bytes)
    }
}

impl RuntimeGovernor {
    /// Checks whether `permit` belongs to this same governor.
    pub fn shares_governor_with(&self, permit: &RuntimePermit) -> bool {
        Arc::ptr_eq(&self.inner, &permit.governor)
    }

    pub(crate) fn elastic_memory_target(
        &self,
    ) -> Arc<dyn hawdb_core::RuntimeMemoryTarget + std::panic::RefUnwindSafe> {
        Arc::new(super::memory_target::GovernorMemoryTarget::new(&self.inner))
    }

    /// Admits retained memory without reserving CPU, task or I/O execution slots.
    ///
    /// Reserve before allocating state that may outlive or run alongside an
    /// active operation. Charges are enforced against this governor and its
    /// process-memory policy, and released when the returned token is dropped.
    pub fn reserve_retained_memory(
        &self,
        priority: RuntimeWorkPriority,
        bytes: u64,
    ) -> Result<RuntimeRetainedMemory, RuntimeAdmissionError> {
        self.inner.reserve_retained_memory(priority, bytes)
    }
}

impl RuntimePermit {
    /// Detaches this fixed-reservation permit's entire memory charge into a
    /// standalone [`RuntimeRetainedMemory`] token while keeping its CPU, task
    /// and I/O slots active.
    ///
    /// The transfer does not release and reacquire memory, so another owner
    /// cannot consume the capacity in between. Returns `None` if this permit
    /// uses a dynamic memory controller or has already been released.
    pub fn take_retained_memory(&mut self) -> Option<RuntimeRetainedMemory> {
        if self.released || self.memory_controller.is_some() || self.maintenance_memory.is_some() {
            return None;
        }
        let retained = RuntimeRetainedMemory {
            governor: Arc::clone(&self.governor),
            bytes: self.request.reserved_memory_bytes(),
            resident_bytes: 0,
            counts_resident_generation: false,
            process_memory: self.process_memory_reservation.take(),
        };
        self.request.memory_bytes = 0;
        self.request.result_bytes = 0;
        Some(retained)
    }

    /// Completes fixed-reservation work while preserving its entire memory charge.
    ///
    /// The transfer does not release and reacquire memory, so another owner cannot
    /// consume the capacity between preparation and execution. CPU, task and I/O
    /// slots are released before return. Retained state must be dropped before
    /// this token. Elastic maintenance permits cannot transfer their controller;
    /// they return `None` and release their resources normally.
    pub fn into_retained_memory(mut self) -> Option<RuntimeRetainedMemory> {
        if self.memory_controller.is_some() {
            return None;
        }
        let retained = RuntimeRetainedMemory {
            governor: Arc::clone(&self.governor),
            bytes: self.request.reserved_memory_bytes(),
            resident_bytes: 0,
            counts_resident_generation: false,
            process_memory: self.process_memory_reservation.take(),
        };
        self.request.memory_bytes = 0;
        self.request.result_bytes = 0;
        self.release_inner();
        Some(retained)
    }

    /// An empty retained-memory owner charged to this permit's governor.
    ///
    /// It holds no bytes and never refuses. Grow it only with
    /// [`RuntimeRetainedMemory::charge_resident`] for memory that is already
    /// resident; use [`Self::reserve_retained_memory`] for new allocations.
    pub fn resident_memory_owner(&self) -> RuntimeRetainedMemory {
        RuntimeRetainedMemory {
            governor: Arc::clone(&self.governor),
            bytes: 0,
            resident_bytes: 0,
            counts_resident_generation: false,
            process_memory: None,
        }
    }

    /// Admits extra memory for state that can survive this operation.
    ///
    /// Reserve before allocating that state. The original working-memory ceiling
    /// remains unchanged, so the two reservations overlap conservatively while
    /// work is active. Failure leaves both existing admission and counters intact.
    /// This does not bypass memory pressure or release another active owner's
    /// resources, and is not a permit to execute background cleanup.
    pub fn reserve_retained_memory(
        &self,
        bytes: u64,
    ) -> Result<RuntimeRetainedMemory, RuntimeAdmissionError> {
        self.governor
            .reserve_retained_memory(self.request.priority, bytes)
    }

    /// Reserves `bytes` against this permit's incremental maintenance floor
    /// controller when the permit belongs to a `RuntimeMaintenanceWork` owner.
    #[doc(hidden)]
    pub fn reserve_incremental_maintenance_memory(
        &self,
        bytes: u64,
    ) -> Result<Option<Box<dyn hawdb_core::RuntimeMemoryPermit>>, RuntimeAdmissionError> {
        let Some(controller) = &self.maintenance_memory else {
            return Ok(None);
        };
        if !controller.is_incremental() {
            return Ok(None);
        }
        controller
            .reserve_incremental_retained(bytes)
            .map(Some)
            .map_err(|error| match error {
                hawdb_core::RuntimeMemoryError::AdmissionDenied {
                    requested_bytes,
                    available_bytes,
                    retryable,
                } => admission_error_value(
                    RuntimeAdmissionCode::MemorySaturated,
                    requested_bytes,
                    available_bytes,
                    retryable,
                ),
                hawdb_core::RuntimeMemoryError::Pressure => {
                    admission_error_value(RuntimeAdmissionCode::MemoryPressure, bytes, 0, true)
                }
                hawdb_core::RuntimeMemoryError::ReservationExceeded {
                    requested_bytes,
                    available_bytes,
                } => admission_error_value(
                    RuntimeAdmissionCode::MemorySaturated,
                    requested_bytes,
                    available_bytes,
                    false,
                ),
                hawdb_core::RuntimeMemoryError::Closed
                | hawdb_core::RuntimeMemoryError::Stopped(_) => {
                    admission_error_value(RuntimeAdmissionCode::MemorySaturated, bytes, 0, false)
                }
            })
    }
}

impl RuntimeGovernorInner {
    pub(super) fn reserve_retained_memory(
        self: &Arc<Self>,
        priority: RuntimeWorkPriority,
        bytes: u64,
    ) -> Result<RuntimeRetainedMemory, RuntimeAdmissionError> {
        self.reserve_retained_memory_with_floor(priority, bytes, 0, false)
    }

    /// `irreducible_bytes` is subtracted from capacity (an owner's fixed
    /// charge). `progress_floor` lets a Foreground charge exceed the dynamic
    /// budget under [`incremental_progress_floor_admits`]; callers pass it
    /// only for a live incremental owner.
    pub(super) fn reserve_retained_memory_with_floor(
        self: &Arc<Self>,
        priority: RuntimeWorkPriority,
        bytes: u64,
        irreducible_bytes: u64,
        progress_floor: bool,
    ) -> Result<RuntimeRetainedMemory, RuntimeAdmissionError> {
        let process_memory =
            self.charge_retained_memory(priority, bytes, irreducible_bytes, progress_floor)?;
        Ok(RuntimeRetainedMemory::from_admitted(
            self.clone(),
            bytes,
            process_memory,
        ))
    }

    fn charge_retained_memory(
        &self,
        priority: RuntimeWorkPriority,
        bytes: u64,
        irreducible_bytes: u64,
        progress_floor: bool,
    ) -> Result<Option<ProcessMemoryReservation>, RuntimeAdmissionError> {
        let result = self.admit_retained_memory(priority, bytes, irreducible_bytes, progress_floor);
        if result.is_err() {
            self.note_memory_refusal();
        }
        result
    }

    fn admit_retained_memory(
        &self,
        priority: RuntimeWorkPriority,
        bytes: u64,
        irreducible_bytes: u64,
        progress_floor: bool,
    ) -> Result<Option<ProcessMemoryReservation>, RuntimeAdmissionError> {
        let mut state = mutex_lock(&self.state);
        let capacity = self.process_memory_policy.as_ref().map_or(
            state.limits.memory_capacity_bytes,
            |policy| {
                state
                    .limits
                    .memory_capacity_bytes
                    .min(policy.resident_limit_bytes())
            },
        );
        let capacity = capacity.saturating_sub(irreducible_bytes);
        if bytes > capacity {
            return Err(admission_error_value(
                RuntimeAdmissionCode::MemorySaturated,
                bytes,
                capacity,
                false,
            ));
        }
        if priority == RuntimeWorkPriority::Background
            && state.resources.memory.pressure == RuntimeMemoryPressure::Critical
        {
            return Err(admission_error_value(
                RuntimeAdmissionCode::MemoryPressure,
                bytes,
                0,
                true,
            ));
        }
        let available = state
            .limits
            .memory_budget_bytes
            .saturating_sub(state.admitted_memory_bytes);
        if bytes > available
            && !(progress_floor
                && priority == RuntimeWorkPriority::Foreground
                && incremental_progress_floor_admits(&state, bytes))
        {
            return Err(admission_error_value(
                RuntimeAdmissionCode::MemorySaturated,
                bytes,
                available,
                true,
            ));
        }
        let process_memory = self
            .process_memory_policy
            .as_ref()
            .map(|policy| {
                policy
                    .try_reserve(bytes)
                    .map_err(|error| RuntimeAdmissionError {
                        code: match error.code {
                            ProcessMemoryAdmissionCode::SampleUnavailable => {
                                RuntimeAdmissionCode::MemoryPressure
                            }
                            ProcessMemoryAdmissionCode::ResidentLimitExceeded => {
                                RuntimeAdmissionCode::MemorySaturated
                            }
                        },
                        requested: error.requested,
                        available: error.available,
                        retryable: error.retryable,
                    })
            })
            .transpose()?;
        state.admitted_memory_bytes += bytes;
        Ok(process_memory)
    }
}

/// The progress floor (#2003) for incremental charges of a Foreground owner
/// (#2070): when that owner is the governor's only active task, one of its
/// allocation charges may exceed the dynamic, availability-derived budget.
/// Everything this governor has admitted plus the charge must still fit both
/// the memory capacity and the sensed available memory; unsensed availability
/// means no floor. The caller guarantees the owner holds its execution permit,
/// so a single active Foreground task with no Background task is that owner.
fn incremental_progress_floor_admits(state: &RuntimeGovernorState, bytes: u64) -> bool {
    let Some(total) = state.admitted_memory_bytes.checked_add(bytes) else {
        return false;
    };
    state.active_foreground_tasks == 1
        && state.active_background_tasks == 0
        && total <= state.limits.memory_capacity_bytes
        && state
            .resources
            .memory
            .effective_available_bytes
            .is_some_and(|available| total <= available)
}

impl Drop for RuntimeRetainedMemory {
    fn drop(&mut self) {
        // Policy notifications may lock the governor; never deliver them under
        // its state lock. The temporary overlap is conservatively charged.
        let had_process_memory = self.process_memory.take().is_some();
        if self.bytes == 0 && !had_process_memory && !self.counts_resident_generation {
            return;
        }
        let next = {
            let mut state = mutex_lock(&self.governor.state);
            state.admitted_memory_bytes = state.admitted_memory_bytes.saturating_sub(self.bytes);
            if self.resident_bytes > 0 {
                state.superseded_resident_bytes = state
                    .superseded_resident_bytes
                    .saturating_sub(self.resident_bytes);
            }
            if self.counts_resident_generation {
                state.superseded_resident_generations =
                    state.superseded_resident_generations.saturating_sub(1);
            }
            selected_admission_signal_if_waiting(&state)
        };
        if let Some(next) = next {
            next.notify();
        }
    }
}

#[cfg(test)]
mod tests;
