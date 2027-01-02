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

//! Actual background allocations share one working ceiling. Reserved work
//! retains its original working/process reservation through the last lease.
//! Incremental work charges each allocation separately and keeps a fixed
//! controller reservation through its final owner, without retaining execution.

use super::*;
use hawdb_core::{RuntimeMemoryController, RuntimeMemoryError, RuntimeMemoryPermit};

mod incremental;

#[derive(Debug)]
pub(super) struct GovernorMemoryController {
    governor: Arc<RuntimeGovernorInner>,
    /// The working ceiling. Only an incremental owner may raise it after
    /// binding (`RuntimeMaintenanceWork::raise_working_ceiling`): each of its
    /// charges is still admitted against the governor individually.
    ceiling: AtomicU64,
    incremental: bool,
    /// The owner's admission priority. Incremental charges are made at this
    /// priority: Background charges shed under critical pressure, Foreground
    /// charges do not and may take the incremental progress floor.
    priority: RuntimeWorkPriority,
    state: Mutex<WorkingMemoryState>,
    /// Mirrors `!state.active` for the lock-free pooled-admission check.
    closed: std::sync::atomic::AtomicBool,
}

#[derive(Debug)]
struct WorkingMemoryState {
    active: bool,
    charged_bytes: u64,
    peak_charged_bytes: u64,
    /// Whether the owning maintenance work currently holds its execution
    /// permit. Only a live owner can be the governor's sole active task.
    execution_live: bool,
    reservation: Option<WorkingMemoryReservation>,
    /// Incremental mode: memory admitted up front for this owner's
    /// allocations (#2081). Leases draw on it before charging the governor.
    floor: Option<RuntimeRetainedMemory>,
    /// Bytes of `floor` that live leases hold.
    floor_used: u64,
    /// The unused part of `floor` was returned; leases still holding part of
    /// it return their share when they drop.
    floor_released: bool,
}

impl WorkingMemoryState {
    fn floor_bytes(&self) -> u64 {
        self.floor.as_ref().map_or(0, RuntimeRetainedMemory::bytes)
    }

    /// Returns `bytes` of floor held by a dropped or merged lease.
    fn return_floor(&mut self, bytes: u64) {
        if bytes == 0 {
            return;
        }
        self.floor_used -= bytes;
        if self.floor_released
            && let Some(floor) = &mut self.floor
        {
            floor.shrink_to(floor.bytes() - bytes);
        }
    }
}

#[derive(Debug)]
struct WorkingMemoryReservation {
    governor: Arc<RuntimeGovernorInner>,
    bytes: u64,
    process_memory: Option<ProcessMemoryReservation>,
}

#[derive(Debug)]
struct GovernorMemoryPermit {
    controller: Arc<GovernorMemoryController>,
    bytes: u64,
    charged_bytes: u64,
}

#[derive(Debug)]
pub(super) struct GovernorMemoryBinding(pub(super) Arc<GovernorMemoryController>);

impl GovernorMemoryController {
    pub(super) fn new(
        governor: Arc<RuntimeGovernorInner>,
        request: RuntimeWorkRequest,
        process_memory: Option<ProcessMemoryReservation>,
    ) -> Self {
        Self {
            governor: governor.clone(),
            ceiling: AtomicU64::new(request.memory_bytes),
            incremental: false,
            priority: request.priority,
            closed: std::sync::atomic::AtomicBool::new(false),
            state: Mutex::new(WorkingMemoryState {
                active: true,
                charged_bytes: 0,
                peak_charged_bytes: 0,
                floor: None,
                floor_used: 0,
                floor_released: false,
                execution_live: false,
                reservation: Some(WorkingMemoryReservation {
                    governor,
                    bytes: request.reserved_memory_bytes(),
                    process_memory,
                }),
            }),
        }
    }

    /// Tracks cumulative working-memory charges against a caller permit's
    /// existing governor reservation (#2078) without admitting again or
    /// double-charging `admitted_memory_bytes`.
    pub(super) fn new_for_caller_permit(
        governor: Arc<RuntimeGovernorInner>,
        ceiling_bytes: u64,
    ) -> Self {
        Self {
            governor,
            ceiling: AtomicU64::new(ceiling_bytes),
            incremental: false,
            priority: RuntimeWorkPriority::Foreground,
            closed: std::sync::atomic::AtomicBool::new(false),
            state: Mutex::new(WorkingMemoryState {
                active: true,
                charged_bytes: 0,
                peak_charged_bytes: 0,
                floor: None,
                floor_used: 0,
                floor_released: false,
                execution_live: false,
                reservation: None,
            }),
        }
    }

    pub(super) fn enable_incremental(&mut self, ceiling: u64) {
        *self.ceiling.get_mut() = ceiling;
        self.incremental = true;
    }

    pub(super) fn ceiling(&self) -> u64 {
        self.ceiling.load(Ordering::Acquire)
    }

    pub(super) fn is_incremental(&self) -> bool {
        self.incremental
    }

    pub(super) fn reserve_incremental_retained(
        self: &Arc<Self>,
        bytes: u64,
    ) -> Result<Box<dyn RuntimeMemoryPermit>, RuntimeMemoryError> {
        self.reserve_incremental(bytes, u64::MAX)
    }

    pub(super) fn split_floor_reservation(
        &self,
        floor_bytes: u64,
    ) -> Option<ProcessMemoryReservation> {
        let mut state = mutex_lock(&self.state);
        let reservation = state.reservation.as_mut()?;
        reservation.bytes -= floor_bytes;
        reservation
            .process_memory
            .as_mut()
            .map(|process| process.split_off(floor_bytes))
    }

    /// Raises an incremental owner's working ceiling to `bytes`; never
    /// lowers it, and leaves a reserved-mode ceiling unchanged. Returns
    /// whether the ceiling changed.
    pub(super) fn raise_ceiling(&self, bytes: u64) -> bool {
        self.incremental && self.ceiling.fetch_max(bytes, Ordering::AcqRel) < bytes
    }

    /// Installs memory admitted up front for this incremental owner.
    pub(super) fn set_floor(&self, floor: RuntimeRetainedMemory) {
        let mut state = mutex_lock(&self.state);
        debug_assert!(state.floor.is_none() && self.incremental);
        state.floor = Some(floor);
    }

    /// Returns the part of the up-front floor that no live lease holds.
    pub(super) fn release_unused_floor(&self) {
        let mut state = mutex_lock(&self.state);
        state.floor_released = true;
        let used = state.floor_used;
        if let Some(floor) = &mut state.floor
            && floor.bytes() > used
        {
            floor.shrink_to(used);
        }
    }

    /// Records whether the owner holds its execution permit, which decides
    /// whether a Foreground incremental charge may take the progress floor.
    pub(super) fn set_execution_live(&self, live: bool) {
        mutex_lock(&self.state).execution_live = live;
    }

    pub(super) fn report(&self) -> RuntimeMaintenanceMemoryReport {
        let state = mutex_lock(&self.state);
        RuntimeMaintenanceMemoryReport {
            incremental: self.incremental,
            working_ceiling_bytes: self.ceiling(),
            upfront_reserved_bytes: state.reservation.as_ref().map_or(0, |owner| owner.bytes),
            upfront_floor_bytes: state.floor_bytes(),
            live_accounted_bytes: state.charged_bytes,
            peak_accounted_bytes: state.peak_charged_bytes,
        }
    }

    pub(super) fn close(&self) {
        let reservation = {
            let mut state = mutex_lock(&self.state);
            state.active = false;
            self.closed.store(true, Ordering::Release);
            if state.charged_bytes == 0 && !self.incremental {
                state.reservation.take()
            } else {
                None
            }
        };
        // Process-memory notifications may lock the governor. Drop both
        // reservations outside the ledger lock, including on zero usage.
        drop(reservation);
    }
}

impl RuntimeMemoryController for GovernorMemoryBinding {
    /// `None` once the owner closed, and under `Critical` pressure for
    /// Background charges. Two atomic loads.
    fn pooled_admission(&self) -> Option<u64> {
        if self.0.closed.load(Ordering::Acquire) {
            return None;
        }
        let (critical, epoch) = self.0.governor.memory_admission();
        let shed = self.0.priority == RuntimeWorkPriority::Background;
        (!(critical && shed)).then_some(epoch)
    }

    /// Incremental owners grow their up-front floor by what `bytes` needs
    /// beyond its free part; the admission is refused, not retryable, when
    /// the owner, its floor and the extension exceed the memory capacity, and
    /// retryable when other work holds the memory (#2081). Released floors and
    /// reserved-mode owners admit nothing in advance.
    fn reserve_ahead(&self, bytes: u64) -> Result<u64, RuntimeMemoryError> {
        if !self.0.incremental {
            return Ok(0);
        }
        let mut state = mutex_lock(&self.0.state);
        if !state.active {
            return Err(RuntimeMemoryError::Closed);
        }
        if state.floor_released {
            return Ok(0);
        }
        let free = state.floor_bytes() - state.floor_used;
        let Some(extra) = bytes.checked_sub(free).filter(|extra| *extra > 0) else {
            return Ok(0);
        };
        let owner = state.reservation.as_ref().map_or(0, |owner| owner.bytes);
        let mut extension = self
            .0
            .governor
            .reserve_retained_memory_with_floor(
                self.0.priority,
                extra,
                owner + state.floor_bytes(),
                false,
            )
            .map_err(|error| RuntimeMemoryError::AdmissionDenied {
                requested_bytes: error.requested,
                available_bytes: error.available,
                retryable: error.retryable,
            })?;
        match &mut state.floor {
            Some(floor) => {
                if !floor.merge(&mut extension) {
                    // Both come from this governor and its process policy.
                    return Err(RuntimeMemoryError::AdmissionDenied {
                        requested_bytes: extra,
                        available_bytes: 0,
                        retryable: false,
                    });
                }
            }
            None => state.floor = Some(extension),
        }
        Ok(extra)
    }

    fn reserve(
        &self,
        bytes: u64,
        ceiling: u64,
    ) -> Result<Box<dyn RuntimeMemoryPermit>, RuntimeMemoryError> {
        if self.0.incremental {
            return self.0.reserve_incremental(bytes, ceiling);
        }
        if self.0.priority == RuntimeWorkPriority::Background
            && mutex_lock(&self.0.governor.state).resources.memory.pressure
                == RuntimeMemoryPressure::Critical
        {
            self.0.governor.note_memory_refusal();
            return Err(RuntimeMemoryError::Pressure);
        }
        let mut state = mutex_lock(&self.0.state);
        if !state.active {
            return Err(RuntimeMemoryError::Closed);
        }
        let available = self
            .0
            .ceiling()
            .min(ceiling)
            .saturating_sub(state.charged_bytes);
        // The lease itself owns one allocation. Include its concrete payload
        // before allocating it; allocator metadata is a platform assumption.
        let Some(charged) = bytes
            .checked_add(std::mem::size_of::<GovernorMemoryPermit>() as u64)
            .filter(|charged| *charged <= available)
        else {
            drop(state);
            self.0.governor.note_memory_refusal();
            return Err(RuntimeMemoryError::ReservationExceeded {
                requested_bytes: bytes
                    .saturating_add(std::mem::size_of::<GovernorMemoryPermit>() as u64),
                available_bytes: available,
            });
        };
        state.charged_bytes += charged;
        state.peak_charged_bytes = state.peak_charged_bytes.max(state.charged_bytes);
        drop(state);
        Ok(Box::new(GovernorMemoryPermit {
            controller: self.0.clone(),
            bytes,
            charged_bytes: charged,
        }))
    }
}

impl RuntimeMemoryPermit for GovernorMemoryPermit {
    fn bytes(&self) -> u64 {
        self.bytes
    }

    fn shrink_to(&mut self, bytes: u64) -> bool {
        let Some(released) = self.bytes.checked_sub(bytes) else {
            return false;
        };
        mutex_lock(&self.controller.state).charged_bytes -= released;
        self.bytes = bytes;
        self.charged_bytes -= released;
        true
    }

    fn as_any_mut(&mut self) -> Option<&mut dyn std::any::Any> {
        Some(self)
    }

    fn merge(
        &mut self,
        mut incoming: Box<dyn RuntimeMemoryPermit>,
    ) -> Result<(), Box<dyn RuntimeMemoryPermit>> {
        let Some(source) = incoming
            .as_any_mut()
            .and_then(|value| value.downcast_mut::<Self>())
        else {
            return Err(incoming);
        };
        if !Arc::ptr_eq(&self.controller, &source.controller) {
            return Err(incoming);
        }
        let Some(bytes) = self.bytes.checked_add(source.bytes) else {
            return Err(incoming);
        };
        let Some(charged) = self.charged_bytes.checked_add(source.charged_bytes) else {
            return Err(incoming);
        };
        // Transfer all charges before destroying the redundant permit. Its
        // zero-charge destructor cannot release the closed controller owner.
        self.bytes = bytes;
        self.charged_bytes = charged;
        source.bytes = 0;
        source.charged_bytes = 0;
        drop(incoming);
        // Refund only the concrete permit payload that was just destroyed.
        // Backing bytes, the surviving permit and the original owner stay live.
        let released = std::mem::size_of::<Self>() as u64;
        {
            let mut state = mutex_lock(&self.controller.state);
            state.charged_bytes -= released;
        }
        self.charged_bytes -= released;
        Ok(())
    }
}

impl Drop for GovernorMemoryPermit {
    fn drop(&mut self) {
        let reservation = {
            let mut state = mutex_lock(&self.controller.state);
            state.charged_bytes -= self.charged_bytes;
            if !state.active && state.charged_bytes == 0 {
                state.reservation.take()
            } else {
                None
            }
        };
        drop(reservation);
    }
}

impl Drop for WorkingMemoryReservation {
    fn drop(&mut self) {
        self.process_memory.take();
        let next = {
            let mut state = mutex_lock(&self.governor.state);
            state.admitted_memory_bytes = state.admitted_memory_bytes.saturating_sub(self.bytes);
            selected_admission_signal_if_waiting(&state)
        };
        if let Some(next) = next {
            next.notify();
        }
    }
}

#[cfg(test)]
mod tests;
