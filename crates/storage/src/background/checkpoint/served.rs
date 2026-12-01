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

//! The governor charge of a checkpoint candidate's catch-up tail ends when
//! a store serves it (#2124).
//!
//! Accounting model:
//! - The runtime governor admits the working memory of running tasks.
//! - Resident out-of-core delta, whether a foreground commit wrote it or a
//!   checkpoint catch-up replayed it, is bounded by
//!   `max_out_of_core_delta_bytes`, not by the governor.
//! - A process therefore holds at most its runtime memory budget plus its
//!   delta limit (plus the fixed caches and their own budgets).
//!
//! While a candidate is private its decoded tail duplicates records the
//! serving store holds: it is the checkpoint owner's working memory and the
//! governor charges it. Every permit reserved through a task wrapped by
//! [`CheckpointServedCharges::attribute`] is recorded here. The step that
//! makes a store serve the candidate's data (frontend adoption, or the direct
//! publication into the caller's store) calls [`CheckpointServedCharges::release`],
//! which drops the governor permit of every recorded lease that is still
//! alive, wherever the lease now sits (decoded value inventories, copied
//! rows, page growth). The allocations stay; whoever still shares them (a
//! held snapshot, a retired store) keeps the data but not the charge, and
//! dropping a released lease later releases nothing a second time. A refused
//! or discarded handoff releases too, so no path keeps the charge alive.
//!
//! What one release can free. Only a candidate's catch-up work context records
//! here (the automatic owner's catch-up and `catch_up_with_task_context`;
//! never preparation, which builds the base), and a debug assertion refuses
//! any reservation outside the `CatchUp` charge stage. So at the release the
//! live recorded leases are the caught-up tail only: its decoded values, the
//! map pages copied or grown to hold it, and decode cells the allocation
//! inventory keeps admitted conservatively after their transient backing was
//! replaced. None is a round's own buffer or base-building memory: those are
//! reserved in other stages and stay charged. The release is therefore not
//! bounded by the delta estimate (`delta_bytes`): with 4 KiB values it was
//! about 1.9x the estimate, and about 56x for a tail of 4,096 tiny nodes
//! (19,064,656 B against 339,968 B), the page copies and conservative cells
//! dominating. That is the charge the tail had before #2124 too; it then
//! never ended. Open-time WAL recovery replays without a work context, so its
//! decoded values never enter a decode inventory or this tracker.

use super::attribution::CheckpointChargeSource;
use hawdb_core::{
    RuntimeMemoryController, RuntimeMemoryError, RuntimeMemoryPermit, RuntimeTaskContext,
};
use std::sync::{Arc, Mutex, Weak};

type Lease = Mutex<Option<Box<dyn RuntimeMemoryPermit>>>;

/// The catch-up leases of one checkpoint candidate.
#[doc(hidden)]
#[derive(Debug, Default)]
pub struct CheckpointServedCharges {
    leases: Mutex<LeaseList>,
}

#[derive(Debug, Default)]
struct LeaseList {
    leases: Vec<Weak<Lease>>,
    /// Pruning threshold: dead entries are dropped when the list reaches it,
    /// so the list stays proportional to the live leases.
    prune_at: usize,
}

impl CheckpointServedCharges {
    pub fn new() -> Arc<Self> {
        Arc::new(Self::default())
    }

    /// `task` with its memory controller wrapped so every permit it reserves
    /// is recorded here. A task without a controller is returned unchanged.
    pub fn attribute(self: &Arc<Self>, task: RuntimeTaskContext) -> RuntimeTaskContext {
        match task.memory_controller().cloned() {
            Some(inner) => task.with_memory_controller(Arc::new(ServedController {
                inner,
                charges: self.clone(),
            })),
            None => task,
        }
    }

    /// Releases the governor charge of every recorded lease still alive and
    /// forgets them. Leases reserved afterwards are recorded again. Returns
    /// the bytes released.
    pub fn release(&self) -> u64 {
        let leases = std::mem::take(&mut *self.lock()).leases;
        let mut released = 0u64;
        for lease in leases {
            let Some(lease) = lease.upgrade() else {
                continue;
            };
            // Drop the permit outside its cell's lock: it may wake waiters.
            let permit = lease
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner())
                .take();
            if let Some(permit) = permit {
                released = released.saturating_add(permit.bytes());
            }
        }
        released
    }

    fn record(&self, lease: &Arc<Lease>) {
        let mut list = self.lock();
        if list.leases.len() >= list.prune_at {
            list.leases.retain(|lease| lease.strong_count() > 0);
            list.prune_at = list.leases.len().saturating_mul(2).max(64);
        }
        list.leases.push(Arc::downgrade(lease));
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, LeaseList> {
        self.leases
            .lock()
            .unwrap_or_else(|error| error.into_inner())
    }
}

#[derive(Debug)]
struct ServedController {
    inner: Arc<dyn RuntimeMemoryController>,
    charges: Arc<CheckpointServedCharges>,
}

impl RuntimeMemoryController for ServedController {
    fn reserve_ahead(&self, bytes: u64) -> Result<u64, RuntimeMemoryError> {
        self.inner.reserve_ahead(bytes)
    }

    fn reserve(
        &self,
        bytes: u64,
        ceiling: u64,
    ) -> Result<Box<dyn RuntimeMemoryPermit>, RuntimeMemoryError> {
        // Only catch-up replay may record here: what it reserves becomes the
        // candidate's resident delta. A round's own buffers or base-building
        // memory recorded here would lose their charge at adoption while
        // still in use (#2124).
        debug_assert_eq!(
            CheckpointChargeSource::current(),
            CheckpointChargeSource::CatchUp,
            "only checkpoint catch-up may reserve through served charges"
        );
        let permit = self.inner.reserve(bytes, ceiling)?;
        let lease = Arc::new(Mutex::new(Some(permit)));
        self.charges.record(&lease);
        Ok(Box::new(ServedPermit { bytes, lease }))
    }
}

/// A recorded lease. Its permit is gone once the charges were released.
#[derive(Debug)]
struct ServedPermit {
    bytes: u64,
    lease: Arc<Lease>,
}

impl ServedPermit {
    fn cell(&self) -> std::sync::MutexGuard<'_, Option<Box<dyn RuntimeMemoryPermit>>> {
        self.lease
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }
}

impl RuntimeMemoryPermit for ServedPermit {
    fn bytes(&self) -> u64 {
        self.bytes
    }

    fn as_any_mut(&mut self) -> Option<&mut dyn std::any::Any> {
        Some(self)
    }

    /// Merges two recorded leases while both still hold their permits; a
    /// released lease has nothing left to merge.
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
        let Some(bytes) = self.bytes.checked_add(source.bytes) else {
            return Err(incoming);
        };
        let moved = source.cell().take();
        let Some(moved) = moved else {
            return Err(incoming);
        };
        let result = match self.cell().as_mut() {
            Some(target) => target.merge(moved),
            None => Err(moved),
        };
        match result {
            Ok(()) => {
                self.bytes = bytes;
                source.bytes = 0;
                Ok(())
            }
            Err(moved) => {
                *source.cell() = Some(moved);
                Err(incoming)
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::background::checkpoint::charge_tests::BudgetController;
    use std::sync::atomic::Ordering;

    #[test]
    fn release_drops_live_permits_once_and_records_new_ones_again() {
        let controller = BudgetController::new(1 << 20);
        let charges = CheckpointServedCharges::new();
        let task = charges
            .attribute(RuntimeTaskContext::default().with_memory_controller(controller.clone()));
        let _catch_up = super::super::CheckpointChargeScope::enter(CheckpointChargeSource::CatchUp);
        let kept = task.reserve_working_memory(100).unwrap().unwrap();
        let other = task.reserve_working_memory(50).unwrap().unwrap();
        drop(task.reserve_working_memory(7).unwrap());
        assert_eq!(controller.live.load(Ordering::SeqCst), 150);

        assert_eq!(charges.release(), 150);
        assert_eq!(controller.live.load(Ordering::SeqCst), 0);
        // The holders keep their leases; dropping them releases nothing twice.
        assert_eq!(kept.bytes(), 100);
        drop((kept, other));
        assert_eq!(controller.live.load(Ordering::SeqCst), 0);
        assert_eq!(charges.release(), 0);

        let later = task.reserve_working_memory(5).unwrap().unwrap();
        assert_eq!(controller.live.load(Ordering::SeqCst), 5);
        assert_eq!(charges.release(), 5);
        drop(later);
        assert_eq!(controller.live.load(Ordering::SeqCst), 0);
    }

    /// Memory reserved outside catch-up (a round's own buffers, the base
    /// being built) must never be recorded: adoption would un-charge it
    /// while it is still in use.
    #[test]
    #[cfg(debug_assertions)]
    #[should_panic(expected = "only checkpoint catch-up may reserve through served charges")]
    fn reservations_outside_catch_up_are_refused() {
        let controller = BudgetController::new(1 << 20);
        let charges = CheckpointServedCharges::new();
        let task = charges
            .attribute(RuntimeTaskContext::default().with_memory_controller(controller.clone()));
        let _writer =
            super::super::CheckpointChargeScope::enter(CheckpointChargeSource::WriterRecords);
        drop(task.reserve_working_memory(1));
    }
}
