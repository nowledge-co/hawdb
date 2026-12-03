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
//! [`CheckpointServedCharges::attribute`] is recorded here, small ones as
//! draws on one pooled lease (#2163). The step that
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

/// Governor granularity of the catch-up lease pool (#2163): the pool takes
/// governor memory in chunks of this size and hands it out to the replayed
/// allocations without another governor round trip.
const POOL_CHUNK_BYTES: u64 = 256 * 1024;
/// Allocations above this size take their own recorded lease, so one chunk
/// always covers several draws.
const POOL_MAX_DRAW_BYTES: u64 = POOL_CHUNK_BYTES / 4;
/// The heap payload of one draw, charged with it.
const DRAW_PAYLOAD_BYTES: u64 = std::mem::size_of::<PooledPermit>() as u64;

/// The catch-up leases of one checkpoint candidate.
///
/// Catch-up replays commits through many small allocations (decoded values,
/// copied map pages, inventory cells). Charging each of them to the governor
/// cost most of the replay's CPU (#2163). They are drawn instead from one
/// pooled lease: the pool reserves [`POOL_CHUNK_BYTES`] chunks from the
/// governor, a draw only moves a counter, and a dropped draw returns its
/// bytes to the pool. The governor therefore still charges every live draw
/// (the pool never hands out more than it reserved), plus less than two
/// chunks of slack: chunks the live draws no longer need are returned as
/// soon as the slack reaches two chunks. A chunk the governor refuses falls
/// back to the exact per-allocation lease, so pooling never refuses what an
/// exact reservation would admit.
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
    pool: Pool,
}

#[derive(Debug, Default)]
struct Pool {
    /// Bumped by every release: draws of an earlier generation no longer
    /// hold a charge, so dropping them returns nothing.
    generation: u64,
    chunks: Vec<Box<dyn RuntimeMemoryPermit>>,
    /// The bytes the chunks cover.
    reserved: u64,
    /// The bytes live draws of this generation hold, at most `reserved`.
    drawn: u64,
    /// The lowest memory ceiling any current chunk was reserved under. A
    /// draw under a lower ceiling (a resumed context with a smaller
    /// reservation) must not use slack admitted under the higher one, so it
    /// takes the exact per-allocation path instead.
    ceiling: Option<u64>,
}

impl Pool {
    /// Draws `charged` bytes when the chunks cover them.
    fn admits_ceiling(&self, ceiling: u64) -> bool {
        self.ceiling.is_none_or(|admitted| ceiling >= admitted)
    }

    fn draw(&mut self, charged: u64) -> Option<u64> {
        (self.reserved - self.drawn >= charged).then(|| {
            self.drawn += charged;
            self.generation
        })
    }

    /// Returns a draw and detaches the chunks no longer needed, to be
    /// dropped outside the lock.
    fn give_back(&mut self, generation: u64, charged: u64) -> Vec<Box<dyn RuntimeMemoryPermit>> {
        if generation != self.generation {
            return Vec::new();
        }
        self.drawn -= charged;
        let mut surplus = Vec::new();
        while self.reserved - self.drawn >= 2 * POOL_CHUNK_BYTES {
            let Some(chunk) = self.chunks.pop() else {
                break;
            };
            self.reserved -= chunk.bytes();
            surplus.push(chunk);
        }
        if self.chunks.is_empty() {
            self.ceiling = None;
        }
        surplus
    }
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
    /// the bytes released: the pooled chunks and the separate leases.
    pub fn release(&self) -> u64 {
        let (leases, chunks) = {
            let mut list = self.lock();
            let pool = &mut list.pool;
            pool.generation = pool.generation.wrapping_add(1);
            pool.reserved = 0;
            pool.drawn = 0;
            pool.ceiling = None;
            let chunks = std::mem::take(&mut pool.chunks);
            (std::mem::take(&mut list.leases), chunks)
        };
        let mut released = chunks.iter().map(|chunk| chunk.bytes()).sum::<u64>();
        drop(chunks);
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

    /// The governor bytes the pool holds and the bytes its live draws hold.
    #[cfg(test)]
    fn pool_bytes(&self) -> (u64, u64) {
        let list = self.lock();
        (list.pool.reserved, list.pool.drawn)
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

impl ServedController {
    /// Draws a small allocation from the pool, growing it by one chunk when
    /// needed. `None` when the governor refuses the chunk: the caller then
    /// reserves the allocation exactly.
    fn draw(&self, bytes: u64, ceiling: u64) -> Option<Box<dyn RuntimeMemoryPermit>> {
        let charged = bytes + DRAW_PAYLOAD_BYTES;
        loop {
            let mut list = self.charges.lock();
            if !list.pool.admits_ceiling(ceiling) {
                return None;
            }
            if let Some(generation) = list.pool.draw(charged) {
                return Some(Box::new(PooledPermit {
                    charges: self.charges.clone(),
                    generation,
                    bytes,
                    charged,
                }));
            }
            drop(list);
            // Reserve outside the pool's lock: the governor may wake waiters.
            let chunk = self.inner.reserve(POOL_CHUNK_BYTES, ceiling).ok()?;
            let mut list = self.charges.lock();
            list.pool.reserved += chunk.bytes();
            list.pool.chunks.push(chunk);
            list.pool.ceiling = Some(list.pool.ceiling.map_or(ceiling, |c| c.min(ceiling)));
        }
    }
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
        if bytes <= POOL_MAX_DRAW_BYTES
            && let Some(permit) = self.draw(bytes, ceiling)
        {
            return Ok(permit);
        }
        let permit = self.inner.reserve(bytes, ceiling)?;
        let lease = Arc::new(Mutex::new(Some(permit)));
        self.charges.record(&lease);
        Ok(Box::new(ServedPermit { bytes, lease }))
    }
}

/// A draw on the pool of one candidate's catch-up leases.
#[derive(Debug)]
struct PooledPermit {
    charges: Arc<CheckpointServedCharges>,
    generation: u64,
    bytes: u64,
    /// `bytes` and this draw's own payload.
    charged: u64,
}

impl RuntimeMemoryPermit for PooledPermit {
    fn bytes(&self) -> u64 {
        self.bytes
    }

    fn as_any_mut(&mut self) -> Option<&mut dyn std::any::Any> {
        Some(self)
    }

    /// Merges two draws of the same pool generation; the merged draw keeps
    /// both charges.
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
        if !Arc::ptr_eq(&self.charges, &source.charges) || self.generation != source.generation {
            return Err(incoming);
        }
        let (Some(bytes), Some(charged)) = (
            self.bytes.checked_add(source.bytes),
            self.charged.checked_add(source.charged),
        ) else {
            return Err(incoming);
        };
        self.bytes = bytes;
        self.charged = charged;
        source.bytes = 0;
        source.charged = 0;
        Ok(())
    }
}

impl Drop for PooledPermit {
    fn drop(&mut self) {
        if self.charged == 0 {
            return;
        }
        let surplus = self
            .charges
            .lock()
            .pool
            .give_back(self.generation, self.charged);
        // Dropped outside the pool's lock: it may wake governor waiters.
        drop(surplus);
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

    fn catch_up_task(
        budget: u64,
    ) -> (
        Arc<BudgetController>,
        Arc<CheckpointServedCharges>,
        RuntimeTaskContext,
    ) {
        let controller = BudgetController::new(budget);
        let charges = CheckpointServedCharges::new();
        let task = charges
            .attribute(RuntimeTaskContext::default().with_memory_controller(controller.clone()));
        (controller, charges, task)
    }

    /// Slack admitted under one memory ceiling is not reused by a draw under
    /// a lower one (a resumed context with a smaller reservation): that draw
    /// takes the exact per-allocation path, so the pool never lets catch-up
    /// exceed the ceiling it was called with.
    #[test]
    fn a_lower_ceiling_does_not_draw_on_slack_admitted_under_a_higher_one() {
        let (controller, charges, _task) = catch_up_task(64 << 20);
        let _catch_up = super::super::CheckpointChargeScope::enter(CheckpointChargeSource::CatchUp);
        let served = ServedController {
            inner: controller.clone(),
            charges: charges.clone(),
        };
        let live = || controller.live.load(Ordering::SeqCst);
        let high = served.reserve(100, 32 << 20).unwrap();
        assert_eq!(live(), POOL_CHUNK_BYTES);
        assert_eq!(
            charges.pool_bytes(),
            (POOL_CHUNK_BYTES, 100 + DRAW_PAYLOAD_BYTES)
        );
        // Plenty of slack remains, but not under this smaller ceiling.
        let low = served.reserve(100, POOL_CHUNK_BYTES / 2).unwrap();
        assert_eq!(
            charges.pool_bytes(),
            (POOL_CHUNK_BYTES, 100 + DRAW_PAYLOAD_BYTES)
        );
        assert_eq!(live(), POOL_CHUNK_BYTES + 100);
        // An equal or higher ceiling draws on the pool again.
        let again = served.reserve(100, 32 << 20).unwrap();
        assert_eq!(
            charges.pool_bytes(),
            (POOL_CHUNK_BYTES, 2 * (100 + DRAW_PAYLOAD_BYTES))
        );
        drop((high, low, again));
        assert_eq!(charges.release(), POOL_CHUNK_BYTES);
        assert_eq!(live(), 0);
    }

    /// Allocations above the pool's draw size keep their own recorded lease.
    #[test]
    fn release_drops_live_permits_once_and_records_new_ones_again() {
        let (controller, charges, task) = catch_up_task(1 << 20);
        let _catch_up = super::super::CheckpointChargeScope::enter(CheckpointChargeSource::CatchUp);
        let large = POOL_MAX_DRAW_BYTES + 1;
        let kept = task.reserve_working_memory(large).unwrap().unwrap();
        let other = task.reserve_working_memory(large + 50).unwrap().unwrap();
        drop(task.reserve_working_memory(large + 7).unwrap());
        assert_eq!(controller.live.load(Ordering::SeqCst), 2 * large + 50);

        assert_eq!(charges.release(), 2 * large + 50);
        assert_eq!(controller.live.load(Ordering::SeqCst), 0);
        // The holders keep their leases; dropping them releases nothing twice.
        assert_eq!(kept.bytes(), large);
        drop((kept, other));
        assert_eq!(controller.live.load(Ordering::SeqCst), 0);
        assert_eq!(charges.release(), 0);

        let later = task.reserve_working_memory(large + 5).unwrap().unwrap();
        assert_eq!(controller.live.load(Ordering::SeqCst), large + 5);
        assert_eq!(charges.release(), large + 5);
        drop(later);
        assert_eq!(controller.live.load(Ordering::SeqCst), 0);
    }

    /// Small catch-up allocations draw on one pooled lease (#2163): the
    /// governor sees one chunk reservation, not one per allocation, yet
    /// always covers every live draw, keeps less than two chunks of slack,
    /// and the release ends the whole pool's charge once.
    #[test]
    fn small_allocations_draw_on_one_pooled_lease_within_two_chunks_of_slack() {
        let (controller, charges, task) = catch_up_task(64 << 20);
        let _catch_up = super::super::CheckpointChargeScope::enter(CheckpointChargeSource::CatchUp);
        let live = || controller.live.load(Ordering::SeqCst);
        let mut held = (0..1_000)
            .map(|_| task.reserve_working_memory(100).unwrap().unwrap())
            .collect::<Vec<_>>();
        // 1,000 draws of 100 bytes and their payload fit one chunk.
        assert_eq!(live(), POOL_CHUNK_BYTES);
        assert_eq!(charges.pool_bytes().1, 1_000 * (100 + DRAW_PAYLOAD_BYTES));
        // Growing past the pool takes further chunks only as needed.
        held.extend((0..100).map(|_| {
            task.reserve_working_memory(POOL_MAX_DRAW_BYTES)
                .unwrap()
                .unwrap()
        }));
        let (reserved, drawn) = charges.pool_bytes();
        assert_eq!(live(), reserved);
        assert!(drawn <= reserved && reserved < drawn + POOL_CHUNK_BYTES);
        // Dropping draws returns surplus chunks: slack stays below two chunks.
        while held.len() > 10 {
            drop(held.pop());
            let (reserved, drawn) = charges.pool_bytes();
            assert_eq!(live(), reserved);
            assert!(drawn <= reserved && reserved - drawn < 2 * POOL_CHUNK_BYTES);
        }
        // Two draws of one generation merge; the merged draw keeps both.
        let mut merged = held.pop().unwrap();
        let bytes = merged.bytes() + held.last().unwrap().bytes();
        merged.merge(held.pop().unwrap()).unwrap();
        assert_eq!(merged.bytes(), bytes);
        let reserved = charges.pool_bytes().0;
        assert_eq!(charges.release(), reserved);
        assert_eq!(live(), 0);
        // Released draws hold no charge and cannot merge with new ones.
        let fresh = task.reserve_working_memory(10).unwrap().unwrap();
        let fresh = merged.merge(fresh).unwrap_err();
        drop((merged, held));
        assert_eq!(
            charges.pool_bytes(),
            (POOL_CHUNK_BYTES, 10 + DRAW_PAYLOAD_BYTES)
        );
        drop(fresh);
        assert_eq!(live(), POOL_CHUNK_BYTES);
        assert_eq!(charges.release(), POOL_CHUNK_BYTES);
        assert_eq!(live(), 0);
    }

    /// Near the budget a refused chunk falls back to the exact lease: the
    /// pool refuses nothing an exact reservation admits, and records no
    /// refusal for the chunk.
    #[test]
    fn refused_chunk_falls_back_to_the_exact_lease() {
        let (controller, charges, task) = catch_up_task(1_000);
        let _catch_up = super::super::CheckpointChargeScope::enter(CheckpointChargeSource::CatchUp);
        let permit = task.reserve_working_memory(100).unwrap().unwrap();
        assert_eq!(controller.live.load(Ordering::SeqCst), 100);
        assert_eq!(charges.pool_bytes(), (0, 0));
        assert!(task.reserve_working_memory(901).is_err());
        assert_eq!(charges.release(), 100);
        drop(permit);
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
