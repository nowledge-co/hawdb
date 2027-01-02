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
//! bounded by the delta estimate (`delta_bytes`): `delta_bytes` omits the
//! fixed per-node `BTreeMap<String, Value>` leaf node (`632 B` on Rust 1.99.1,
//! `B = 6`) and `CowMapPage` entry overhead (`~872–887 B/node` measured across
//! `64 × 4 KiB`, `64 × tiny`, and `4,096 × tiny`). After #2131 narrowed
//! `MapMemory` to a single leaf node for `<= 11` properties (`656 B` vs
//! `2 × 780 = 1,560 B`), `CheckpointAllocationOwner` coalesces to 1 cell
//! (0 zombies), and measured catch-up charges are:
//! - `64 × 4 KiB`: `524,432 B` (`2 × 256 KiB` pool chunks) vs `324,144 B`
//!   post-adopt heap and `267,392 B` `delta_bytes` (`1.96x` delta, `1.62x` heap;
//!   `buf_B` `362,752 -> 304,896 B`).
//! - `64 × tiny`: `262,216 B` (`1 × 256 KiB` pool chunk floor) vs `60,256 B`
//!   post-adopt heap and `3,968 B` `delta_bytes` (`buf_B` `100,352 -> 42,496 B`).
//! - `4,096 × tiny`: `3,671,024 B` (down from `7,342,048 B` on `ea4561d86` and
//!   `19,064,656 B` in #2128) vs `3,826,384 B` post-adopt heap and `253,952 B`
//!   `delta_bytes` (`14.46x` delta, `0.96x` heap; `buf_B`
//!   `6,422,528 -> 2,719,744 B`).
//!
//! Open-time WAL recovery replays without a work context, so its decoded
//! values never enter a decode inventory or this tracker.

use super::attribution::CheckpointChargeSource;
use hawdb_core::time::{Duration, Instant};
use hawdb_core::{
    RuntimeMemoryController, RuntimeMemoryError, RuntimeMemoryPermit, RuntimeTaskContext,
};
use std::cell::RefCell;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, Weak};

type Lease = Mutex<Option<Box<dyn RuntimeMemoryPermit>>>;

/// Governor granularity of the catch-up lease pool (#2163): the pool takes
/// governor memory in chunks of this size and hands it out to the replayed
/// allocations without another governor round trip.
const POOL_CHUNK_BYTES: u64 = 256 * 1024;
/// Allocations above this size take their own recorded lease, so one chunk
/// always covers several draws.
const POOL_MAX_DRAW_BYTES: u64 = POOL_CHUNK_BYTES / 4;
/// After a memory refusal anywhere in the governor, the pool returns its
/// slack and reserves every allocation exactly for this long, so the refused
/// user's retry (or a woken admission waiter) finds the memory before the
/// pool takes another chunk. Renewed by every further refusal.
const POOL_CONTENTION_BACKOFF: Duration = Duration::from_millis(50);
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
/// soon as the slack reaches two chunks.
///
/// The slack never decides an admission (#2172 review):
/// - A chunk the governor refuses falls back to the exact per-allocation
///   lease; an exact reservation the governor refuses returns the slack
///   (the chunks shrink to what live draws hold) and is retried once. So
///   pooling refuses nothing the exact reservations would have admitted.
/// - Before every draw the pool reads the controller's lock-free
///   [`RuntimeMemoryController::pooled_admission`]. A closed controller or
///   pressure that sheds this owner's charges makes the pool return its
///   slack and every allocation take the exact path, which refuses it as
///   it would without the pool. Any memory refusal by the governor, to this
///   owner or another, or a pressure change returns the slack before the
///   next draw; when there was slack to return, draws then reserve exactly
///   for [`POOL_CONTENTION_BACKOFF`], so the refused user's retry finds the
///   memory. A parked candidate returns its slack too
///   ([`CheckpointServedCharges::reclaim_slack`]). Another user can still
///   meet one retryable refusal while slack is held: the governor cannot
///   reclaim it synchronously.
#[doc(hidden)]
#[derive(Debug)]
pub struct CheckpointServedCharges {
    leases: Mutex<LeaseList>,
}

#[derive(Debug, Default)]
struct LeaseList {
    leases: Vec<Weak<Lease>>,
    /// Pruning threshold: dead entries are dropped when the list reaches it,
    /// so the list stays proportional to the live leases.
    prune_at: usize,
    self_weak: Weak<CheckpointServedCharges>,
    pool: Pool,
}

/// Sentinel stored in [`PoolGen::epoch`] whenever lock-free fast-path draws
/// are disabled (empty pool, contention backoff, released, or mid-mutation).
const FAST_DRAW_DISABLED: u64 = u64::MAX;

thread_local! {
    static TLS_POOL_GEN: RefCell<Option<(*const CheckpointServedCharges, Arc<PoolGen>)>> =
        const { RefCell::new(None) };
}

/// Per-generation shared state for lock-free `PooledPermit` draws and drops
/// (#2163). Because every `release()` allocates a fresh `PoolGen` and marks the
/// old one `released`, a delayed drop can never collide with or underflow a
/// later generation (ABA-free without `unsafe`).
///
/// Within a single generation, `state_seq` acts as a monotonic 64-bit seqlock
/// sequence number:
/// - odd: fast-path draws are disabled or metadata (`epoch`, `reserved`,
///   `min_ceiling`) is being mutated under `CheckpointServedCharges::leases`.
/// - even: fast-path draws are enabled against the published metadata snapshot.
///
/// Any `disable_fast()` / `reclaim()` / `reclaim_surplus_for()` / `release()`
/// advances `state_seq` to an odd value with `SeqCst` before reading `drawn`
/// with `SeqCst`. `try_fast_draw` performs its `drawn` CAS with `SeqCst` and
/// then re-checks `state_seq == seq` with `SeqCst` (rolling back `drawn` on
/// mismatch). Because `state_seq` never repeats an earlier even value, an
/// in-place shrink followed by republishing the same controller `epoch` cannot
/// ABA-match `try_fast_draw`, preventing both `drawn > reserved` overspend and
/// `min_ceiling` bypass.
#[derive(Debug)]
struct PoolGen {
    id: u64,
    /// Monotonic 64-bit publication sequence: odd = disabled/mutating,
    /// even = published and eligible for lock-free draws.
    state_seq: AtomicU64,
    /// Equals the controller's `pooled_admission` epoch when lock-free draws
    /// are enabled; otherwise [`FAST_DRAW_DISABLED`].
    epoch: AtomicU64,
    /// Set to `true` by `release()` and `CheckpointServedCharges::drop`.
    released: AtomicBool,
    /// Bytes covered by `Pool::chunks` for this generation; modified only
    /// under `CheckpointServedCharges::leases` lock.
    reserved: AtomicU64,
    /// Authoritative count of bytes held by live and in-flight speculative
    /// `PooledPermit` draws of this generation.
    drawn: AtomicU64,
    /// Bytes held by committed live `PooledPermit`s (excluding speculative
    /// `try_fast_draw` attempts that fail `state_seq` validation and roll back).
    #[cfg(test)]
    committed_drawn: AtomicU64,
    /// Lowest memory ceiling admitted by any live chunk (`u64::MAX` if empty).
    min_ceiling: AtomicU64,
    /// Back-reference used only on the rare surplus-chunk reclaim path in
    /// `PooledPermit::drop`.
    charges: Weak<CheckpointServedCharges>,
}

impl PoolGen {
    fn new(id: u64, charges: Weak<CheckpointServedCharges>) -> Self {
        Self {
            id,
            state_seq: AtomicU64::new(1),
            epoch: AtomicU64::new(FAST_DRAW_DISABLED),
            released: AtomicBool::new(false),
            reserved: AtomicU64::new(0),
            drawn: AtomicU64::new(0),
            #[cfg(test)]
            committed_drawn: AtomicU64::new(0),
            min_ceiling: AtomicU64::new(u64::MAX),
            charges,
        }
    }

    fn disable_fast(&self) {
        let seq = self.state_seq.load(Ordering::Relaxed);
        if seq & 1 == 0 {
            self.state_seq
                .store(seq.saturating_add(1), Ordering::SeqCst);
        }
        self.epoch.store(FAST_DRAW_DISABLED, Ordering::Release);
    }

    fn publish_fast(&self, epoch: u64, reserved: u64, ceiling: Option<u64>) {
        let mut seq = self.state_seq.load(Ordering::Relaxed);
        if seq & 1 == 0 {
            seq = seq.saturating_add(1);
            self.state_seq.store(seq, Ordering::SeqCst);
        }
        if seq == u64::MAX {
            // Stay permanently disabled on theoretical u64 overflow.
            self.epoch.store(FAST_DRAW_DISABLED, Ordering::Release);
            return;
        }
        self.epoch.store(epoch, Ordering::Release);
        self.reserved.store(reserved, Ordering::Release);
        self.min_ceiling
            .store(ceiling.unwrap_or(u64::MAX), Ordering::Release);
        // Publish the next even sequence with SeqCst to pair with the reader's
        // final SeqCst check.
        self.state_seq.store(seq + 1, Ordering::SeqCst);
    }

    /// Attempts a lock-free draw against this generation's active chunks.
    /// Returns `true` only if `drawn` was incremented while `state_seq`
    /// remained at the exact even sequence observed before reading metadata.
    fn try_fast_draw(&self, admission: u64, charged: u64, ceiling: u64) -> bool {
        if self.released.load(Ordering::Acquire) {
            return false;
        }
        let seq = self.state_seq.load(Ordering::Acquire);
        if seq & 1 != 0 {
            return false;
        }
        if self.epoch.load(Ordering::Acquire) != admission {
            return false;
        }
        if ceiling < self.min_ceiling.load(Ordering::Acquire) {
            return false;
        }
        let reserved = self.reserved.load(Ordering::Acquire);
        if self.state_seq.load(Ordering::Acquire) != seq {
            return false;
        }
        let mut cur = self.drawn.load(Ordering::Relaxed);
        loop {
            let Some(next) = cur.checked_add(charged) else {
                return false;
            };
            if next > reserved {
                return false;
            }
            match self
                .drawn
                .compare_exchange_weak(cur, next, Ordering::SeqCst, Ordering::Relaxed)
            {
                Ok(_) => break,
                Err(actual) => cur = actual,
            }
        }
        // Re-check monotonic state_seq with SeqCst: any concurrent disable,
        // reclaim, or release stores an odd state_seq with SeqCst before
        // reading `drawn`, and any later republish advances to a strictly
        // larger even sequence (no ABA).
        if self.state_seq.load(Ordering::SeqCst) == seq {
            #[cfg(test)]
            self.committed_drawn.fetch_add(charged, Ordering::Release);
            true
        } else {
            self.drawn.fetch_sub(charged, Ordering::AcqRel);
            false
        }
    }
}

#[derive(Debug)]
struct Pool {
    generation: Arc<PoolGen>,
    chunks: Vec<Box<dyn RuntimeMemoryPermit>>,
    /// The bytes the chunks cover.
    reserved: u64,
    /// The lowest memory ceiling any current chunk was reserved under. A
    /// draw under a lower ceiling (a resumed context with a smaller
    /// reservation) must not use slack admitted under the higher one, so it
    /// takes the exact per-allocation path instead.
    ceiling: Option<u64>,
    /// The controller's pooled-admission epoch the slack was admitted under.
    epoch: u64,
    /// Until then draws take the exact path: the governor recently refused
    /// memory ([`POOL_CONTENTION_BACKOFF`]).
    backoff_until: Option<Instant>,
}

impl Default for Pool {
    fn default() -> Self {
        Self {
            generation: Arc::new(PoolGen::new(0, Weak::new())),
            chunks: Vec::new(),
            reserved: 0,
            ceiling: None,
            epoch: 0,
            backoff_until: None,
        }
    }
}

impl Pool {
    /// Draws `charged` bytes when the chunks cover them.
    fn admits_ceiling(&self, ceiling: u64) -> bool {
        self.ceiling.is_none_or(|admitted| ceiling >= admitted)
    }

    fn draw(&self, charged: u64) -> Option<Arc<PoolGen>> {
        let mut cur = self.generation.drawn.load(Ordering::Relaxed);
        loop {
            let next = cur.checked_add(charged)?;
            if next > self.reserved {
                return None;
            }
            match self.generation.drawn.compare_exchange_weak(
                cur,
                next,
                Ordering::AcqRel,
                Ordering::Relaxed,
            ) {
                Ok(_) => {
                    #[cfg(test)]
                    self.generation
                        .committed_drawn
                        .fetch_add(charged, Ordering::Release);
                    return Some(self.generation.clone());
                }
                Err(actual) => cur = actual,
            }
        }
    }

    /// Detaches surplus chunks for `gen_id` when slack reaches two chunks,
    /// to be dropped outside the lock.
    fn reclaim_surplus_for(&mut self, gen_id: u64) -> Vec<Box<dyn RuntimeMemoryPermit>> {
        if gen_id != self.generation.id {
            return Vec::new();
        }
        self.generation.disable_fast();
        let drawn = self.generation.drawn.load(Ordering::SeqCst);
        let mut surplus = Vec::new();
        while self.reserved.saturating_sub(drawn) >= 2 * POOL_CHUNK_BYTES {
            let Some(chunk) = self.chunks.pop() else {
                break;
            };
            self.reserved -= chunk.bytes();
            surplus.push(chunk);
        }
        if self.chunks.is_empty() {
            self.ceiling = None;
        }
        self.generation
            .reserved
            .store(self.reserved, Ordering::Release);
        self.generation
            .min_ceiling
            .store(self.ceiling.unwrap_or(u64::MAX), Ordering::Release);
        self.sync_fast_state();
        surplus
    }

    /// Returns the slack: detaches the chunks live draws do not need and
    /// shrinks the last kept one, so the chunks cover exactly the live
    /// draws. Returns the bytes returned and the detached chunks, to be
    /// dropped outside the lock. A chunk that cannot shrink keeps its slack.
    /// The shrink itself runs under the pool's lock: the governor never
    /// calls back into the pool, so the order is pool, then ledger.
    fn reclaim(&mut self) -> (u64, Vec<Box<dyn RuntimeMemoryPermit>>) {
        self.generation.disable_fast();
        let drawn = self.generation.drawn.load(Ordering::SeqCst);
        let mut returned = 0;
        let mut surplus = Vec::new();
        while self
            .chunks
            .last()
            .is_some_and(|chunk| self.reserved - chunk.bytes() >= drawn)
        {
            let chunk = self.chunks.pop().expect("a last chunk");
            self.reserved -= chunk.bytes();
            returned += chunk.bytes();
            surplus.push(chunk);
        }
        let excess = self.reserved.saturating_sub(drawn);
        if excess > 0
            && let Some(chunk) = self.chunks.last_mut()
            // The loop kept the last chunk only when it covers live draws.
            && chunk.shrink_to(chunk.bytes() - excess)
        {
            self.reserved -= excess;
            returned += excess;
        }
        if self.chunks.is_empty() {
            self.ceiling = None;
        }
        self.generation
            .reserved
            .store(self.reserved, Ordering::Release);
        self.generation
            .min_ceiling
            .store(self.ceiling.unwrap_or(u64::MAX), Ordering::Release);
        (returned, surplus)
    }

    fn sync_fast_state(&self) {
        if !self.chunks.is_empty() && self.backoff_until.is_none() {
            let ceiling = self.ceiling.unwrap_or(u64::MAX);
            if self.generation.state_seq.load(Ordering::Relaxed) & 1 == 0
                && self.generation.epoch.load(Ordering::Relaxed) == self.epoch
                && self.generation.reserved.load(Ordering::Relaxed) == self.reserved
                && self.generation.min_ceiling.load(Ordering::Relaxed) == ceiling
            {
                return;
            }
            self.generation
                .publish_fast(self.epoch, self.reserved, self.ceiling);
        } else {
            self.generation.disable_fast();
        }
    }
}

impl Drop for CheckpointServedCharges {
    fn drop(&mut self) {
        // Handle a poisoned mutex so `released` is always set before this
        // allocation is freed and its address can be reused (TLS cache safety).
        let list = self
            .leases
            .get_mut()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        list.pool.generation.disable_fast();
        list.pool.generation.released.store(true, Ordering::Release);
    }
}

impl CheckpointServedCharges {
    pub fn new() -> Arc<Self> {
        let charges = Arc::new(Self {
            leases: Mutex::new(LeaseList::default()),
        });
        let weak = Arc::downgrade(&charges);
        {
            let mut list = charges.lock();
            list.self_weak = weak.clone();
            list.pool.generation = Arc::new(PoolGen::new(0, weak));
        }
        charges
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
            let weak = list.self_weak.clone();
            let pool = &mut list.pool;
            pool.generation.disable_fast();
            pool.generation.released.store(true, Ordering::Release);
            let next_id = pool.generation.id.wrapping_add(1);
            pool.generation = Arc::new(PoolGen::new(next_id, weak));
            pool.reserved = 0;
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

    /// Returns the pool's slack to the governor, keeping what live draws
    /// hold. Returns the bytes returned. Called when an exact reservation is
    /// refused and when the owner parks the candidate.
    pub fn reclaim_slack(&self) -> u64 {
        let (returned, surplus) = self.lock().pool.reclaim();
        // Dropped outside the pool's lock: it may wake governor waiters.
        drop(surplus);
        returned
    }

    /// The governor bytes the pool holds and the bytes its live draws hold.
    #[cfg(test)]
    fn pool_bytes(&self) -> (u64, u64) {
        let list = self.lock();
        (
            list.pool.reserved,
            list.pool.generation.drawn.load(Ordering::SeqCst),
        )
    }

    /// The governor bytes the pool holds and the bytes held by committed live
    /// `PooledPermit`s (excluding speculative `try_fast_draw` rollbacks).
    #[cfg(test)]
    fn pool_live_bytes(&self) -> (u64, u64) {
        let list = self.lock();
        (
            list.pool.reserved,
            list.pool.generation.committed_drawn.load(Ordering::Acquire),
        )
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
    /// needed. `None` when the controller refuses pooled draws or the chunk:
    /// the caller then reserves the allocation exactly.
    fn draw(&self, bytes: u64, ceiling: u64) -> Option<Box<dyn RuntimeMemoryPermit>> {
        let charged = bytes + DRAW_PAYLOAD_BYTES;
        // Lock-free: a closed controller, shedding pressure or a memory
        // refusal anywhere since the slack was admitted is seen here.
        let admission = self.inner.pooled_admission();
        let charges_ptr = Arc::as_ptr(&self.charges);
        if let Some(epoch) = admission {
            let cached = TLS_POOL_GEN.with(|slot| {
                let mut guard = slot.borrow_mut();
                if let Some((ptr, pool_gen)) = guard.as_ref()
                    && *ptr == charges_ptr
                {
                    if pool_gen.released.load(Ordering::Acquire) {
                        *guard = None;
                        return None;
                    }
                    if pool_gen.try_fast_draw(epoch, charged, ceiling) {
                        return Some(pool_gen.clone());
                    }
                }
                None
            });
            if let Some(pool_gen) = cached {
                return Some(Box::new(PooledPermit {
                    pool_gen,
                    bytes,
                    charged,
                }));
            }
        }
        loop {
            let mut list = self.charges.lock();
            if admission != Some(list.pool.epoch) {
                // Refused outright, or the governor refused memory (to
                // anyone) or changed pressure since the slack was admitted:
                // return the slack, and back off to exact reservations when
                // the slack may have been what the refused user lacked.
                let (returned, surplus) = list.pool.reclaim();
                let Some(epoch) = admission else {
                    drop(list);
                    drop(surplus);
                    return None;
                };
                list.pool.epoch = epoch;
                if returned > 0 {
                    list.pool.backoff_until = Some(Instant::now() + POOL_CONTENTION_BACKOFF);
                }
                list.pool.sync_fast_state();
                drop(list);
                drop(surplus);
                continue;
            }
            if let Some(until) = list.pool.backoff_until {
                if Instant::now() < until {
                    list.pool.generation.disable_fast();
                    return None;
                }
                list.pool.backoff_until = None;
                list.pool.sync_fast_state();
            }
            if !list.pool.admits_ceiling(ceiling) {
                return None;
            }
            if let Some(pool_gen) = list.pool.draw(charged) {
                list.pool.sync_fast_state();
                TLS_POOL_GEN.with(|slot| {
                    *slot.borrow_mut() = Some((charges_ptr, pool_gen.clone()));
                });
                return Some(Box::new(PooledPermit {
                    pool_gen,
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
            list.pool.sync_fast_state();
        }
    }
}

impl RuntimeMemoryController for ServedController {
    fn reserve_ahead(&self, bytes: u64) -> Result<u64, RuntimeMemoryError> {
        self.inner.reserve_ahead(bytes)
    }

    fn pooled_admission(&self) -> Option<u64> {
        self.inner.pooled_admission()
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
        let permit = match self.inner.reserve(bytes, ceiling) {
            Ok(permit) => permit,
            // The pool's slack may be what this allocation lacks: return it
            // and retry once, so pooling refuses nothing the exact
            // reservations would have admitted.
            Err(
                error @ (RuntimeMemoryError::AdmissionDenied { .. }
                | RuntimeMemoryError::ReservationExceeded { .. }),
            ) => {
                if self.charges.reclaim_slack() == 0 {
                    return Err(error);
                }
                self.inner.reserve(bytes, ceiling)?
            }
            Err(error) => return Err(error),
        };
        let lease = Arc::new(Mutex::new(Some(permit)));
        self.charges.record(&lease);
        Ok(Box::new(ServedPermit { bytes, lease }))
    }
}

/// A draw on the pool of one candidate's catch-up leases.
#[derive(Debug)]
struct PooledPermit {
    pool_gen: Arc<PoolGen>,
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
        if !Arc::ptr_eq(&self.pool_gen, &source.pool_gen) {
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
        if self.charged == 0 || self.pool_gen.released.load(Ordering::Acquire) {
            return;
        }
        #[cfg(test)]
        self.pool_gen
            .committed_drawn
            .fetch_sub(self.charged, Ordering::Release);
        let prev = self
            .pool_gen
            .drawn
            .fetch_sub(self.charged, Ordering::AcqRel);
        let new_drawn = prev - self.charged;
        let reserved = self.pool_gen.reserved.load(Ordering::Acquire);
        if reserved.saturating_sub(new_drawn) < 2 * POOL_CHUNK_BYTES {
            return;
        }
        // Only the rare surplus-chunk reclaim path acquires the pool lock.
        let Some(charges) = self.pool_gen.charges.upgrade() else {
            return;
        };
        let surplus = charges.lock().pool.reclaim_surplus_for(self.pool_gen.id);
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

    /// A real governor with `budget` bytes of working memory and an
    /// incremental Background owner on it, as an automatic checkpoint's
    /// catch-up runs (no up-front floor: every charge reaches the governor).
    mod governed {
        use super::*;
        use hawdb_qos::{
            IoConcurrencyBudget, RuntimeGovernor, RuntimeGovernorConfig, RuntimeMaintenanceWork,
            RuntimeMemorySnapshot, RuntimeResourceBudget, RuntimeResourceSnapshot,
            RuntimeWorkRequest,
        };
        use std::num::NonZeroUsize;

        pub(super) const OWNER: u64 = 4096;

        /// Host memory with `available` bytes free: under 10% is `Critical`.
        pub(super) fn host(available: u64) -> RuntimeResourceSnapshot {
            RuntimeResourceSnapshot::from_parts(
                RuntimeResourceBudget::from_limits(NonZeroUsize::new(4).unwrap(), None, None),
                RuntimeMemorySnapshot::from_limits(
                    Some(1 << 30),
                    Some(available),
                    None,
                    None,
                    None,
                ),
            )
        }

        pub(super) fn governor(budget: u64) -> RuntimeGovernor {
            RuntimeGovernor::new(
                RuntimeGovernorConfig {
                    memory_budget_bytes: Some(budget),
                    ..RuntimeGovernorConfig::shared_host()
                },
                host(1 << 30),
                IoConcurrencyBudget::new(2, 1),
            )
        }

        pub(super) struct CatchUp {
            pub(super) work: RuntimeMaintenanceWork,
            pub(super) charges: Arc<CheckpointServedCharges>,
            /// The pooled catch-up context and the owner's raw one.
            pub(super) task: RuntimeTaskContext,
            pub(super) raw: RuntimeTaskContext,
        }

        pub(super) fn catch_up(governor: &RuntimeGovernor) -> CatchUp {
            let work = governor
                .try_admit_incremental_maintenance(OWNER, 1 << 30, 1, RuntimeTaskContext::default())
                .unwrap();
            let raw = work.task_context().unwrap().clone();
            let charges = CheckpointServedCharges::new();
            let task = charges.attribute(raw.clone());
            CatchUp {
                work,
                charges,
                task,
                raw,
            }
        }

        /// Another user of the same governor (a 1 KiB foreground query).
        pub(super) fn other_user(governor: &RuntimeGovernor) -> hawdb_qos::RuntimePermit {
            governor
                .try_admit(RuntimeWorkRequest::foreground_query(1024, 0))
                .unwrap()
        }
    }

    /// #2172 review: a pooled chunk's slack must not refuse a later
    /// allocation the exact per-allocation leases admitted. Under a real
    /// governor with about 300 KiB to spare, a 100-byte draw takes a 256 KiB
    /// chunk; a 70 KiB allocation (exact path) is then refused against the
    /// slack, so the pool returns it and the retry is admitted. Likewise a
    /// small draw whose chunk growth and exact fallback both fail against the
    /// slack of earlier draws.
    #[test]
    fn slack_is_returned_before_a_later_allocation_is_refused() {
        use governed::*;
        let _catch_up = super::super::CheckpointChargeScope::enter(CheckpointChargeSource::CatchUp);
        let budget = OWNER + 300 * 1024;
        let governor = governor(budget);
        let admitted = || governor.snapshot().admitted_memory_bytes;
        let run = catch_up(&governor);
        let small = run.task.reserve_working_memory(100).unwrap().unwrap();
        assert_eq!(run.charges.pool_bytes().0, POOL_CHUNK_BYTES);
        // The old path admits both: 100 B + 70 KiB fit 300 KiB easily.
        let large = run.task.reserve_working_memory(70 * 1024).unwrap().unwrap();
        let drawn = 100 + DRAW_PAYLOAD_BYTES;
        assert_eq!(run.charges.pool_bytes(), (drawn, drawn));
        assert!(admitted() < OWNER + drawn + 70 * 1024 + 1024);
        drop((small, large));
        assert_eq!(run.charges.release(), drawn);
        assert_eq!(admitted(), OWNER);
        drop(run);

        // Draws fill one chunk; the next needs a chunk the governor refuses
        // and an exact lease the slack refuses: the slack is returned.
        let run = catch_up(&governor);
        let mut held = vec![run.task.reserve_working_memory(100).unwrap().unwrap()];
        held.extend((0..3).map(|_| {
            run.task
                .reserve_working_memory(POOL_MAX_DRAW_BYTES)
                .unwrap()
                .unwrap()
        }));
        assert_eq!(run.charges.pool_bytes().0, POOL_CHUNK_BYTES);
        held.push(
            run.task
                .reserve_working_memory(POOL_MAX_DRAW_BYTES)
                .unwrap()
                .unwrap(),
        );
        let drawn = 100 + 3 * POOL_MAX_DRAW_BYTES + 4 * DRAW_PAYLOAD_BYTES;
        assert_eq!(run.charges.pool_bytes(), (drawn, drawn));
        assert!(admitted() <= budget);
        drop(held);
        run.charges.release();
        assert_eq!(admitted(), OWNER);
    }

    /// #2172 review: pool slack does not keep another governor user out.
    /// It can meet one retryable refusal while the slack is held (the
    /// governor cannot reclaim it synchronously); that refusal returns the
    /// slack at catch-up's next draw, which then reserves exactly for the
    /// back-off, so the user's retry is admitted. A parked candidate returns
    /// its slack as well.
    #[test]
    fn pool_slack_is_returned_to_another_governor_user_after_a_refusal() {
        use governed::*;
        let _catch_up = super::super::CheckpointChargeScope::enter(CheckpointChargeSource::CatchUp);
        let budget = OWNER + 1024 + 400 * 1024;
        let governor = governor(budget);
        let admitted = || governor.snapshot().admitted_memory_bytes;
        let other = other_user(&governor);
        let run = catch_up(&governor);
        let first = run.task.reserve_working_memory(100).unwrap().unwrap();
        assert_eq!(run.charges.pool_bytes().0, POOL_CHUNK_BYTES);
        // 200 KiB fits beside the live draw, not beside the chunk's slack.
        let refusal = other.reserve_retained_memory(200 * 1024).unwrap_err();
        assert!(refusal.is_retryable());
        // Catch-up's next draw returns the slack and reserves exactly.
        let second = run.task.reserve_working_memory(100).unwrap().unwrap();
        let drawn = 100 + DRAW_PAYLOAD_BYTES;
        assert_eq!(run.charges.pool_bytes(), (drawn, drawn));
        let retried = other.reserve_retained_memory(200 * 1024).unwrap();
        // While backing off the pool takes no chunk.
        let third = run.task.reserve_working_memory(100).unwrap().unwrap();
        assert_eq!(run.charges.pool_bytes(), (drawn, drawn));
        assert!(admitted() <= budget);
        drop((retried, second, third));

        // A parked candidate keeps only what its live draws hold.
        std::thread::sleep(POOL_CONTENTION_BACKOFF);
        let fourth = run.task.reserve_working_memory(100).unwrap().unwrap();
        assert_eq!(run.charges.pool_bytes().1, 2 * drawn);
        assert!(run.charges.pool_bytes().0 > 2 * drawn);
        let before = admitted();
        let returned = run.charges.reclaim_slack();
        assert!(returned > 0);
        assert_eq!(run.charges.pool_bytes(), (2 * drawn, 2 * drawn));
        assert_eq!(admitted(), before - returned);
        drop((first, fourth));
        run.charges.release();
        drop(run);
        drop(other);
        assert_eq!(admitted(), 0);
    }

    /// #2172 review: pooled draws keep the governor's pressure and closure
    /// checks. After the pool is primed under normal pressure, `Critical`
    /// pressure refuses a draw exactly as the exact lease is refused (and
    /// returns the slack); back to normal it pools again. A closed
    /// controller refuses draws with `Closed`, as the exact path does.
    #[test]
    fn pooled_draws_are_refused_under_critical_pressure_and_after_closure() {
        use governed::*;
        let _catch_up = super::super::CheckpointChargeScope::enter(CheckpointChargeSource::CatchUp);
        let governor = governor(64 << 20);
        let run = catch_up(&governor);
        let primed = run.task.reserve_working_memory(100).unwrap().unwrap();
        let drawn = 100 + DRAW_PAYLOAD_BYTES;
        assert_eq!(run.charges.pool_bytes(), (POOL_CHUNK_BYTES, drawn));

        governor.update_resources(host(64 << 20));
        let pooled = run.task.reserve_working_memory(100).unwrap_err();
        let exact = run.raw.reserve_working_memory(100).unwrap_err();
        assert_eq!(pooled, exact);
        assert!(matches!(
            pooled,
            RuntimeMemoryError::AdmissionDenied {
                available_bytes: 0,
                retryable: true,
                ..
            }
        ));
        assert_eq!(run.charges.pool_bytes(), (drawn, drawn));

        governor.update_resources(host(1 << 30));
        let resumed = run.task.reserve_working_memory(100).unwrap().unwrap();
        assert_eq!(
            run.charges.pool_bytes(),
            (drawn + POOL_CHUNK_BYTES, 2 * drawn)
        );

        // Closure: the owner's work ends while catch-up's controller lives.
        let pooled = ServedController {
            inner: run.raw.memory_controller().unwrap().clone(),
            charges: run.charges.clone(),
        };
        let exact = run.raw.memory_controller().unwrap().clone();
        let CatchUp {
            work,
            charges,
            task,
            raw,
        } = run;
        drop(work);
        assert_eq!(
            pooled.reserve(100, u64::MAX).unwrap_err(),
            RuntimeMemoryError::Closed
        );
        assert_eq!(
            exact.reserve(100, u64::MAX).unwrap_err(),
            RuntimeMemoryError::Closed
        );
        assert_eq!(charges.pool_bytes(), (2 * drawn, 2 * drawn));
        drop((primed, resumed));
        charges.release();
        drop((task, raw, pooled, exact));
        assert_eq!(governor.snapshot().admitted_memory_bytes, 0);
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

    #[test]
    #[ignore = "local release microbenchmark for #2163"]
    fn bench_served_reserve_and_drop() {
        use std::hint::black_box;

        const ITERS: usize = 200_000;
        const ROUNDS: usize = 5;

        let mut single_times = Vec::with_capacity(ROUNDS);
        let mut hold_times = Vec::with_capacity(ROUNDS);
        let mut mt_times = Vec::with_capacity(ROUNDS);

        for _ in 0..ROUNDS {
            let (controller, charges, task) = catch_up_task(64 << 20);
            let _catch_up =
                super::super::CheckpointChargeScope::enter(CheckpointChargeSource::CatchUp);
            // Warm up one pool chunk.
            let _warm = task.reserve_working_memory(64).unwrap().unwrap();
            let t0 = Instant::now();
            for _ in 0..ITERS {
                let p = task
                    .reserve_working_memory(black_box(128))
                    .unwrap()
                    .unwrap();
                black_box(p.bytes());
                drop(p);
            }
            single_times.push(t0.elapsed().as_nanos() as f64 / ITERS as f64);
            drop(_warm);
            charges.release();
            assert_eq!(controller.live.load(Ordering::SeqCst), 0);
        }

        for _ in 0..ROUNDS {
            let (controller, charges, task) = catch_up_task(64 << 20);
            let _catch_up =
                super::super::CheckpointChargeScope::enter(CheckpointChargeSource::CatchUp);
            let mut held = Vec::with_capacity(4_096);
            let t0 = Instant::now();
            for batch in 0..(ITERS / 4_096) {
                let _ = batch;
                for _ in 0..4_096 {
                    held.push(
                        task.reserve_working_memory(black_box(128))
                            .unwrap()
                            .unwrap(),
                    );
                }
                held.clear();
            }
            let total_ops = (ITERS / 4_096) * 4_096;
            hold_times.push(t0.elapsed().as_nanos() as f64 / total_ops as f64);
            charges.release();
            assert_eq!(controller.live.load(Ordering::SeqCst), 0);
        }

        for _ in 0..ROUNDS {
            let (controller, charges, task) = catch_up_task(64 << 20);
            let _catch_up =
                super::super::CheckpointChargeScope::enter(CheckpointChargeSource::CatchUp);
            let _warm = task.reserve_working_memory(64).unwrap().unwrap();
            let per_thread = ITERS / 4;
            let t0 = Instant::now();
            std::thread::scope(|s| {
                for _ in 0..4 {
                    let task = task.clone();
                    s.spawn(move || {
                        let _catch_up = super::super::CheckpointChargeScope::enter(
                            CheckpointChargeSource::CatchUp,
                        );
                        for _ in 0..per_thread {
                            let p = task
                                .reserve_working_memory(black_box(128))
                                .unwrap()
                                .unwrap();
                            black_box(p.bytes());
                            drop(p);
                        }
                    });
                }
            });
            let total_ops = per_thread * 4;
            mt_times.push(t0.elapsed().as_nanos() as f64 / total_ops as f64);
            drop(_warm);
            charges.release();
            assert_eq!(controller.live.load(Ordering::SeqCst), 0);
        }

        single_times.sort_by(|a, b| a.total_cmp(b));
        hold_times.sort_by(|a, b| a.total_cmp(b));
        mt_times.sort_by(|a, b| a.total_cmp(b));
        println!(
            "single_reserve_drop ns/op: median={:.2} all={single_times:?}",
            single_times[ROUNDS / 2]
        );
        println!(
            "batch4096_reserve_drop ns/op: median={:.2} all={hold_times:?}",
            hold_times[ROUNDS / 2]
        );
        println!(
            "mt4_reserve_drop ns/op: median={:.2} all={mt_times:?}",
            mt_times[ROUNDS / 2]
        );
    }

    #[test]
    fn state_seq_advances_monotonically_across_same_epoch_republish() {
        let (controller, charges, task) = catch_up_task(64 << 20);
        let _catch_up = super::super::CheckpointChargeScope::enter(CheckpointChargeSource::CatchUp);
        let p = task.reserve_working_memory(128).unwrap().unwrap();
        let (seq_initial, epoch_initial) = {
            let list = charges.lock();
            (
                list.pool.generation.state_seq.load(Ordering::SeqCst),
                list.pool.generation.epoch.load(Ordering::SeqCst),
            )
        };
        assert_eq!(seq_initial & 1, 0, "published state_seq must be even");
        assert_eq!(epoch_initial, controller.pooled_admission().unwrap());

        // Reclaim transitions state_seq to an odd value.
        charges.reclaim_slack();
        let seq_disabled = {
            let list = charges.lock();
            list.pool.generation.state_seq.load(Ordering::SeqCst)
        };
        assert_eq!(seq_disabled & 1, 1, "reclaimed state_seq must be odd");
        assert!(seq_disabled > seq_initial);

        // Republishing under the exact same controller epoch must advance
        // state_seq to a strictly larger even value (preventing ABA).
        {
            let list = charges.lock();
            list.pool.sync_fast_state();
            let seq_republished = list.pool.generation.state_seq.load(Ordering::SeqCst);
            let epoch_republished = list.pool.generation.epoch.load(Ordering::SeqCst);
            assert_eq!(epoch_republished, epoch_initial);
            assert_eq!(seq_republished & 1, 0, "republished state_seq must be even");
            assert!(
                seq_republished > seq_disabled,
                "state_seq must advance monotonically across same-epoch republish"
            );
        }

        // Calling sync_fast_state with unchanged metadata must not bump seq.
        {
            let list = charges.lock();
            let before = list.pool.generation.state_seq.load(Ordering::SeqCst);
            list.pool.sync_fast_state();
            let after = list.pool.generation.state_seq.load(Ordering::SeqCst);
            assert_eq!(before, after);
        }

        drop(p);
        charges.release();
        assert_eq!(controller.live.load(Ordering::SeqCst), 0);
    }

    #[test]
    fn drop_marks_generation_released_even_when_mutex_is_poisoned() {
        let charges = CheckpointServedCharges::new();
        let pool_gen = charges.lock().pool.generation.clone();
        // Poison the mutex deliberately.
        let poisoned = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let _guard = charges.leases.lock().unwrap();
            panic!("poison leases mutex");
        }));
        assert!(poisoned.is_err());
        assert!(charges.leases.is_poisoned());
        assert!(!pool_gen.released.load(Ordering::Acquire));

        drop(charges);
        assert!(
            pool_gen.released.load(Ordering::Acquire),
            "Drop must mark generation released even when leases mutex is poisoned"
        );
        assert_eq!(
            pool_gen.state_seq.load(Ordering::SeqCst) & 1,
            1,
            "Drop must leave state_seq odd/disabled even when poisoned"
        );
    }

    #[test]
    fn concurrent_reserve_drop_reclaim_and_release_never_leak_or_underflow() {
        let (controller, charges, task) = catch_up_task(64 << 20);
        let _catch_up = super::super::CheckpointChargeScope::enter(CheckpointChargeSource::CatchUp);
        std::thread::scope(|s| {
            for worker in 0..4 {
                let task = task.clone();
                let charges = charges.clone();
                let controller = controller.clone();
                s.spawn(move || {
                    let _catch_up =
                        super::super::CheckpointChargeScope::enter(CheckpointChargeSource::CatchUp);
                    let served = ServedController {
                        inner: controller.clone(),
                        charges: charges.clone(),
                    };
                    let mut held = Vec::new();
                    for step in 0..2_000 {
                        let size = if step % 97 == 0 {
                            POOL_MAX_DRAW_BYTES + 16
                        } else if step % 13 == 0 {
                            16 * 1024
                        } else {
                            128
                        };
                        if worker == 3 && step % 19 == 0 {
                            // Mix low-ceiling draws that must not consume high-ceiling slack.
                            if let Ok(permit) = served.reserve(128, POOL_CHUNK_BYTES / 2) {
                                held.push(permit);
                            }
                        } else if let Ok(Some(permit)) = task.reserve_working_memory(size) {
                            held.push(permit);
                        }
                        let (reserved, committed_drawn) = charges.pool_live_bytes();
                        assert!(
                            committed_drawn <= reserved,
                            "drawn {committed_drawn} exceeded reserved {reserved}"
                        );
                        if held.len() > 64 {
                            held.drain(..32);
                        }
                        if worker == 0 && step % 250 == 0 {
                            charges.reclaim_slack();
                        }
                        if worker == 1 && step % 400 == 0 {
                            charges.release();
                        }
                    }
                    drop(held);
                });
            }
        });
        charges.release();
        assert_eq!(controller.live.load(Ordering::SeqCst), 0);
        assert_eq!(charges.pool_bytes(), (0, 0));
    }
}
