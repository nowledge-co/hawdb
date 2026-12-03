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

//! Grouped QoS accounting of fine-grained builder units (#2163).
//!
//! Catch-up replays single-row commits through about 3,400 builder units
//! per commit, most of them one cloned key value or one pushed entry of a
//! copied page. Charging each to the batched local admission (two mutex
//! round trips, two permit state transitions, a reference count pair) cost
//! about a quarter of catch-up CPU. In a grouped context
//! ([`super::CheckpointWorkContext::with_grouped_units`]) consecutive builder
//! units are charged in groups of up to [`CHECKPOINT_UNITS_PER_GROUP`]: one
//! accounted unit of the batch covers the whole group.
//!
//! - Every builder unit still observes cancellation before it starts, and
//!   a cancelled start ends the group and the batch at once.
//! - The group's accounted unit is started (admitting a batch when needed,
//!   with the deadline check and clock read of a batch boundary) by the
//!   group's first builder unit and stays active, charged to the scheduler,
//!   until the group ends: when the next builder unit finds it full, on
//!   [`super::CheckpointWorkContext::release_unit_batch`] (so at the end of
//!   every `classify`, before every owner wait), or when the accounting is
//!   dropped. The builder work between the units of a group is therefore
//!   accounted as running work, and an idle batch is never charged for more
//!   than one unfinished group.
//! - A group ends before every I/O wave its context acquires
//!   ([`GroupEndingIoWaves`] wraps the task's I/O wave controller): a wave
//!   may wait for an I/O slot and the I/O it covers may block, and neither
//!   happens while a group holds the local QoS slot. Catch-up's other work
//!   between units does not wait: memory reservations are non-blocking
//!   (refused, never parked), and the owner's own waits happen outside its
//!   classified operations, after `release_unit_batch`.
//! - A group also ends at the first builder unit that starts after it has
//!   held the slot for [`CHECKPOINT_UNIT_GROUP_TIME_CAP`] (2 ms): a group
//!   whose units are slow does not keep the slot for 16 of them. The check reads the coarse monotonic clock
//!   (Linux `CLOCK_MONOTONIC_COARSE`, one tick of resolution, about 3 ns),
//!   so a group ends between the cap and the cap plus one tick.
//! - A builder unit of a group holds nothing and its end touches nothing:
//!   starting one is a cancellation check, a coarse clock read and one
//!   atomic compare-exchange.
//! - `background::unstable::checkpoint_unit_group_stats` reports how long
//!   groups held the slot (a process-wide diagnostic histogram).
//! - Progress counts the builder units of groups that end successfully,
//!   published when the group ends (so at most one group late), without
//!   the classification unit of `classify`. A group ended by a failed
//!   `classify` (or catch-up) ends abandoned and counts no progress, which
//!   also fails its batch; an unfinished builder unit dropped inside a group
//!   does not end the group early.
//!
//! The scheduler admission is consulted per
//! [`super::CHECKPOINT_UNITS_PER_ADMISSION`] accounted units (groups), and a
//! task deadline at the start of every group (one clock read per group, only
//! for a task with a deadline): a deadline is overrun by at most the rest of
//! one group.

use super::{UnitAccounting, UnitBatch};
use hawdb_core::{
    RuntimeIoWaveController, RuntimeIoWaveError, RuntimeIoWavePermit, RuntimeTaskContext,
};
use hawdb_qos::{QosTelemetrySink, QosUnitEvent, QosUnitPhase, WorkClass};
use std::num::NonZeroUsize;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Weak;
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Duration;

/// Builder units charged as one accounted unit by a grouped context
/// ([`super::CheckpointWorkContext::with_grouped_units`]).
pub const CHECKPOINT_UNITS_PER_GROUP: usize = 16;

/// A group ends at its next builder unit once it has held the local QoS
/// slot this long (#2163).
pub const CHECKPOINT_UNIT_GROUP_TIME_CAP: Duration = Duration::from_millis(2);

/// A test's replacement of the group clock (monotonic nanoseconds; precise
/// and coarse readings share one base, the coarse one lagging by less than
/// one tick).
#[cfg(test)]
pub(super) trait GroupClock: std::fmt::Debug + Send + Sync {
    fn precise_nanos(&self) -> u64;
    fn coarse_nanos(&self) -> u64;
}

#[cfg(target_os = "linux")]
fn clock_nanos(clock: libc::clockid_t) -> u64 {
    let mut now = libc::timespec {
        tv_sec: 0,
        tv_nsec: 0,
    };
    // SAFETY: `now` is a valid, writable timespec; both clock ids exist on
    // every supported Linux kernel, and a failure leaves it zeroed.
    unsafe {
        libc::clock_gettime(clock, &mut now);
    }
    (now.tv_sec as u64)
        .saturating_mul(1_000_000_000)
        .saturating_add(now.tv_nsec as u64)
}

#[cfg(not(target_os = "linux"))]
fn epoch_nanos() -> u64 {
    static EPOCH: std::sync::OnceLock<hawdb_core::time::Instant> = std::sync::OnceLock::new();
    let epoch = *EPOCH.get_or_init(hawdb_core::time::Instant::now);
    u64::try_from(epoch.elapsed().as_nanos()).unwrap_or(u64::MAX)
}

#[inline]
fn system_precise_nanos() -> u64 {
    #[cfg(target_os = "linux")]
    return clock_nanos(libc::CLOCK_MONOTONIC);
    #[cfg(not(target_os = "linux"))]
    return epoch_nanos();
}

#[inline]
fn system_coarse_nanos() -> u64 {
    #[cfg(target_os = "linux")]
    return clock_nanos(libc::CLOCK_MONOTONIC_COARSE);
    #[cfg(not(target_os = "linux"))]
    return epoch_nanos();
}

/// Unstable diagnostics for benchmarks; no compatibility guarantee.
///
/// Groups ended, groups ended by the time cap, and how long they held the
/// local QoS slot, for every grouped context of the process (#2163).
/// Diagnostic; `hold_buckets[i]` counts holds in `[2^i, 2^(i+1))` ns.
#[doc(hidden)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CheckpointUnitGroupStats {
    pub groups: u64,
    pub capped_groups: u64,
    /// Groups ended because their context acquired an I/O wave.
    pub wave_ended_groups: u64,
    pub hold_buckets: [u64; CHECKPOINT_GROUP_HOLD_BUCKETS],
    pub max_hold_nanos: u64,
}

/// Unstable diagnostics for benchmarks; no compatibility guarantee.
#[doc(hidden)]
pub const CHECKPOINT_GROUP_HOLD_BUCKETS: usize = 40;

struct GroupHistogram {
    groups: AtomicU64,
    capped: AtomicU64,
    wave_ended: AtomicU64,
    buckets: [AtomicU64; CHECKPOINT_GROUP_HOLD_BUCKETS],
    max: AtomicU64,
}

static GROUP_HISTOGRAM: GroupHistogram = GroupHistogram {
    groups: AtomicU64::new(0),
    capped: AtomicU64::new(0),
    wave_ended: AtomicU64::new(0),
    buckets: [const { AtomicU64::new(0) }; CHECKPOINT_GROUP_HOLD_BUCKETS],
    max: AtomicU64::new(0),
};

fn record_hold(nanos: u64) {
    let histogram = &GROUP_HISTOGRAM;
    histogram.groups.fetch_add(1, Ordering::Relaxed);
    let bucket = (u64::BITS - nanos.max(1).leading_zeros() - 1) as usize;
    histogram.buckets[bucket.min(CHECKPOINT_GROUP_HOLD_BUCKETS - 1)]
        .fetch_add(1, Ordering::Relaxed);
    histogram.max.fetch_max(nanos, Ordering::Relaxed);
}

/// Unstable diagnostics for benchmarks; no compatibility guarantee.
///
/// The process-wide [`CheckpointUnitGroupStats`] so far.
#[doc(hidden)]
pub fn checkpoint_unit_group_stats() -> CheckpointUnitGroupStats {
    let histogram = &GROUP_HISTOGRAM;
    CheckpointUnitGroupStats {
        groups: histogram.groups.load(Ordering::Relaxed),
        capped_groups: histogram.capped.load(Ordering::Relaxed),
        wave_ended_groups: histogram.wave_ended.load(Ordering::Relaxed),
        hold_buckets: std::array::from_fn(|index| histogram.buckets[index].load(Ordering::Relaxed)),
        max_hold_nanos: histogram.max.load(Ordering::Relaxed),
    }
}

const FIELD_BITS: u32 = 24;
const FIELD_MASK: u64 = (1 << FIELD_BITS) - 1;
const STARTED_ONE: u64 = 1;
const UNCOUNTED_SHIFT: u32 = FIELD_BITS;
const UNCOUNTED_ONE: u64 = 1 << UNCOUNTED_SHIFT;
/// An accounted unit is held for this group.
const OPEN: u64 = 1 << 62;

#[inline]
const fn started(state: u64) -> u64 {
    state & FIELD_MASK
}

#[inline]
const fn uncounted(state: u64) -> u64 {
    (state >> UNCOUNTED_SHIFT) & FIELD_MASK
}

/// The shared group of a grouped context and its clones.
#[derive(Debug)]
pub(super) struct UnitGroup {
    /// Builder units per accounted unit, `1..=FIELD_MASK`.
    limit: u64,
    /// [`CHECKPOINT_UNIT_GROUP_TIME_CAP`] in nanoseconds.
    cap_nanos: u64,
    /// Precise clock reading when the open group started its accounted unit.
    opened_at: AtomicU64,
    #[cfg(test)]
    clock: Option<Arc<dyn GroupClock>>,
    /// Packed `started | uncounted << 24 | OPEN`. Builder units join with
    /// one compare-exchange; the group opens and ends under `held`.
    state: AtomicU64,
    held: Mutex<HeldUnit>,
}

/// The telemetry of the held accounted unit.
#[derive(Default)]
pub(super) struct HeldUnit {
    observer: Option<(Arc<dyn QosTelemetrySink>, usize)>,
}

impl std::fmt::Debug for HeldUnit {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("HeldUnit")
            .field("observed", &self.observer.is_some())
            .finish()
    }
}

/// What [`UnitGroup::slow_start`] decided.
pub(super) enum SlowStart<'a> {
    /// Joined a group opened meanwhile.
    Joined,
    /// Start an accounted unit and [`UnitGroup::open`] a group with it.
    Open(MutexGuard<'a, HeldUnit>),
}

impl UnitGroup {
    pub(super) fn new(limit: usize) -> Self {
        Self {
            limit: u64::try_from(limit)
                .unwrap_or(u64::MAX)
                .clamp(1, FIELD_MASK),
            cap_nanos: u64::try_from(CHECKPOINT_UNIT_GROUP_TIME_CAP.as_nanos()).unwrap_or(u64::MAX),
            opened_at: AtomicU64::new(0),
            #[cfg(test)]
            clock: None,
            state: AtomicU64::new(0),
            held: Mutex::new(HeldUnit::default()),
        }
    }

    /// A group with another time cap and clock, for tests.
    #[cfg(test)]
    pub(super) fn with_clock(limit: usize, cap: Duration, clock: Arc<dyn GroupClock>) -> Self {
        Self {
            cap_nanos: u64::try_from(cap.as_nanos()).unwrap_or(u64::MAX),
            clock: Some(clock),
            ..Self::new(limit)
        }
    }

    /// The same configuration without an open group.
    pub(super) fn fresh(&self) -> Self {
        Self {
            limit: self.limit,
            cap_nanos: self.cap_nanos,
            opened_at: AtomicU64::new(0),
            #[cfg(test)]
            clock: self.clock.clone(),
            state: AtomicU64::new(0),
            held: Mutex::new(HeldUnit::default()),
        }
    }

    #[inline]
    fn precise_nanos(&self) -> u64 {
        #[cfg(test)]
        if let Some(clock) = &self.clock {
            return clock.precise_nanos();
        }
        system_precise_nanos()
    }

    #[inline]
    fn coarse_nanos(&self) -> u64 {
        #[cfg(test)]
        if let Some(clock) = &self.clock {
            return clock.coarse_nanos();
        }
        system_coarse_nanos()
    }

    /// The open group has held its slot for the time cap.
    #[inline]
    fn expired(&self) -> bool {
        self.coarse_nanos()
            .saturating_sub(self.opened_at.load(Ordering::Relaxed))
            >= self.cap_nanos
    }

    fn lock(&self) -> MutexGuard<'_, HeldUnit> {
        self.held
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    #[inline]
    const fn increment(counted: bool) -> u64 {
        if counted {
            STARTED_ONE
        } else {
            STARTED_ONE + UNCOUNTED_ONE
        }
    }

    /// Join the open group without touching the batch. Fails when no group
    /// is open, or the open one is full or has reached the time cap.
    /// `counted` units count as progress.
    #[inline]
    pub(super) fn try_join(&self, counted: bool) -> bool {
        let mut state = self.state.load(Ordering::Acquire);
        if state & OPEN == 0 || self.expired() {
            return false;
        }
        while state & OPEN != 0 && started(state) < self.limit {
            match self.state.compare_exchange_weak(
                state,
                state + Self::increment(counted),
                Ordering::Acquire,
                Ordering::Relaxed,
            ) {
                Ok(_) => return true,
                Err(current) => state = current,
            }
        }
        false
    }

    /// The slow path of a builder unit that could not join: under the group
    /// lock, join a group opened meanwhile, or end the full group and report
    /// that a new one may be opened (keeping the lock until [`Self::open`]).
    pub(super) fn slow_start(
        &self,
        progress: Option<&AtomicU64>,
        batch: &UnitBatch,
        counted: bool,
    ) -> SlowStart<'_> {
        let mut held = self.lock();
        if self.try_join(counted) {
            return SlowStart::Joined;
        }
        let state = self.state.load(Ordering::Acquire);
        if state & OPEN != 0 && started(state) < self.limit {
            GROUP_HISTOGRAM.capped.fetch_add(1, Ordering::Relaxed);
        }
        self.end_locked(&mut held, progress, batch, true);
        SlowStart::Open(held)
    }

    /// Open a group with its first builder unit, whose accounted unit was
    /// just started on the batch under the lock from [`Self::slow_start`].
    pub(super) fn open(
        &self,
        mut held: MutexGuard<'_, HeldUnit>,
        observer: Option<(Arc<dyn QosTelemetrySink>, usize)>,
        counted: bool,
    ) {
        held.observer = observer;
        self.opened_at
            .store(self.precise_nanos(), Ordering::Relaxed);
        self.state
            .store(OPEN | Self::increment(counted), Ordering::Release);
    }

    /// End the open group, if any. A failed group ends its accounted unit
    /// abandoned and counts no progress. Returns whether a group was open.
    pub(super) fn end(
        &self,
        progress: Option<&AtomicU64>,
        batch: &UnitBatch,
        failed: bool,
    ) -> bool {
        let mut held = self.lock();
        self.end_locked(&mut held, progress, batch, !failed)
    }

    fn end_locked(
        &self,
        held: &mut HeldUnit,
        progress: Option<&AtomicU64>,
        batch: &UnitBatch,
        success: bool,
    ) -> bool {
        let state = self.state.swap(0, Ordering::AcqRel);
        if state & OPEN != 0 {
            self.record_hold();
            Self::end_accounted(held.observer.take(), state, progress, batch, success);
        }
        state & OPEN != 0
    }

    /// The accounting is being dropped: end a group left open.
    pub(super) fn end_on_drop(&mut self, progress: Option<&AtomicU64>, batch: &UnitBatch) {
        let state = std::mem::take(self.state.get_mut());
        if state & OPEN == 0 {
            return;
        }
        self.record_hold();
        let observer = self
            .held
            .get_mut()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .observer
            .take();
        Self::end_accounted(observer, state, progress, batch, true);
    }

    fn record_hold(&self) {
        record_hold(
            self.precise_nanos()
                .saturating_sub(self.opened_at.load(Ordering::Relaxed)),
        );
    }

    fn end_accounted(
        observer: Option<(Arc<dyn QosTelemetrySink>, usize)>,
        state: u64,
        progress: Option<&AtomicU64>,
        batch: &UnitBatch,
        success: bool,
    ) {
        let counted = started(state) - uncounted(state);
        if success
            && counted > 0
            && let Some(progress) = progress
        {
            progress.fetch_add(counted, Ordering::Relaxed);
        }
        batch.end(success, started(state));
        if let Some((observer, unit_in_batch)) = observer {
            observer.record_qos_unit(QosUnitEvent {
                phase: if success {
                    QosUnitPhase::Finished
                } else {
                    QosUnitPhase::Abandoned
                },
                class: WorkClass::Mutation,
                unit_in_batch,
            });
        }
    }
}

/// The I/O wave controller of a grouped context's task (#2163): it ends the
/// context's open unit group, releasing its local QoS slot, before every
/// wave. A wave may wait for an I/O slot and the I/O it covers may block;
/// neither happens while a group holds the slot. Ending a group costs one
/// accounted unit per wave, small beside the I/O.
#[derive(Debug)]
pub(super) struct GroupEndingIoWaves {
    inner: Arc<dyn RuntimeIoWaveController>,
    units: Weak<UnitAccounting>,
}

impl GroupEndingIoWaves {
    pub(super) fn new(
        inner: Arc<dyn RuntimeIoWaveController>,
        units: Weak<UnitAccounting>,
    ) -> Self {
        Self { inner, units }
    }

    fn end_group(&self) {
        let Some(units) = self.units.upgrade() else {
            return;
        };
        if let (Some(group), Some(batch)) = (&units.group, &units.batch)
            && group.end(units.progress.as_deref(), batch, false)
        {
            GROUP_HISTOGRAM.wave_ended.fetch_add(1, Ordering::Relaxed);
        }
    }
}

impl RuntimeIoWaveController for GroupEndingIoWaves {
    fn try_acquire(
        &self,
        slots: NonZeroUsize,
        context: &RuntimeTaskContext,
    ) -> Result<Option<Box<dyn RuntimeIoWavePermit>>, RuntimeIoWaveError> {
        self.end_group();
        self.inner.try_acquire(slots, context)
    }

    fn acquire(
        &self,
        slots: NonZeroUsize,
        context: &RuntimeTaskContext,
    ) -> Result<Box<dyn RuntimeIoWavePermit>, RuntimeIoWaveError> {
        self.end_group();
        self.inner.acquire(slots, context)
    }
}
