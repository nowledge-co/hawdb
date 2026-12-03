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
//! - A builder unit of a group holds nothing and its end touches nothing:
//!   starting one is a cancellation check and one atomic compare-exchange.
//! - Progress counts the builder units of groups that end successfully,
//!   published when the group ends (so at most one group late), without
//!   the classification unit of `classify`. A group ended by a failed
//!   `classify` (or catch-up) ends abandoned and counts no progress, which
//!   also fails its batch; an unfinished builder unit dropped inside a group
//!   does not end the group early.
//!
//! The scheduler admission, the deadline and the clock are consulted per
//! [`super::CHECKPOINT_UNITS_PER_ADMISSION`] accounted units, that is per at
//! most `CHECKPOINT_UNITS_PER_ADMISSION * CHECKPOINT_UNITS_PER_GROUP` builder
//! units of a grouped context.

use super::UnitBatch;
use hawdb_qos::{QosTelemetrySink, QosUnitEvent, QosUnitPhase, WorkClass};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};

/// Builder units charged as one accounted unit by a grouped context
/// ([`super::CheckpointWorkContext::with_grouped_units`]).
pub const CHECKPOINT_UNITS_PER_GROUP: usize = 16;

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
            state: AtomicU64::new(0),
            held: Mutex::new(HeldUnit::default()),
        }
    }

    /// The same configuration without an open group.
    pub(super) fn fresh(&self) -> Self {
        Self::new(usize::try_from(self.limit).unwrap_or(usize::MAX))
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
    /// is open or the open one is full. `counted` units count as progress.
    #[inline]
    pub(super) fn try_join(&self, counted: bool) -> bool {
        let mut state = self.state.load(Ordering::Relaxed);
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
        self.state
            .store(OPEN | Self::increment(counted), Ordering::Release);
    }

    /// End the open group, if any. A failed group ends its accounted unit
    /// abandoned and counts no progress.
    pub(super) fn end(&self, progress: Option<&AtomicU64>, batch: &UnitBatch, failed: bool) {
        let mut held = self.lock();
        self.end_locked(&mut held, progress, batch, !failed);
    }

    fn end_locked(
        &self,
        held: &mut HeldUnit,
        progress: Option<&AtomicU64>,
        batch: &UnitBatch,
        success: bool,
    ) {
        let state = self.state.swap(0, Ordering::AcqRel);
        if state & OPEN != 0 {
            Self::end_accounted(held.observer.take(), state, progress, batch, success);
        }
    }

    /// The accounting is being dropped: end a group left open.
    pub(super) fn end_on_drop(&mut self, progress: Option<&AtomicU64>, batch: &UnitBatch) {
        let state = std::mem::take(self.state.get_mut());
        if state & OPEN == 0 {
            return;
        }
        let observer = self
            .held
            .get_mut()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .observer
            .take();
        Self::end_accounted(observer, state, progress, batch, true);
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
