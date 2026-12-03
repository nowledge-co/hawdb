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

//! Per-source attribution of one checkpoint's governor-charged working memory
//! (#2081 follow-up). Diagnostics only: it never changes what is charged.
//!
//! Checkpoint stages mark the source of their charges with a cheap
//! thread-local [`CheckpointChargeScope`]; a stage runs on one thread at a
//! time. Unless a test wraps a task's memory controller with
//! [`CheckpointChargeLedger::attribute`], the scope is the only cost: one
//! thread-local store on entry and one on exit.

use hawdb_core::{
    RuntimeMemoryController, RuntimeMemoryError, RuntimeMemoryPermit, RuntimeTaskContext,
};
use std::cell::Cell;
use std::sync::atomic::{AtomicI64, Ordering};
use std::sync::{Arc, Mutex};

/// Live bytes of every ledger in the process, readable without a lock (a test
/// allocator compares the process heap with it).
static ATTRIBUTED_LIVE: AtomicI64 = AtomicI64::new(0);

/// Live permit bytes of all ledgers in the process. Test diagnostics only.
#[doc(hidden)]
pub fn attributed_live_bytes() -> i64 {
    ATTRIBUTED_LIVE.load(Ordering::Relaxed)
}

/// Where one checkpoint working-memory charge comes from.
#[doc(hidden)]
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum CheckpointChargeSource {
    /// Relational row checkpoint capture: the captured change set, its key
    /// set and the per-table regrouping (#2069; bounded by #2065's
    /// `checkpoint_capture_limits`). Charged by `CheckpointMemoryCharge` in
    /// `relational/row_page/live.rs` and `store/relational_row_pages.rs`.
    RowCapture,
    /// Relational row-page planner change sets and dirty pages, charged by
    /// `CheckpointMemoryCharge` in `relational/row_page/mutation.rs` under
    /// the same capture limits.
    RowPlanner,
    /// Relational row-page and overflow publication outside the planner.
    RowPublication,
    /// Canonical writer record bytes: the encoded record payload and the
    /// segment record buffer, including the old and the doubled new buffer
    /// while it grows (`checkpoint_writer/state.rs`, `record.rs`,
    /// `accumulator/record_push.rs` phases 0-3).
    WriterRecords,
    /// Canonical writer per-segment key arrays: relationship endpoint keys
    /// and node label/property bloom keys, with their doubling copies
    /// (`accumulator/record_push.rs` phases 4-5, `accumulator/node_properties.rs`).
    WriterKeys,
    /// Canonical writer segment flush, descriptor, bloom, descriptor tree and
    /// manifest buffers (`checkpoint_writer/state.rs` flush and finish).
    WriterMetadata,
    /// Other canonical writer state: property-key dictionary, property spill
    /// writer and the canonical stage's own bookkeeping.
    CanonicalWriter,
    /// Graph projection, Source scan, statistics and projection definitions
    /// built before the artifact writers.
    Projection,
    /// Canonical adjacency, persistent property projection and append-table
    /// artifacts: descriptors, blooms, manifests and their buffers.
    Artifacts,
    /// Mounting the prepared generation as the candidate store.
    Bootstrap,
    /// WAL catch-up replayed onto the prepared candidate.
    CatchUp,
    /// Anything not inside a marked stage.
    Other,
}

/// How a source's charge scales with the checkpointed data.
#[doc(hidden)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CheckpointChargeScaling {
    /// Bounded by fixed format/configuration limits, not by store size.
    Fixed,
    /// Grows with the relational rows changed since the last checkpoint;
    /// bounded by the #2065 capture envelope instead of a fixed floor.
    ProportionalToRows,
}

impl CheckpointChargeSource {
    pub const ALL: [Self; 12] = [
        Self::RowCapture,
        Self::RowPlanner,
        Self::RowPublication,
        Self::WriterRecords,
        Self::WriterKeys,
        Self::WriterMetadata,
        Self::CanonicalWriter,
        Self::Projection,
        Self::Artifacts,
        Self::Bootstrap,
        Self::CatchUp,
        Self::Other,
    ];

    pub const fn scaling(self) -> CheckpointChargeScaling {
        match self {
            Self::RowCapture | Self::RowPlanner => CheckpointChargeScaling::ProportionalToRows,
            _ => CheckpointChargeScaling::Fixed,
        }
    }

    const fn index(self) -> usize {
        self as usize
    }
}

thread_local! {
    static CURRENT: Cell<CheckpointChargeSource> =
        const { Cell::new(CheckpointChargeSource::Other) };
}

/// Marks the charges made on this thread until it is dropped. Scopes nest;
/// dropping one restores the enclosing source.
#[doc(hidden)]
#[must_use]
pub struct CheckpointChargeScope {
    previous: CheckpointChargeSource,
    // A scope must be dropped on the thread that entered it.
    _thread: std::marker::PhantomData<*const ()>,
}

impl CheckpointChargeScope {
    pub fn enter(source: CheckpointChargeSource) -> Self {
        let previous = CURRENT.with(|current| current.replace(source));
        Self {
            previous,
            _thread: std::marker::PhantomData,
        }
    }

    /// Marks the following charges of this scope with `source`; dropping the
    /// scope still restores the source that enclosed it.
    pub fn switch(&self, source: CheckpointChargeSource) {
        CURRENT.with(|current| current.set(source));
    }
}

impl Drop for CheckpointChargeScope {
    fn drop(&mut self) {
        CURRENT.with(|current| current.set(self.previous));
    }
}

fn current_source() -> CheckpointChargeSource {
    CURRENT
        .try_with(Cell::get)
        .unwrap_or(CheckpointChargeSource::Other)
}

impl CheckpointChargeSource {
    /// The source marked on the calling thread. Allocation-free, so a test
    /// allocator may attribute heap traffic with it.
    pub fn current() -> Self {
        current_source()
    }

    /// Position in [`Self::ALL`].
    pub const fn ordinal(self) -> usize {
        self.index()
    }
}

/// Live and peak permit bytes of one source.
#[doc(hidden)]
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct CheckpointChargeTotals {
    pub live_bytes: u64,
    pub peak_bytes: u64,
    /// Every byte ever reserved, including later released buffers.
    pub reserved_bytes: u64,
    pub reservations: u64,
}

#[derive(Debug, Default)]
struct LedgerState {
    sources: [CheckpointChargeTotals; CheckpointChargeSource::ALL.len()],
    /// Highest total live bytes after a reservation made in each source.
    total_peak_during: [u64; CheckpointChargeSource::ALL.len()],
    live_bytes: u64,
    peak_bytes: u64,
}

/// Attributes every permit reserved through an attributed task context to
/// the stage that reserved it. Test and diagnostic use only.
#[doc(hidden)]
#[derive(Debug, Default)]
pub struct CheckpointChargeLedger {
    state: Mutex<LedgerState>,
}

impl CheckpointChargeLedger {
    pub fn new() -> Arc<Self> {
        Arc::new(Self::default())
    }

    /// `task` with its memory controller wrapped by this ledger. The wrapped
    /// controller charges exactly what the original one charges.
    pub fn attribute(self: &Arc<Self>, task: RuntimeTaskContext) -> RuntimeTaskContext {
        match task.memory_controller().cloned() {
            Some(inner) => task.with_memory_controller(Arc::new(AttributedController {
                inner,
                ledger: self.clone(),
            })),
            None => task,
        }
    }

    pub fn totals(&self, source: CheckpointChargeSource) -> CheckpointChargeTotals {
        self.lock().sources[source.index()]
    }

    /// Highest total live bytes, over all sources, right after a reservation
    /// attributed to `source`: what the governor held while that stage grew.
    pub fn total_peak_during(&self, source: CheckpointChargeSource) -> u64 {
        self.lock().total_peak_during[source.index()]
    }

    /// Peak of the sum over all sources of live permit bytes.
    pub fn peak_bytes(&self) -> u64 {
        self.lock().peak_bytes
    }

    pub fn live_bytes(&self) -> u64 {
        self.lock().live_bytes
    }

    /// Restarts peaks at the current live bytes, for a new measured phase.
    pub fn reset_peaks(&self) {
        let mut state = self.lock();
        state.peak_bytes = state.live_bytes;
        for totals in &mut state.sources {
            totals.peak_bytes = totals.live_bytes;
            totals.reserved_bytes = 0;
            totals.reservations = 0;
        }
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, LedgerState> {
        self.state.lock().unwrap_or_else(|error| error.into_inner())
    }

    fn add(&self, source: CheckpointChargeSource, bytes: u64, reserved: bool) {
        let mut state = self.lock();
        let totals = &mut state.sources[source.index()];
        totals.live_bytes += bytes;
        totals.peak_bytes = totals.peak_bytes.max(totals.live_bytes);
        if reserved {
            totals.reserved_bytes += bytes;
            totals.reservations += 1;
        }
        state.live_bytes += bytes;
        if reserved {
            ATTRIBUTED_LIVE.fetch_add(bytes as i64, Ordering::Relaxed);
        }
        state.peak_bytes = state.peak_bytes.max(state.live_bytes);
        let live = state.live_bytes;
        let during = &mut state.total_peak_during[source.index()];
        *during = (*during).max(live);
    }

    fn remove(&self, source: CheckpointChargeSource, bytes: u64) {
        let mut state = self.lock();
        let totals = &mut state.sources[source.index()];
        totals.live_bytes = totals.live_bytes.saturating_sub(bytes);
        state.live_bytes = state.live_bytes.saturating_sub(bytes);
    }

    /// A released permit: [`Self::remove`] and the process-wide total.
    fn release(&self, source: CheckpointChargeSource, bytes: u64) {
        self.remove(source, bytes);
        ATTRIBUTED_LIVE.fetch_sub(bytes as i64, Ordering::Relaxed);
    }
}

#[derive(Debug)]
struct AttributedController {
    inner: Arc<dyn RuntimeMemoryController>,
    ledger: Arc<CheckpointChargeLedger>,
}

impl RuntimeMemoryController for AttributedController {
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
        let permit = self.inner.reserve(bytes, ceiling)?;
        let source = current_source();
        let attributed = permit.bytes();
        self.ledger.add(source, attributed, true);
        Ok(Box::new(AttributedPermit {
            inner: Some(permit),
            ledger: self.ledger.clone(),
            source,
            attributed,
        }))
    }
}

#[derive(Debug)]
struct AttributedPermit {
    inner: Option<Box<dyn RuntimeMemoryPermit>>,
    ledger: Arc<CheckpointChargeLedger>,
    source: CheckpointChargeSource,
    attributed: u64,
}

impl RuntimeMemoryPermit for AttributedPermit {
    fn bytes(&self) -> u64 {
        self.inner.as_ref().map_or(0, |inner| inner.bytes())
    }

    fn shrink_to(&mut self, bytes: u64) -> bool {
        let Some(inner) = self.inner.as_mut() else {
            return false;
        };
        let before = inner.bytes();
        if !inner.shrink_to(bytes) {
            return false;
        }
        let released = (before - bytes).min(self.attributed);
        self.ledger.release(self.source, released);
        self.attributed -= released;
        true
    }

    fn as_any_mut(&mut self) -> Option<&mut dyn std::any::Any> {
        Some(self)
    }

    /// Merges the wrapped permits; the merged bytes move to this permit's
    /// source, as the surviving lease retains them.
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
        let (Some(target), Some(moved)) = (self.inner.as_mut(), source.inner.take()) else {
            return Err(incoming);
        };
        if let Err(moved) = target.merge(moved) {
            source.inner = Some(moved);
            return Err(incoming);
        }
        let bytes = std::mem::take(&mut source.attributed);
        self.ledger.remove(source.source, bytes);
        self.ledger.add(self.source, bytes, false);
        self.attributed += bytes;
        Ok(())
    }
}

impl Drop for AttributedPermit {
    fn drop(&mut self) {
        self.ledger.release(self.source, self.attributed);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::background::checkpoint::charge_tests::BudgetController;

    #[test]
    fn scopes_attribute_live_and_peak_bytes_and_restore_the_enclosing_source() {
        let controller = BudgetController::new(1 << 20);
        let ledger = CheckpointChargeLedger::new();
        let task = ledger
            .attribute(RuntimeTaskContext::default().with_memory_controller(controller.clone()));
        let outer = CheckpointChargeScope::enter(CheckpointChargeSource::WriterRecords);
        let writer = task.reserve_working_memory(100).unwrap().unwrap();
        {
            let _inner = CheckpointChargeScope::enter(CheckpointChargeSource::RowCapture);
            drop(task.reserve_working_memory(40).unwrap());
        }
        let second = task.reserve_working_memory(10).unwrap().unwrap();
        drop(outer);
        let other = task.reserve_working_memory(1).unwrap().unwrap();
        let writer_totals = ledger.totals(CheckpointChargeSource::WriterRecords);
        assert_eq!(writer_totals.live_bytes, 110);
        assert_eq!(writer_totals.reservations, 2);
        let capture = ledger.totals(CheckpointChargeSource::RowCapture);
        assert_eq!((capture.live_bytes, capture.peak_bytes), (0, 40));
        assert_eq!(ledger.totals(CheckpointChargeSource::Other).live_bytes, 1);
        assert_eq!(ledger.peak_bytes(), 140);
        // The wrapped controller charged exactly the same bytes.
        assert_eq!(
            controller.live.load(std::sync::atomic::Ordering::SeqCst),
            111
        );
        drop((writer, second, other));
        assert_eq!(ledger.live_bytes(), 0);
        assert_eq!(controller.live.load(std::sync::atomic::Ordering::SeqCst), 0);
        assert_eq!(
            CheckpointChargeSource::RowCapture.scaling(),
            CheckpointChargeScaling::ProportionalToRows
        );
        assert_eq!(
            CheckpointChargeSource::WriterRecords.scaling(),
            CheckpointChargeScaling::Fixed
        );
    }
}
