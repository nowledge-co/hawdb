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

//! Per-work QoS slices for scheduled compaction (#2155).
//!
//! A merge's estimated operations are its source document count, which grows
//! with the segments it folds. The QoS per-work limit bounds one admitted unit
//! of work, so a scheduled merge is admitted in slices of at most that many
//! operations (and never more than the class or total limit) instead of
//! being deferred forever once its run outgrows the limit. Selection is not
//! capped by the limit: segment sizes, and so the segment count, stay bounded
//! by the byte and vector limits alone.

use super::{checkpoint, HawDBError, Result};
use hawdb_core::time::{Duration, Instant};
use hawdb_core::RuntimeTaskContext;
use hawdb_qos::{
    LocalQosPermit, LocalQosPolicy, LocalQosScheduler, QosAdmission, WorkClass, WorkRequest,
};

/// The first and the longest wait between re-admission attempts.
const FIRST_BACKOFF: Duration = Duration::from_millis(1);
const MAX_BACKOFF: Duration = Duration::from_millis(50);

/// The longest a merge waits for one deferred slice before it gives up with
/// the scheduler's retryable refusal. A merge holds its runtime admission
/// (and its stage) while it waits, so contention must not hold them
/// indefinitely; and it must not be reported as a task stop, which would
/// shrink the next selection as if the merge were too large for its deadline.
pub(super) const MAX_SLICE_WAIT: Duration = Duration::from_secs(5);

fn max_slice_wait() -> Duration {
    #[cfg(test)]
    if let Some(wait) = hook::max_slice_wait() {
        return wait;
    }
    MAX_SLICE_WAIT
}

/// The operations one admitted slice of a merge of `estimated` operations
/// holds: the smallest configured per-work, projection class and total
/// background limit. A zero limit admits no background work at all, so the
/// whole merge is requested and refused as before rather than sliced.
pub(super) fn slice_operations(policy: &LocalQosPolicy, estimated: usize) -> usize {
    match [
        policy.max_background_operations,
        policy.max_background_operations_by_class[WorkClass::Projection.as_index()],
        policy.max_total_background_operations,
    ]
    .into_iter()
    .flatten()
    .min()
    {
        Some(0) | None => estimated,
        Some(limit) => estimated.min(limit),
    }
}

/// Holds the permit for the current slice of a scheduled merge and exchanges
/// it for the next slice's once the current one has copied its documents.
#[derive(Debug)]
pub(in crate::out_of_core::generation_writer) struct SliceGate<'a> {
    scheduler: &'a LocalQosScheduler,
    /// The next slice's request; its operations are set per slice.
    request: WorkRequest,
    slice: usize,
    /// Estimated operations of the merge not yet admitted by any slice.
    remaining: usize,
    /// Documents the current permit admits, and how many it has copied.
    admitted: usize,
    copied: usize,
    permit: Option<LocalQosPermit>,
    /// A later slice was refused: the merge stopped part way, as a task stop
    /// would, and the next selection must shrink.
    refused: bool,
}

impl<'a> SliceGate<'a> {
    /// `permit` was admitted for `request`, the first slice of a merge of
    /// `total` estimated operations. Later slices request the same
    /// operations, the last one only what remains.
    pub(super) fn new(
        scheduler: &'a LocalQosScheduler,
        request: WorkRequest,
        permit: LocalQosPermit,
        total: usize,
    ) -> Self {
        let slice = request.estimated_operations.max(1);
        Self {
            scheduler,
            request,
            slice,
            remaining: total.saturating_sub(slice),
            admitted: slice,
            copied: 0,
            permit: Some(permit),
            refused: false,
        }
    }

    /// Whether a slice after the first was refused.
    pub(super) const fn refused(&self) -> bool {
        self.refused
    }

    /// Admits one more copied document. Once the current slice is used up,
    /// releases its permit and waits for the next one, backing off between
    /// attempts and stopping with the task (cancellation or deadline). A
    /// rejection, or a deferral that outlasts [`MAX_SLICE_WAIT`], is the
    /// scheduler's typed refusal (`RuntimeAdmissionRefused`; retryable for a
    /// deferral, since every slice fits the policy's limits at idle).
    ///
    /// The local QoS scheduler has no queued or waiting admission (the
    /// governor's FIFO waiters are a different budget), so the next slice is
    /// polled with `try_start`.
    pub(super) fn admit(&mut self, task: &RuntimeTaskContext) -> Result<()> {
        crate::build_control::yield_checkpoint(task)?;
        self.admit_document(task)?;
        // Observed under the permit the document is copied with.
        #[cfg(test)]
        hook::observe(self.scheduler, hook::Event::Copy);
        Ok(())
    }

    fn admit_document(&mut self, task: &RuntimeTaskContext) -> Result<()> {
        if self.copied < self.admitted {
            self.copied += 1;
            return Ok(());
        }
        if let Some(permit) = self.permit.take() {
            permit.finish_with_outcome(true);
        }
        #[cfg(test)]
        hook::observe(self.scheduler, hook::Event::Yield);
        // Visible documents never exceed the estimate; stay admitted if a
        // count were ever off.
        let next = self.slice.min(self.remaining).max(1);
        self.request.estimated_operations = next;
        let started = Instant::now();
        let bound = max_slice_wait();
        let mut backoff = FIRST_BACKOFF;
        loop {
            checkpoint(task)?;
            let admission = match self.scheduler.try_start(self.request.clone()) {
                Ok(permit) => {
                    self.permit = Some(permit);
                    self.remaining = self.remaining.saturating_sub(next);
                    self.admitted = next;
                    self.copied = 1;
                    return Ok(());
                }
                Err(admission) => admission,
            };
            let waited = started.elapsed();
            if matches!(admission, QosAdmission::Defer { .. }) && waited < bound {
                std::thread::sleep(backoff.min(bound - waited));
                backoff = (backoff * 2).min(MAX_BACKOFF);
                continue;
            }
            self.refused = true;
            return Err(
                match admission.refusal_error(
                    self.scheduler.policy(),
                    &self.scheduler.state(),
                    &self.request,
                ) {
                    Some(HawDBError::RuntimeAdmissionRefused(refusal)) => {
                        HawDBError::RuntimeAdmissionRefused(
                            refusal
                                .with_waited(Some(waited))
                                .with_context("search segment compaction slice"),
                        )
                    }
                    Some(error) => error,
                    None => HawDBError::Execution("compaction slice admission failed".into()),
                },
            );
        }
    }

    /// Releases the current slice's permit with the merge's outcome. A
    /// dropped gate releases it as failed.
    pub(super) fn finish(mut self, success: bool) {
        if let Some(permit) = self.permit.take() {
            permit.finish_with_outcome(success);
        }
    }
}

/// Consecutive scheduled compaction rounds per root that did not complete a
/// merge (#2155): deferred or rejected before staging, or failed (a refused
/// slice, a task stop or any other error). Only a completed merge or an empty
/// selection clears it. It is not keyed by the selection, because a stopped
/// or refused merge shrinks the next selection. Per process and advisory, as
/// the window throttle.
pub(super) mod unfinished_rounds {
    use std::collections::BTreeMap;
    use std::path::{Path, PathBuf};
    use std::sync::Mutex;

    static ROUNDS: Mutex<BTreeMap<PathBuf, u64>> = Mutex::new(BTreeMap::new());

    /// Records one more unfinished round and returns the consecutive count.
    pub(in super::super) fn record(root: &Path) -> u64 {
        let Ok(mut rounds) = ROUNDS.lock() else {
            return 0;
        };
        let count = rounds.entry(root.to_path_buf()).or_insert(0);
        *count = count.saturating_add(1);
        *count
    }

    pub(in crate::out_of_core::generation_writer) fn clear(root: &Path) {
        if let Ok(mut rounds) = ROUNDS.lock() {
            rounds.remove(root);
        }
    }

    pub(in super::super) fn count(root: &Path) -> u64 {
        ROUNDS
            .lock()
            .map_or(0, |rounds| rounds.get(root).copied().unwrap_or(0))
    }
}

/// Retry backoff after a failed scheduled merge. Without it a merge that is
/// cancelled or killed late (a long single-threaded build) is selected again,
/// from scratch, on every maintenance tick and a device that is not left
/// running long enough never finishes it while burning CPU each time. The
/// n-th consecutive failure on a root delays the next attempt by
/// `BASE * 2^(n-1)`, capped at `MAX`; a completed merge or an empty selection
/// clears it. Per process, like `unfinished_rounds`: a restart forgets it, so
/// after an app kill the first tick retries immediately (bounded work per
/// attempt comes from `MAX_DISKANN_MERGE_VECTORS`).
pub(in crate::out_of_core::generation_writer) mod backoff {
    use hawdb_core::time::{Duration, Instant};
    use std::collections::BTreeMap;
    use std::path::{Path, PathBuf};
    use std::sync::Mutex;

    const BASE: Duration = Duration::from_secs(60);
    const MAX: Duration = Duration::from_secs(4 * 60 * 60);
    /// A failed round that spent less than this did no real work (a busy
    /// publication lease, a refused admission, an early cancel): retrying it
    /// is cheap and often needed at once, so it never starts a backoff.
    const MIN_WORK: Duration = Duration::from_secs(5);

    static FAILURES: Mutex<BTreeMap<PathBuf, (u64, Instant)>> = Mutex::new(BTreeMap::new());

    #[cfg(test)]
    thread_local! {
        static BASE_OVERRIDE: std::cell::Cell<Option<Duration>> =
            const { std::cell::Cell::new(Some(Duration::ZERO)) };
    }

    /// Tests default to no delay so back-to-back failing rounds stay
    /// deterministic; a backoff test sets the real or a scaled base.
    #[cfg(test)]
    pub(in crate::out_of_core::generation_writer) fn set_base_for_test(base: Option<Duration>) {
        BASE_OVERRIDE.with(|value| value.set(base));
    }

    pub(in crate::out_of_core::generation_writer) fn min_work() -> Duration {
        #[cfg(test)]
        if BASE_OVERRIDE.with(|value| value.get()).is_some() {
            return Duration::ZERO;
        }
        MIN_WORK
    }

    fn base() -> Duration {
        #[cfg(test)]
        if let Some(base) = BASE_OVERRIDE.with(|value| value.get()) {
            return base;
        }
        BASE
    }

    fn delay(failures: u64) -> Duration {
        let exponent = failures.saturating_sub(1).min(20) as u32;
        base().saturating_mul(1u32 << exponent).min(MAX)
    }

    pub(in crate::out_of_core::generation_writer) fn record_failure(root: &Path) -> u64 {
        let Ok(mut failures) = FAILURES.lock() else {
            return 0;
        };
        let entry = failures
            .entry(root.to_path_buf())
            .or_insert((0, Instant::now()));
        entry.0 = entry.0.saturating_add(1);
        entry.1 = Instant::now();
        entry.0
    }

    pub(in crate::out_of_core::generation_writer) fn clear(root: &Path) {
        if let Ok(mut failures) = FAILURES.lock() {
            failures.remove(root);
        }
    }

    /// `(failures, time left)` while the root is inside its backoff window.
    pub(in crate::out_of_core::generation_writer) fn remaining(
        root: &Path,
    ) -> Option<(u64, Duration)> {
        let failures = FAILURES.lock().ok()?;
        let (count, at) = *failures.get(root)?;
        delay(count)
            .checked_sub(at.elapsed())
            .filter(|left| !left.is_zero())
            .map(|left| (count, left))
    }
}

/// Test hook: observes the scheduler at every copied document and after each
/// slice released its permit, before the next one is admitted.
#[cfg(test)]
pub(in crate::out_of_core::generation_writer) mod hook {
    use hawdb_core::time::Duration;
    use hawdb_qos::LocalQosScheduler;
    use std::cell::{Cell, RefCell};

    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    pub(in crate::out_of_core::generation_writer) enum Event {
        Copy,
        Yield,
    }

    type Hook = Box<dyn FnMut(&LocalQosScheduler, Event)>;

    thread_local! {
        static ARMED: RefCell<Option<Hook>> = const { RefCell::new(None) };
        static MAX_SLICE_WAIT: Cell<Option<Duration>> = const { Cell::new(None) };
    }

    #[cfg(feature = "background-maintenance")]
    pub(in crate::out_of_core::generation_writer) fn arm(
        hook: impl FnMut(&LocalQosScheduler, Event) + 'static,
    ) {
        ARMED.with(|armed| *armed.borrow_mut() = Some(Box::new(hook)));
    }

    #[cfg(feature = "background-maintenance")]
    pub(in crate::out_of_core::generation_writer) fn disarm() {
        ARMED.with(|armed| *armed.borrow_mut() = None);
        MAX_SLICE_WAIT.with(|wait| wait.set(None));
    }

    /// Overrides `MAX_SLICE_WAIT` on this thread until `disarm`.
    #[cfg(feature = "background-maintenance")]
    pub(in crate::out_of_core::generation_writer) fn set_max_slice_wait(wait: Duration) {
        MAX_SLICE_WAIT.with(|bound| bound.set(Some(wait)));
    }

    pub(super) fn max_slice_wait() -> Option<Duration> {
        MAX_SLICE_WAIT.with(Cell::get)
    }

    pub(super) fn observe(scheduler: &LocalQosScheduler, event: Event) {
        ARMED.with(|armed| {
            if let Some(hook) = armed.borrow_mut().as_mut() {
                hook(scheduler, event);
            }
        });
    }
}
