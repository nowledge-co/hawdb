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
    request: WorkRequest,
    slice: usize,
    copied: usize,
    permit: Option<LocalQosPermit>,
}

impl<'a> SliceGate<'a> {
    /// `permit` was admitted for `request`, the first slice.
    pub(super) fn new(
        scheduler: &'a LocalQosScheduler,
        request: WorkRequest,
        permit: LocalQosPermit,
    ) -> Self {
        Self {
            scheduler,
            slice: request.estimated_operations.max(1),
            request,
            copied: 0,
            permit: Some(permit),
        }
    }

    /// Admits one more copied document. Once the current slice is used up,
    /// releases its permit and waits for the next one, backing off between
    /// attempts and stopping with the task (cancellation or deadline). A
    /// rejection, or a deferral that outlasts [`MAX_SLICE_WAIT`], is the
    /// scheduler's typed refusal (`RuntimeAdmissionRefused`; retryable for a
    /// deferral, since every slice fits the policy's limits at idle).
    pub(super) fn admit(&mut self, task: &RuntimeTaskContext) -> Result<()> {
        #[cfg(test)]
        hook::observe(self.scheduler, hook::Event::Copy);
        if self.copied < self.slice {
            self.copied += 1;
            return Ok(());
        }
        if let Some(permit) = self.permit.take() {
            permit.finish_with_outcome(true);
        }
        #[cfg(test)]
        hook::observe(self.scheduler, hook::Event::Yield);
        let started = Instant::now();
        let bound = max_slice_wait();
        let mut backoff = FIRST_BACKOFF;
        loop {
            checkpoint(task)?;
            let admission = match self.scheduler.try_start(self.request.clone()) {
                Ok(permit) => {
                    self.permit = Some(permit);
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

/// How many consecutive scheduled attempts deferred or rejected the same
/// selection, per root (#2155). The selection is keyed by the active
/// generation and its first and last segment IDs; a different selection
/// starts over at one, and a completed attempt or an empty selection clears
/// it. Per process and advisory, as the window throttle.
pub(super) mod deferrals {
    use std::collections::BTreeMap;
    use std::path::{Path, PathBuf};
    use std::sync::Mutex;

    /// `(generation, first_segment_id, last_segment_id)`.
    pub(in super::super) type Key = (u64, u64, u64);

    static SELECTIONS: Mutex<BTreeMap<PathBuf, (Key, u64)>> = Mutex::new(BTreeMap::new());

    /// Records one more deferral of `key` and returns the consecutive count.
    pub(in super::super) fn record(root: &Path, key: Key) -> u64 {
        let Ok(mut selections) = SELECTIONS.lock() else {
            return 1;
        };
        let entry = selections.entry(root.to_path_buf()).or_insert((key, 0));
        if entry.0 != key {
            *entry = (key, 0);
        }
        entry.1 = entry.1.saturating_add(1);
        entry.1
    }

    pub(in super::super) fn clear(root: &Path) {
        if let Ok(mut selections) = SELECTIONS.lock() {
            selections.remove(root);
        }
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
