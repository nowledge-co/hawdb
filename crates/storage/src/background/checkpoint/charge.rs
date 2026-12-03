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

//! Working memory charged by a growing checkpoint structure before it grows.

use super::{
    CheckpointChargeScope, CheckpointChargeSource, CheckpointWorkContext, CheckpointWorkError,
};
use hawdb_core::RuntimeMemoryPermit;

/// Reservation granularity: one permit covers at least this many bytes, so a
/// structure of many small entries takes few governor reservations.
const CHARGE_CHUNK_BYTES: usize = 256 * 1024;

/// The working memory a growing checkpoint structure has charged to its
/// context's runtime reservation (#2065).
///
/// The structure calls [`Self::charge_to`] with its accounted size before it
/// grows to that size, so a refusal leaves nothing allocated beyond what was
/// already charged. Permits are held until this value is dropped, which must
/// not happen before the structure it charges for is released. A context
/// without a memory controller charges nothing and never refuses, as for
/// every other checkpoint stage.
#[doc(hidden)]
#[derive(Debug, Default)]
pub struct CheckpointMemoryCharge {
    work: CheckpointWorkContext,
    /// The bytes the structure has accounted, at most `reserved`.
    charged: usize,
    /// The bytes the held permits cover.
    reserved: usize,
    /// Never reserve beyond this: the structure's own size limit.
    cap: usize,
    permits: Vec<Box<dyn RuntimeMemoryPermit>>,
    /// Charge attribution of this structure's reservations.
    source: Option<CheckpointChargeSource>,
}

impl CheckpointMemoryCharge {
    /// Charges against `work`'s reservation, for a structure whose accounted
    /// size never exceeds `cap`.
    pub(crate) fn new(work: &CheckpointWorkContext, cap: usize) -> Self {
        Self {
            work: work.clone(),
            charged: 0,
            reserved: 0,
            cap,
            permits: Vec::new(),
            source: None,
        }
    }

    /// Attributes this structure's reservations to `source` rather than to
    /// the enclosing checkpoint stage. Diagnostics only.
    pub(crate) fn with_source(mut self, source: CheckpointChargeSource) -> Self {
        self.source = Some(source);
        self
    }

    /// Ensures `total` accounted bytes are charged before the structure grows
    /// to them. The refusal is the context's typed memory refusal; it is
    /// recorded on the context like every other checkpoint memory refusal.
    pub(crate) fn charge_to(&mut self, total: usize) -> Result<(), CheckpointWorkError> {
        if total <= self.reserved {
            self.charged = self.charged.max(total);
            return Ok(());
        }
        let _scope = self.source.map(CheckpointChargeScope::enter);
        let shortfall = total - self.reserved;
        let chunked = shortfall
            .max(CHARGE_CHUNK_BYTES)
            .min(self.cap.saturating_sub(self.reserved).max(shortfall));
        // Rounding up must not refuse what the exact shortfall fits, so only
        // the exact reservation reports (and records) a refusal.
        let (permit, bytes) = match (chunked > shortfall)
            .then(|| self.work.try_reserve_memory_unrecorded(chunked))
            .flatten()
        {
            Some(permit) => (permit, chunked),
            None => (self.work.reserve_memory(shortfall)?, shortfall),
        };
        self.permits.extend(permit);
        self.reserved += bytes;
        self.charged = total;
        Ok(())
    }

    /// Bytes the structure has accounted so far.
    pub fn charged_bytes(&self) -> usize {
        self.charged
    }

    /// Bytes the governor permits cover; zero without a memory controller.
    pub fn permitted_bytes(&self) -> u64 {
        self.permits.iter().map(|permit| permit.bytes()).sum()
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use hawdb_core::{RuntimeMemoryController, RuntimeMemoryError, RuntimeTaskContext};
    use std::sync::atomic::{AtomicU64, Ordering};
    use std::sync::Arc;

    /// A memory ledger with a fixed budget that denies, retryably, any
    /// reservation beyond it, as a governor under memory pressure does.
    #[derive(Debug, Default)]
    pub(crate) struct BudgetController {
        pub(crate) budget: AtomicU64,
        pub(crate) live: Arc<AtomicU64>,
        pub(crate) peak: AtomicU64,
        pub(crate) denials: AtomicU64,
    }

    impl BudgetController {
        pub(crate) fn new(budget: u64) -> Arc<Self> {
            Arc::new(Self {
                budget: AtomicU64::new(budget),
                ..Self::default()
            })
        }

        pub(crate) fn work(self: &Arc<Self>) -> CheckpointWorkContext {
            CheckpointWorkContext::new(
                RuntimeTaskContext::default().with_memory_controller(self.clone()),
            )
        }
    }

    #[derive(Debug)]
    struct BudgetPermit {
        live: Arc<AtomicU64>,
        bytes: u64,
    }

    impl RuntimeMemoryController for BudgetController {
        fn reserve(
            &self,
            bytes: u64,
            _ceiling: u64,
        ) -> Result<Box<dyn RuntimeMemoryPermit>, RuntimeMemoryError> {
            let budget = self.budget.load(Ordering::SeqCst);
            let live = self.live.load(Ordering::SeqCst);
            if live.saturating_add(bytes) > budget {
                self.denials.fetch_add(1, Ordering::SeqCst);
                return Err(RuntimeMemoryError::AdmissionDenied {
                    requested_bytes: bytes,
                    available_bytes: budget.saturating_sub(live),
                    retryable: true,
                });
            }
            let live = self.live.fetch_add(bytes, Ordering::SeqCst) + bytes;
            self.peak.fetch_max(live, Ordering::SeqCst);
            Ok(Box::new(BudgetPermit {
                live: self.live.clone(),
                bytes,
            }))
        }
    }

    impl RuntimeMemoryPermit for BudgetPermit {
        fn bytes(&self) -> u64 {
            self.bytes
        }

        fn shrink_to(&mut self, bytes: u64) -> bool {
            let Some(released) = self.bytes.checked_sub(bytes) else {
                return false;
            };
            self.live.fetch_sub(released, Ordering::SeqCst);
            self.bytes = bytes;
            true
        }
    }

    impl Drop for BudgetPermit {
        fn drop(&mut self) {
            self.live.fetch_sub(self.bytes, Ordering::SeqCst);
        }
    }

    /// Charges grow in chunks, fall back to the exact shortfall near the
    /// budget without recording the chunk's refusal, refuse only what the
    /// exact shortfall cannot fit, and release everything on drop.
    #[test]
    fn charges_reserve_before_growth_and_release_on_drop() {
        let controller = BudgetController::new(CHARGE_CHUNK_BYTES as u64 + 100);
        let work = controller.work();
        let mut charge = CheckpointMemoryCharge::new(&work, usize::MAX);
        charge.charge_to(10).unwrap();
        assert_eq!(charge.permitted_bytes(), CHARGE_CHUNK_BYTES as u64);
        charge.charge_to(CHARGE_CHUNK_BYTES).unwrap();
        assert_eq!(
            controller.live.load(Ordering::SeqCst),
            CHARGE_CHUNK_BYTES as u64
        );
        // The next chunk does not fit; the exact shortfall does.
        charge.charge_to(CHARGE_CHUNK_BYTES + 100).unwrap();
        assert_eq!(charge.charged_bytes(), CHARGE_CHUNK_BYTES + 100);
        // Inside a classified scope a fallen-back chunk records nothing.
        let classified = work.classify(|work| {
            let mut charge = CheckpointMemoryCharge::new(work, usize::MAX);
            charge.charge_to(0)
        });
        assert!(matches!(classified, Ok(())));
        let refused = charge.charge_to(CHARGE_CHUNK_BYTES + 101).unwrap_err();
        assert!(matches!(
            refused,
            CheckpointWorkError::Memory(RuntimeMemoryError::AdmissionDenied {
                requested_bytes: 1,
                available_bytes: 0,
                retryable: true,
            })
        ));
        assert_eq!(charge.charged_bytes(), CHARGE_CHUNK_BYTES + 100);
        drop(charge);
        assert_eq!(controller.live.load(Ordering::SeqCst), 0);
        // Without a memory controller nothing is charged or refused.
        let mut free = CheckpointMemoryCharge::new(&CheckpointWorkContext::default(), 1);
        free.charge_to(usize::MAX).unwrap();
        assert_eq!(free.permitted_bytes(), 0);
    }
}
