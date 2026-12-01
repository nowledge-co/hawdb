// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

//! One admission ledger for every retained block root of this branch runtime.
//! The conservative reference envelope also covers temporary sweep copies;
//! allocator bookkeeping and the pinned standard-library B-tree layout are
//! platform assumptions, as for the checkpoint builders' other envelopes.

use crate::background::{CheckpointAllocationOwner, CheckpointWorkContext, CheckpointWorkError};
use hawdb_core::RuntimeMemoryError;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

pub(super) const DEFAULT_LIMIT: usize = 256 * 1024 * 1024;
pub(super) const BASE_BYTES: usize = 256 * 1024;
pub(super) const REFERENCE_BYTES: usize = 384;
const CHUNK_BYTES: usize = 256 * 1024;

#[derive(Debug)]
pub(super) struct Ledger {
    limit: AtomicUsize,
    live: AtomicUsize,
    peak: AtomicUsize,
}

impl Default for Ledger {
    fn default() -> Self {
        Self {
            limit: AtomicUsize::new(DEFAULT_LIMIT),
            live: AtomicUsize::new(0),
            peak: AtomicUsize::new(0),
        }
    }
}

impl Ledger {
    pub(super) fn set_limit(&self, bytes: usize) {
        self.limit.store(bytes, Ordering::SeqCst);
    }

    #[cfg(test)]
    pub(super) fn metrics(&self) -> (usize, usize) {
        (
            self.live.load(Ordering::SeqCst),
            self.peak.load(Ordering::SeqCst),
        )
    }

    pub(super) fn available(&self) -> usize {
        self.limit
            .load(Ordering::SeqCst)
            .saturating_sub(self.live.load(Ordering::SeqCst))
    }

    fn admit(&self, bytes: usize) -> Result<(), CheckpointWorkError> {
        let limit = self.limit.load(Ordering::SeqCst);
        let previous = self
            .live
            .try_update(Ordering::SeqCst, Ordering::SeqCst, |live| {
                live.checked_add(bytes).filter(|next| *next <= limit)
            })
            .map_err(|live| {
                CheckpointWorkError::Memory(RuntimeMemoryError::ReservationExceeded {
                    requested_bytes: bytes as u64,
                    available_bytes: limit.saturating_sub(live) as u64,
                })
            })?;
        self.peak.fetch_max(previous + bytes, Ordering::SeqCst);
        Ok(())
    }
}

#[derive(Debug)]
pub(super) struct Owner {
    ledger: Arc<Ledger>,
    payload: usize,
    admitted: usize,
    ungoverned: bool,
    allocations: CheckpointAllocationOwner,
}

impl Owner {
    pub(super) fn new(ledger: &Arc<Ledger>) -> Self {
        Self {
            ledger: Arc::clone(ledger),
            payload: 0,
            admitted: 0,
            ungoverned: false,
            allocations: Default::default(),
        }
    }

    pub(super) fn is_ungoverned(&self) -> bool {
        self.ungoverned
    }

    pub(super) fn initial_charge(bytes: usize) -> Option<usize> {
        bytes
            .checked_next_multiple_of(CHUNK_BYTES)?
            .checked_add(CheckpointAllocationOwner::METADATA_BYTES)
    }

    pub(super) fn reserve_to(
        &mut self,
        bytes: usize,
        work: &CheckpointWorkContext,
    ) -> Result<(), CheckpointWorkError> {
        if bytes <= self.payload {
            return Ok(());
        }
        let next = bytes.checked_next_multiple_of(CHUNK_BYTES).ok_or({
            CheckpointWorkError::Memory(RuntimeMemoryError::ReservationExceeded {
                requested_bytes: u64::MAX,
                available_bytes: 0,
            })
        })?;
        let additional = next - self.payload;
        let charge = additional + CheckpointAllocationOwner::METADATA_BYTES;
        self.ledger.admit(charge)?;
        if let Err(error) = self.allocations.reserve(additional, work) {
            self.ledger.live.fetch_sub(charge, Ordering::SeqCst);
            return Err(error);
        }
        self.ungoverned |= !work.has_memory_admission();
        self.payload = next;
        self.admitted += charge;
        Ok(())
    }
}

impl Drop for Owner {
    fn drop(&mut self) {
        drop(std::mem::take(&mut self.allocations));
        self.ledger.live.fetch_sub(self.admitted, Ordering::SeqCst);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::background::checkpoint_charge_tests::BudgetController;

    #[test]
    fn shared_mark_ledger_refuses_before_allocation_and_releases_both_owners() {
        let ledger = Arc::new(Ledger::default());
        ledger.set_limit(1024 * 1024);
        let controller = BudgetController::new(768 * 1024);
        let mut first = Owner::new(&ledger);
        first.reserve_to(300 * 1024, &controller.work()).unwrap();
        let original = ledger.live.load(Ordering::SeqCst);
        assert_eq!(controller.live.load(Ordering::SeqCst), original as u64);
        let mut second = Owner::new(&ledger);
        assert!(matches!(
            second.reserve_to(300 * 1024, &controller.work()),
            Err(CheckpointWorkError::Memory(
                RuntimeMemoryError::ReservationExceeded { .. }
            ))
        ));
        assert_eq!(ledger.live.load(Ordering::SeqCst), original);
        ledger.set_limit(2 * 1024 * 1024);
        assert!(matches!(
            second.reserve_to(300 * 1024, &controller.work()),
            Err(CheckpointWorkError::Memory(
                RuntimeMemoryError::AdmissionDenied {
                    retryable: true,
                    ..
                }
            ))
        ));
        assert_eq!(ledger.live.load(Ordering::SeqCst), original);
        assert_eq!(controller.live.load(Ordering::SeqCst), original as u64);
        controller.budget.store(2 * 1024 * 1024, Ordering::SeqCst);
        second.reserve_to(300 * 1024, &controller.work()).unwrap();
        assert!(ledger.peak.load(Ordering::SeqCst) <= 2 * 1024 * 1024);
        assert_eq!(
            controller.live.load(Ordering::SeqCst),
            ledger.live.load(Ordering::SeqCst) as u64
        );
        drop(first);
        assert_eq!(ledger.live.load(Ordering::SeqCst), original);
        drop(second);
        assert_eq!(ledger.live.load(Ordering::SeqCst), 0);
        assert_eq!(controller.live.load(Ordering::SeqCst), 0);
    }
}
