// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

use super::*;

/// Scoped protection for additional simultaneously live phase workspaces.
/// Nested guards add their minima. They hold capacity, not allocation leases;
/// dropping a guard never releases a charge still owned by a live allocation.
#[derive(Debug)]
pub struct ElasticMemoryPhase {
    query: Arc<Query>,
    bytes: u64,
}

impl hawdb_core::RuntimeMemoryPhase for ElasticMemoryPhase {}

impl ElasticMemoryPhase {
    pub(super) fn from_existing(query: Arc<Query>, bytes: u64) -> Self {
        Self { query, bytes }
    }

    pub(super) fn enter(query: Arc<Query>, bytes: u64) -> Result<Self, ElasticMemoryError> {
        let result = Self::enter_once(query.clone(), bytes).inspect_err(|error| {
            query.record_refusal(*error, true);
        });
        if (matches!(result, Err(ElasticMemoryError::Capacity))
            || matches!(result, Err(ElasticMemoryError::Governor(error)) if error.retryable))
            && query.reclaim_donors(bytes)
        {
            let retried = Self::enter_once(query.clone(), bytes).inspect_err(|error| {
                query.record_refusal(*error, true);
            });
            if retried.is_ok() {
                query.record_recovered_retry();
            }
            return retried;
        }
        result
    }

    fn enter_once(query: Arc<Query>, bytes: u64) -> Result<Self, ElasticMemoryError> {
        let mut local = lock(&query.state);
        if local.closed {
            return Err(ElasticMemoryError::Closed);
        }
        let previous_floor = query.policy.floor + local.phase_floor_bytes;
        // Existing live state can exceed its declared phase minima. Protect
        // that state as well as the incoming workspace before acknowledging
        // entry; otherwise the new phase could have no room for its first draw.
        let baseline = previous_floor.max(local.used);
        let next_floor = baseline
            .checked_add(bytes)
            .filter(|next| *next <= query.policy.hard)
            .ok_or(ElasticMemoryError::HardLimit)?;
        let grant = local.granted.max(next_floor);
        let mut pool = lock(&query.pool.state);
        // Do not consume capacity already protected for the oldest waiter.
        if grant - local.granted > query.pool.spare.load(Ordering::Acquire) {
            return Err(ElasticMemoryError::Capacity);
        }
        let entry = pool.entry_mut(query.slot, query.id)?;
        let previous_demand = entry.demand;
        entry.policy.floor = next_floor;
        entry.demand = entry.demand.max(next_floor);
        pool.change_grant(query.slot, query.id, grant)?;
        pool.retarget(query.pool.limit);
        drop(pool);
        if grant > local.granted
            && let Err(error) = query.back_exact_grant(&mut local, grant)
        {
            let signal = {
                let mut pool = lock(&query.pool.state);
                let entry = pool.entry_mut(query.slot, query.id)?;
                entry.policy.floor = previous_floor;
                entry.demand = previous_demand;
                pool.change_grant(query.slot, query.id, local.granted)?;
                pool.retarget(query.pool.limit);
                pool.wake_sync_waiters();
                query.pool.take_selected_async(&pool)
            };
            drop(local);
            if let Some(signal) = signal {
                signal.notify();
            }
            return Err(error);
        }
        local.granted = grant;
        query.granted.store(grant, Ordering::Release);
        let protected_bytes = next_floor - previous_floor;
        local.phase_floor_bytes += protected_bytes;
        local.diagnostics.peak_grant_bytes = local.diagnostics.peak_grant_bytes.max(grant);
        drop(local);
        Ok(Self {
            query,
            bytes: protected_bytes,
        })
    }
}

impl Drop for ElasticMemoryPhase {
    fn drop(&mut self) {
        let mut local = lock(&self.query.state);
        local.phase_floor_bytes -= self.bytes;
        if local.closed {
            // Closure already surrendered non-live capacity. A stale phase
            // guard must not touch an entry that may since have been reused.
            return;
        }
        let floor = self.query.policy.floor + local.phase_floor_bytes;
        let refund = self.query.reclaim_to_with(
            &mut local,
            floor,
            |entry, _benefit_delta, _used, _closed| {
                entry.policy.floor = floor;
                // Live leases still protect their grants. Do not turn allocations
                // awaiting destruction into fresh demand after their phase ends:
                // their later release must be able to return to the remaining floor.
                entry.reset_demand(floor);
            },
        );
        drop(local);
        // Process/governor callbacks must run outside query and pool locks.
        self.query.finish_refund(refund);
    }
}
