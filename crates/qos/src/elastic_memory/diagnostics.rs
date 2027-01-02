// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

use super::*;

/// Allocation attempts, distinct from the statement's terminal outcome.
/// A rejected draw can be recovered by spilling or by releasing another owner.
/// Counters saturate; no successful draw needs additional global coordination.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct ElasticMemoryEvents {
    pub hard_limit_refusals: u64,
    pub capacity_refusals: u64,
    pub governor_refusals: u64,
    pub closed_refusals: u64,
    pub phase_refusals: u64,
    pub last_refusal: Option<ElasticMemoryError>,
    /// Calls into bounded donor discovery, including attempts finding no donor.
    pub reclaim_attempts: u64,
    /// Requested work across attempts, including searches without donors.
    pub reclaim_requested_bytes: u64,
    /// Net grant decreases of the selected donor generations during callbacks.
    /// Not necessarily free at retry time, and not a measure of RSS.
    pub donor_released_bytes: u64,
    /// Attempts that invoked at least one callback, not bytes recovered.
    pub reclaim_callback_passes: u64,
    pub reclaim_duration: Duration,
    /// A draw, phase entry or queued admission that succeeded after callbacks.
    pub recovered_retries: u64,
    /// Accepted phase estimates, including estimates below the usefulness threshold.
    pub benefit_observations: u64,
    /// Observations followed by a higher target under the same pool lock.
    /// This does not imply an actual grant or a saved spill pass.
    pub benefit_target_increases: u64,
    pub completed_spill_trackers: u64,
    /// Logical bytes accepted by writers, including buffers whose flush failed.
    pub logical_spill_bytes: u64,
    /// Cumulative successfully created runs, including failed/removed outputs.
    pub spill_runs: u64,
    /// Fully published intermediate compaction levels, excluding final replay
    /// and graph-index maintenance. Parallel waves within one level count once.
    pub completed_compaction_passes: u64,
    /// Entered levels interrupted by an error, cancellation or unwind.
    pub interrupted_compaction_passes: u64,
}

/// Settled work, not proof that an operator caused the terminal query failure.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct ElasticSpillCounters {
    pub settled_trackers: u64,
    pub logical_bytes: u64,
    pub created_runs: u64,
    pub completed_compaction_passes: u64,
    pub interrupted_compaction_passes: u64,
}

impl ElasticSpillCounters {
    pub(super) fn record_spill(&mut self, bytes: u64, runs: u64) {
        self.settled_trackers = self.settled_trackers.saturating_add(1);
        self.logical_bytes = self.logical_bytes.saturating_add(bytes);
        self.created_runs = self.created_runs.saturating_add(runs);
    }

    pub(super) fn record_pass(&mut self, completed: bool) {
        let counter = if completed {
            &mut self.completed_compaction_passes
        } else {
            &mut self.interrupted_compaction_passes
        };
        *counter = counter.saturating_add(1);
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ElasticOperatorSpill {
    pub operator: &'static str,
    pub counters: ElasticSpillCounters,
}

/// Bounded attribution, aggregated by static operator label, not plan-node ID.
/// Overflow includes all work whose label did not fit the eight retained slots.
/// Unlabelled legacy callbacks are aggregated there too. No label is allocated.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct ElasticSpillAttribution {
    pub operators: [Option<ElasticOperatorSpill>; 8],
    pub overflow: ElasticSpillCounters,
}

impl ElasticSpillAttribution {
    pub(super) fn counters(&mut self, operator: Option<&'static str>) -> &mut ElasticSpillCounters {
        let Some(operator) = operator else {
            return &mut self.overflow;
        };
        let slot = self
            .operators
            .iter()
            .position(|entry| entry.is_some_and(|entry| entry.operator == operator))
            .or_else(|| self.operators.iter().position(Option::is_none));
        match slot {
            Some(index) => {
                &mut self.operators[index]
                    .get_or_insert(ElasticOperatorSpill {
                        operator,
                        counters: ElasticSpillCounters::default(),
                    })
                    .counters
            }
            None => &mut self.overflow,
        }
    }
}

/// Query-local ownership sample; the advisory target is sampled independently.
/// Charges include ledger credit caches, not RSS or exclusively live heap bytes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ElasticMemoryOwnershipReport {
    pub memory: ElasticQueryMemorySnapshot,
    pub diagnostics: ElasticQueryMemoryDiagnostics,
    pub events: ElasticMemoryEvents,
    pub spill_attribution: ElasticSpillAttribution,
    pub protected_floor_bytes: u64,
    pub unused_grant_bytes: u64,
    pub retained_charge_bytes: u64,
    pub queued: bool,
}

/// Read-only diagnostic custody. This retains coordinator metadata, but does
/// not retain execution slots, grant ownership or allocation leases. Hosts
/// should drop observations after collecting their final diagnostic sample.
#[derive(Debug, Clone)]
pub struct ElasticMemoryObservation {
    query: Arc<Query>,
}

impl ElasticMemoryObservation {
    pub fn report(&self) -> ElasticMemoryOwnershipReport {
        let state = lock(&self.query.state);
        ElasticMemoryOwnershipReport {
            memory: ElasticQueryMemorySnapshot {
                granted_bytes: state.granted,
                used_bytes: state.used,
                peak_bytes: state.peak,
                target_bytes: self.query.target.load(Ordering::Acquire),
                hard_limit_bytes: self.query.policy.hard,
            },
            diagnostics: ElasticQueryMemoryDiagnostics {
                closed: state.closed,
                ..state.diagnostics
            },
            events: state.events,
            spill_attribution: state.spill_attribution,
            protected_floor_bytes: if state.closed {
                0
            } else {
                self.query.policy.floor + state.phase_floor_bytes
            },
            unused_grant_bytes: state.granted - state.used,
            retained_charge_bytes: if state.closed { state.used } else { 0 },
            queued: !state.closed && state.diagnostics.initial_grant_bytes == 0,
        }
    }
}

impl ElasticMemoryRequest {
    /// Observe a pending request without keeping it in the admission queue.
    pub fn observation(&self) -> Option<ElasticMemoryObservation> {
        self.query.as_ref().map(|query| ElasticMemoryObservation {
            query: query.clone(),
        })
    }
}

impl Query {
    pub(super) fn record_refusal(&self, error: ElasticMemoryError, phase: bool) {
        let mut state = lock(&self.state);
        let events = &mut state.events;
        events.last_refusal = Some(error);
        let counter = match error {
            ElasticMemoryError::HardLimit => &mut events.hard_limit_refusals,
            ElasticMemoryError::Capacity => &mut events.capacity_refusals,
            ElasticMemoryError::Governor(_) => &mut events.governor_refusals,
            ElasticMemoryError::Closed => &mut events.closed_refusals,
            _ => return,
        };
        *counter = counter.saturating_add(1);
        if phase {
            events.phase_refusals = events.phase_refusals.saturating_add(1);
        }
    }

    pub(super) fn reclaim_donors(&self, bytes: u64) -> bool {
        if self.pool.reclaimer_count.load(Ordering::Acquire) == 0 {
            let mut state = lock(&self.state);
            let events = &mut state.events;
            events.reclaim_attempts = events.reclaim_attempts.saturating_add(1);
            events.reclaim_requested_bytes = events.reclaim_requested_bytes.saturating_add(bytes);
            return false;
        }
        let started = Instant::now();
        // Callbacks can release this or another owner's allocations. Hold no
        // query-state lock until the entire callback pass has returned.
        let donation = self.pool.reclaim(self.slot, self.id, bytes);
        let elapsed = started.elapsed();
        let mut state = lock(&self.state);
        let events = &mut state.events;
        events.reclaim_attempts = events.reclaim_attempts.saturating_add(1);
        events.reclaim_requested_bytes = events.reclaim_requested_bytes.saturating_add(bytes);
        events.donor_released_bytes = events
            .donor_released_bytes
            .saturating_add(donation.unwrap_or(0));
        events.reclaim_callback_passes = events
            .reclaim_callback_passes
            .saturating_add(u64::from(donation.is_some()));
        events.reclaim_duration = events.reclaim_duration.saturating_add(elapsed);
        donation.is_some()
    }

    pub(super) fn record_recovered_retry(&self) {
        let mut state = lock(&self.state);
        state.events.recovered_retries = state.events.recovered_retries.saturating_add(1);
    }
}

impl ElasticQueryMemory {
    pub fn observation(&self) -> ElasticMemoryObservation {
        ElasticMemoryObservation {
            query: self.inner.clone(),
        }
    }

    /// Historical allocation events; this is not a query success/failure report.
    pub fn memory_events(&self) -> ElasticMemoryEvents {
        lock(&self.inner.state).events
    }
}

impl ElasticMemoryLease {
    /// Events remain observable while retained allocation custody survives.
    pub fn memory_events(&self) -> ElasticMemoryEvents {
        lock(&self.query.state).events
    }
}
