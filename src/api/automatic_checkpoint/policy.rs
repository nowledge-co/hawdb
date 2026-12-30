// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

use super::*;

/// [`CAPACITY_WAIT_TOTAL_LIMIT`], or a test's shorter override.
pub(super) fn capacity_wait_total_limit(state: &State) -> Duration {
    #[cfg(test)]
    if let Some(limit) = state.capacity_wait_total_for_test {
        return limit;
    }
    let _ = state;
    CAPACITY_WAIT_TOTAL_LIMIT
}

pub(super) fn needs_headroom(state: &State) -> bool {
    headroom_limit(state).is_some()
}

/// The first limit [`needs_headroom`] finds reached.
pub(super) fn headroom_limit(state: &State) -> Option<AutomaticCheckpointCapacityFence> {
    if let Some(fence) = headroom_demand_fence(state) {
        return Some(fence);
    }
    let debt = state.debt?;
    let reserve = debt
        .max_wal_record_bytes
        .and_then(|bytes| u64::try_from(bytes).ok());
    debt_limit(&debt, |limit| reserve.unwrap_or(limit))
        .or_else(|| live_overlay_limit(debt.relational_live.pairs()))
}

pub(super) fn preparation_needs_capacity(state: &State) -> bool {
    capacity_fence_limit(state).is_some()
}

/// The first limit [`preparation_needs_capacity`] finds reached: what a
/// capacity fence reports as its cause (#2163).
pub(super) fn capacity_fence_limit(state: &State) -> Option<AutomaticCheckpointCapacityFence> {
    if let Some(fence) = headroom_demand_fence(state) {
        return Some(fence);
    }
    let debt = state.debt?;
    // Timed backoff applies while the ordinary mutation path has room.
    // Keep a tenth of the configured capacity before its existing defer
    // threshold; near exhaustion, generation progress must free capacity.
    debt_limit(&debt, |limit| limit / 10)
        .or_else(|| live_overlay_limit(debt.relational_live.admission_pairs()))
}

/// The WAL or out-of-core delta limit whose debt is within `reserve` of the
/// defer threshold.
pub(super) fn debt_limit(
    debt: &CheckpointDebtSnapshot,
    reserve: impl Fn(u64) -> u64,
) -> Option<AutomaticCheckpointCapacityFence> {
    [
        (
            AutomaticCheckpointLimit::WalBytes,
            debt.wal_bytes,
            debt.max_wal_bytes,
        ),
        (
            AutomaticCheckpointLimit::OutOfCoreDeltaBytes,
            debt.delta_bytes,
            debt.max_delta_bytes,
        ),
    ]
    .into_iter()
    .find_map(|(limit, used, max)| {
        let max = max?;
        near_limit(used, max, reserve(max)).then_some(AutomaticCheckpointCapacityFence {
            limit,
            used,
            max,
        })
    })
}

/// Relational live row/index overlays grow by whole commit captures, and only a
/// published checkpoint folds them into a new canonical base. Their cumulative
/// envelope rejects a commit before WAL append, so the frontend keeps the same
/// tenth-of-capacity reserve below the defer threshold as preparation capacity:
/// writers wait for the running drain instead of reaching that hard rejection.
///
/// Both headroom (which fences writers until an idle owner starts its drain)
/// and capacity waits during a running drain use the base-relative capture
/// debt, including the recovery delta: live admission charges it too. A
/// running drain's capture already holds the delta, but the drain can still
/// be abandoned (an explicit checkpoint, backup or compaction suspends the
/// owner), and its retry must capture the delta and every commit made
/// meanwhile in one bounded capture (#2065).
pub(super) fn live_overlay_limit(
    pairs: [(u64, Option<u64>); 4],
) -> Option<AutomaticCheckpointCapacityFence> {
    [
        AutomaticCheckpointLimit::RelationalRowEntries,
        AutomaticCheckpointLimit::RelationalRowBytes,
        AutomaticCheckpointLimit::RelationalIndexEntries,
        AutomaticCheckpointLimit::RelationalIndexBytes,
    ]
    .into_iter()
    .zip(pairs)
    .find_map(|(limit, (used, max))| {
        let max = max?;
        near_limit(used, max, max / 10).then_some(AutomaticCheckpointCapacityFence {
            limit,
            used,
            max,
        })
    })
}

#[cfg(all(test, feature = "background-maintenance", not(target_arch = "wasm32")))]
pub(super) fn live_overlay_needs_capacity(pairs: [(u64, Option<u64>); 4]) -> bool {
    live_overlay_limit(pairs).is_some()
}

/// The waiting writer's declared commit does not fit beside what the serving
/// live overlay retains now. Only a drain empties that overlay, so this is
/// checkpoint pressure regardless of the soft ratio. An adopted drain makes
/// it false again; a commit that can never fit is never declared.
pub(super) fn headroom_demand_short(state: &State) -> bool {
    headroom_demand_fence(state).is_some()
}

pub(super) fn headroom_demand_fence(state: &State) -> Option<AutomaticCheckpointCapacityFence> {
    let (Some(debt), Some(demand)) = (state.debt, state.headroom_demand) else {
        return None;
    };
    let live = debt.relational_live;
    let [row_entries, row_bytes, index_entries, index_bytes] = live.admission_pairs();
    let (entries, bytes) = match demand.overlay {
        RelationalLiveOverlayKind::Row => (row_entries, row_bytes),
        RelationalLiveOverlayKind::Index => (index_entries, index_bytes),
    };
    let exceeds = |(retained, limit): (u64, Option<u64>), commit: usize| {
        let used = retained.saturating_add(u64::try_from(commit).unwrap_or(u64::MAX));
        limit
            .filter(|limit| used > *limit)
            .map(|max| AutomaticCheckpointCapacityFence {
                limit: AutomaticCheckpointLimit::HeadroomDemand,
                used,
                max,
            })
    };
    exceeds(entries, demand.commit_entries).or_else(|| exceeds(bytes, demand.commit_bytes))
}

pub(super) fn near_limit(bytes: u64, limit: u64, reserve: u64) -> bool {
    let defer = (u128::from(limit)
        * u128::from(hawdb_storage::pressure::STORAGE_PRESSURE_DEFER_RATIO_PER_MILLION)
        / 1_000_000) as u64;
    bytes >= defer.saturating_sub(reserve)
}

pub(super) fn pressure_pending(state: &State) -> bool {
    state.latest.is_some()
        && state.debt.is_some_and(|debt| {
            !debt.read_only
                && debt.commit_epoch > debt.checkpoint_commit_epoch
                && (soft_pressure(debt) || headroom_demand_short(state))
        })
}

pub(super) fn soft_pressure(debt: CheckpointDebtSnapshot) -> bool {
    // Live-overlay occupancy schedules a drain at the shared soft ratio. A
    // published checkpoint empties the serving overlay, so the next trigger
    // needs another soft-ratio worth of commits (hysteresis by construction).
    [
        (debt.wal_bytes, debt.max_wal_bytes),
        (debt.delta_bytes, debt.max_delta_bytes),
        (debt.append_live_bytes, debt.max_append_live_bytes),
    ]
    .into_iter()
    .chain(debt.relational_live.pairs())
    .any(|(bytes, limit)| {
        limit.is_some_and(|limit| {
            u128::from(bytes) * 1_000_000
                >= u128::from(limit)
                    * u128::from(hawdb_storage::pressure::STORAGE_PRESSURE_SOFT_RATIO_PER_MILLION)
        })
    })
}

/// Whether a checkpoint should build the persistent projection now rather
/// than wait for the age trigger: the frontend's last submit had
/// uncheckpointed commits (a new index is one) and graph property indexes the
/// projection does not serve, and the owner has not already checkpointed for
/// this exact set (#2019).
pub(super) fn projection_build_due(state: &State) -> bool {
    !state.unserved_graph_indexes.is_empty()
        && state.projection_build_attempted.as_ref() != Some(&state.unserved_graph_indexes)
        && state
            .debt
            .is_some_and(|debt| !debt.read_only && debt.commit_epoch > debt.checkpoint_commit_epoch)
}

/// Whether a checkpoint should settle a pending relational schema checkpoint
/// now rather than leave it to the first commit that writes a row to the
/// changed table, which would otherwise run it synchronously (#2063). One
/// attempt per checkpoint base: a refused attempt does not spin (#1593).
pub(super) fn schema_checkpoint_due(state: &State) -> bool {
    state.schema_checkpoint_pending
        && state.latest.is_some()
        && state.debt.is_some_and(|debt| {
            !debt.read_only
                && debt.commit_epoch > debt.checkpoint_commit_epoch
                && state.schema_checkpoint_attempted != Some(debt.checkpoint_commit_epoch)
        })
}

pub(super) fn due(source: &Source, max_age: Duration) -> bool {
    source.store.checkpoint_debt_snapshot().is_some_and(|debt| {
        !debt.read_only
            && debt.commit_epoch > debt.checkpoint_commit_epoch
            && (soft_pressure(debt) || u128::from(debt.wal_age_millis) >= max_age.as_millis())
    })
}

pub(super) fn next_work_delay(state: &State, max_age: Duration, now: Instant) -> Option<Duration> {
    if state.phase != Phase::Idle
        || state.suspensions != 0
        || state.sync_group_active
        || state.report.operation_retry_exhausted
    {
        return None;
    }
    // A memory backoff defers every trigger, including pending candidates,
    // projection builds and schema settlement, until it expires. A fenced
    // pressure writer notifies the owner, which then checks again.
    let backoff = state
        .memory_stall
        .retry_at
        .map(|at| at.saturating_duration_since(now))
        .filter(|delay| !delay.is_zero());
    let due = (|| {
        let debt = state.latest.as_ref()?.store.checkpoint_debt_snapshot()?;
        if debt.read_only || debt.commit_epoch <= debt.checkpoint_commit_epoch {
            return None;
        }
        Some(max_age.saturating_sub(Duration::from_millis(debt.wal_age_millis)))
    })();
    match (backoff, due) {
        (Some(backoff), due) => Some(due.map_or(backoff, |due| due.max(backoff))),
        (None, due) => due,
    }
}
