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

//! Batched local admission of checkpoint builder units (#1616).

use super::tests::CheckpointWorkProbe;
use super::*;
use hawdb_core::time::Duration;
use hawdb_core::RuntimeCancellationToken;
use hawdb_core::{RuntimeIoWaveController, RuntimeIoWaveError, RuntimeIoWavePermit};
use hawdb_qos::LocalQosPolicy;
use std::num::NonZeroUsize;
use std::sync::atomic::{AtomicBool, AtomicUsize};

const N: usize = CHECKPOINT_UNITS_PER_ADMISSION;

fn one_operation() -> LocalQosScheduler {
    LocalQosScheduler::new(LocalQosPolicy {
        max_background_operations: Some(1),
        max_total_background_operations: Some(1),
        ..LocalQosPolicy::default()
    })
}

fn batches(units: usize) -> u64 {
    units.div_ceil(N) as u64
}

#[test]
fn unit_progress_and_admission_counts_add_up_exactly() {
    let scheduler = one_operation();
    let probe = Arc::new(CheckpointWorkProbe::default());
    let progress = Arc::new(AtomicU64::new(0));
    let work = probe
        .context(scheduler.clone())
        .with_progress_counter(progress.clone());
    let units = 1_000;
    for _ in 0..units {
        work.start_unit().unwrap().finish();
    }
    let stats = work.unit_batch_stats();
    assert_eq!(progress.load(Ordering::Relaxed), units as u64);
    assert_eq!(stats.units, units as u64);
    assert_eq!(stats.finished_units, units as u64);
    assert_eq!(stats.abandoned_units, 0);
    assert_eq!(probe.started.load(Ordering::SeqCst), units);
    assert_eq!(probe.completed.load(Ordering::SeqCst), units);
    // One admission and one clock read per batch instead of one admission
    // and two clock reads per unit.
    assert_eq!(stats.admissions, batches(units));
    assert_eq!(
        probe.admissions.load(Ordering::SeqCst),
        batches(units) as usize
    );
    assert_eq!(stats.clock_reads, batches(units));
    assert_eq!(stats.refusals, 0);
    assert_eq!(probe.peak_units.load(Ordering::SeqCst), 1);
    probe.assert_released(&scheduler);
    // The last batch completes when the owner ends it.
    assert_eq!(probe.active_units.load(Ordering::SeqCst), 1);
    work.release_unit_batch();
    assert_eq!(probe.active_units.load(Ordering::SeqCst), 0);
    assert_eq!(work.unit_batch_stats().clock_reads, batches(units) + 1);

    // Classification and abandoned units are counted, but are not progress.
    work.classify(|work| {
        for index in 0..10 {
            let unit = work.start_unit().unwrap();
            if index % 3 == 0 {
                drop(unit);
            } else {
                unit.finish();
            }
        }
        Ok::<_, ()>(())
    })
    .unwrap();
    let stats = work.unit_batch_stats();
    assert_eq!(stats.units, units as u64 + 11);
    assert_eq!(stats.abandoned_units, 4);
    assert_eq!(stats.finished_units + stats.abandoned_units, stats.units);
    assert_eq!(progress.load(Ordering::Relaxed), units as u64 + 6);
    assert_eq!(
        probe.started.load(Ordering::SeqCst),
        probe.completed.load(Ordering::SeqCst)
    );
    // `classify` ends its batch.
    assert_eq!(probe.active_units.load(Ordering::SeqCst), 0);
    probe.assert_released(&scheduler);
}

#[test]
fn cancellation_at_every_unit_inside_and_across_batches_stops_the_next_unit() {
    let scheduler = one_operation();
    for cut in 1..=(2 * N + 3) {
        let probe = Arc::new(CheckpointWorkProbe::default());
        probe.cancel_after.store(cut, Ordering::SeqCst);
        let progress = Arc::new(AtomicU64::new(0));
        let work = probe
            .context(scheduler.clone())
            .with_progress_counter(progress.clone());
        let error = loop {
            match work.start_unit() {
                Ok(unit) => unit.finish(),
                Err(error) => break error,
            }
        };
        assert_eq!(
            error,
            CheckpointWorkError::Stopped(RuntimeCancellationReason::Cancelled),
            "cut={cut}"
        );
        // Not one unit starts after the cancellation, wherever it falls in
        // the batch.
        assert_eq!(probe.started.load(Ordering::SeqCst), cut, "cut={cut}");
        assert_eq!(probe.completed.load(Ordering::SeqCst), cut, "cut={cut}");
        assert_eq!(progress.load(Ordering::Relaxed), cut as u64);
        let stats = work.unit_batch_stats();
        assert_eq!(stats.units, cut as u64);
        assert_eq!(stats.admissions, batches(cut), "cut={cut}");
        // A stopped task does not keep its idle batch.
        assert_eq!(probe.active_units.load(Ordering::SeqCst), 0, "cut={cut}");
        probe.assert_released(&scheduler);
    }
}

#[test]
fn cancellation_from_another_thread_is_observed_by_the_next_unit() {
    let scheduler = one_operation();
    let probe = Arc::new(CheckpointWorkProbe::default());
    let work = probe.context(scheduler.clone());
    let cancelled = Arc::new(AtomicBool::new(false));
    let canceller = {
        let token: RuntimeCancellationToken = probe.cancellation.clone();
        let cancelled = cancelled.clone();
        std::thread::spawn(move || {
            std::thread::sleep(std::time::Duration::from_millis(20));
            token.cancel();
            cancelled.store(true, Ordering::SeqCst);
        })
    };
    let mut after_cancel = 0;
    loop {
        let observed = cancelled.load(Ordering::SeqCst);
        match work.start_unit() {
            Ok(unit) => {
                assert!(!observed, "a unit started after cancellation was published");
                unit.finish();
            }
            Err(error) => {
                assert!(matches!(error, CheckpointWorkError::Stopped(_)));
                break;
            }
        }
        after_cancel += usize::from(observed);
    }
    canceller.join().unwrap();
    assert_eq!(after_cancel, 0);
    probe.assert_released(&scheduler);
}

#[test]
fn abandoned_unit_fails_its_batch_and_releases_it_immediately() {
    let scheduler = one_operation();
    let probe = Arc::new(CheckpointWorkProbe::default());
    let work = probe.context(scheduler.clone());
    for _ in 0..10 {
        work.start_unit().unwrap().finish();
    }
    let unit = work.start_unit().unwrap();
    assert_eq!(scheduler.state().running_background_operations, 1);
    drop(unit);
    // Released at once with a failed outcome, without waiting for the
    // batch bound or the owner.
    assert_eq!(probe.active_units.load(Ordering::SeqCst), 0);
    assert_eq!(scheduler.state().running_background_operations, 0);
    let stats = work.unit_batch_stats();
    assert_eq!(
        (stats.units, stats.abandoned_units, stats.admissions),
        (11, 1, 1)
    );
    work.start_unit().unwrap().finish();
    assert_eq!(work.unit_batch_stats().admissions, 2);
    probe.assert_released(&scheduler);
}

#[test]
fn competing_background_work_preempts_an_idle_batch_at_the_next_unit() {
    let scheduler = one_operation();
    let probe = Arc::new(CheckpointWorkProbe::default());
    let work = probe.context(scheduler.clone());
    for _ in 0..10 {
        work.start_unit().unwrap().finish();
    }
    // A running unit keeps its operation, as a per-unit permit did.
    let running = work.start_unit().unwrap();
    assert!(scheduler
        .try_start(WorkRequest::background(WorkClass::Projection, 1))
        .is_err());
    running.finish();
    // Between units the batch is idle: competing work takes the operation
    // mid-batch, and the builder's very next unit is deferred.
    let competitor = scheduler
        .try_start(WorkRequest::background(WorkClass::Projection, 1))
        .unwrap();
    assert!(matches!(
        work.start_unit(),
        Err(CheckpointWorkError::Admission(QosAdmission::Defer { .. }))
    ));
    assert_eq!(probe.started.load(Ordering::SeqCst), 11);
    let stats = work.unit_batch_stats();
    assert_eq!((stats.admissions, stats.refusals), (2, 1));
    competitor.finish();
    work.start_unit().unwrap().finish();
    assert_eq!(work.unit_batch_stats().admissions, 3);
    probe.assert_released(&scheduler);
}

#[test]
fn nested_units_join_the_running_batch_under_one_operation() {
    let scheduler = one_operation();
    let probe = Arc::new(CheckpointWorkProbe::default());
    let work = probe.context(scheduler.clone());
    let outer = work.start_unit().unwrap();
    for _ in 0..(2 * N) {
        let inner = work.clone().start_unit().unwrap();
        assert_eq!(scheduler.state().running_background_operations, 1);
        inner.finish();
    }
    outer.finish();
    let stats = work.unit_batch_stats();
    assert_eq!(stats.units, 2 * N as u64 + 1);
    // A running batch cannot be replaced; the bound applies once it is idle.
    assert_eq!(stats.admissions, 1);
    work.start_unit().unwrap().finish();
    assert_eq!(work.unit_batch_stats().admissions, 2);
    probe.assert_released(&scheduler);
}

#[test]
fn deadline_is_checked_at_every_batch_boundary() {
    let scheduler = one_operation();
    let probe = Arc::new(CheckpointWorkProbe::default());
    probe.context(scheduler.clone());
    let expired = RuntimeTaskContext::new(
        probe.cancellation.clone(),
        Some(Instant::now() - Duration::from_millis(1)),
    );
    let work = CheckpointWorkContext::new(expired).with_scheduler(scheduler.clone());
    assert!(matches!(
        work.start_unit(),
        Err(CheckpointWorkError::Stopped(
            RuntimeCancellationReason::DeadlineExceeded
        ))
    ));
    assert_eq!(work.unit_batch_stats().admissions, 0);

    let short = RuntimeTaskContext::new(
        probe.cancellation.clone(),
        Some(Instant::now() + Duration::from_millis(50)),
    );
    let work = CheckpointWorkContext::new(short).with_scheduler(scheduler.clone());
    work.start_unit().unwrap().finish();
    std::thread::sleep(std::time::Duration::from_millis(60));
    // The deadline passed inside the batch: at most the remaining units of
    // this batch run before the next boundary observes it.
    for _ in 1..N {
        work.start_unit().unwrap().finish();
    }
    assert!(matches!(
        work.start_unit(),
        Err(CheckpointWorkError::Stopped(
            RuntimeCancellationReason::DeadlineExceeded
        ))
    ));
    assert_eq!(work.unit_batch_stats().units, N as u64);
    assert_eq!(scheduler.state().running_background_operations, 0);
    // The ordinary task checkpoint still observes the deadline immediately.
    assert!(work.checkpoint().is_err());
}

#[test]
fn input_io_waves_stay_per_item_inside_batched_units() {
    let scheduler = one_operation();
    let probe = Arc::new(CheckpointWorkProbe::default());
    let work = probe.context(scheduler.clone());
    let items = 3 * N + 7;
    let mut input = 0..items;
    let mut seen = 0;
    loop {
        let (item, unit) = work.next_input(&mut input, false).unwrap();
        unit.finish();
        if item.is_none() {
            break;
        }
        seen += 1;
    }
    assert_eq!(seen, items);
    // Runtime-governor I/O admission, where foreground work takes priority,
    // is still requested once per item.
    assert_eq!(probe.io_waves.load(Ordering::SeqCst), items + 1);
    assert_eq!(work.unit_batch_stats().admissions, batches(items + 1));
    probe.assert_released(&scheduler);
}

#[test]
fn contexts_sharing_a_one_operation_budget_interleave_their_batches() {
    let scheduler = one_operation();
    let probe = Arc::new(CheckpointWorkProbe::default());
    let first = probe.context(scheduler.clone());
    let second =
        CheckpointWorkContext::new(first.task_context().clone()).with_scheduler(scheduler.clone());
    let alternations = AtomicUsize::new(0);
    for _ in 0..(3 * N) {
        first.start_unit().unwrap().finish();
        second.start_unit().unwrap().finish();
        alternations.fetch_add(1, Ordering::Relaxed);
    }
    // Each idle batch is reclaimed by the other context's admission.
    assert_eq!(first.unit_batch_stats().admissions, 3 * N as u64);
    assert_eq!(second.unit_batch_stats().admissions, 3 * N as u64);
    assert_eq!(scheduler.state().running_background_operations, 0);
    assert_eq!(alternations.load(Ordering::Relaxed), 3 * N);
}

/// #1651: clones are one shared handle. Units started through any clone are
/// charged to the same batch and progress counter, and the builder methods
/// copy on write, so an already published handle never changes.
#[test]
fn clones_share_one_handle_and_builders_copy_on_write() {
    let scheduler = one_operation();
    let probe = Arc::new(CheckpointWorkProbe::default());
    let progress = Arc::new(AtomicU64::new(0));
    let work = probe
        .context(scheduler.clone())
        .with_progress_counter(progress.clone());
    let clone = work.clone();
    assert!(work.is_same(&clone));
    for index in 0..(3 * N + 5) {
        let context = if index % 2 == 0 { &work } else { &clone };
        context.start_unit().unwrap().finish();
    }
    let units = 3 * N as u64 + 5;
    assert_eq!(progress.load(Ordering::Relaxed), units);
    assert_eq!(work.unit_batch_stats(), clone.unit_batch_stats());
    assert_eq!(work.unit_batch_stats().units, units);
    assert_eq!(work.unit_batch_stats().admissions, batches(units as usize));

    // A builder applied to a clone leaves the original handle untouched but
    // keeps charging the same batch.
    let other = Arc::new(AtomicU64::new(0));
    let retracked = clone.with_progress_counter(other.clone());
    assert!(!work.is_same(&retracked));
    retracked.start_unit().unwrap().finish();
    work.start_unit().unwrap().finish();
    assert_eq!(other.load(Ordering::Relaxed), 1);
    assert_eq!(progress.load(Ordering::Relaxed), units + 1);
    assert_eq!(work.unit_batch_stats().units, units + 2);
    assert_eq!(retracked.unit_batch_stats(), work.unit_batch_stats());
    work.release_unit_batch();
    probe.assert_released(&scheduler);
}

/// #1651: retained builders re-bind per record; only another context (a new
/// attempt or a classification scope) replaces the stored one.
#[test]
fn rebind_replaces_only_another_context() {
    let work = CheckpointWorkContext::default().with_scheduler(one_operation());
    let mut bound = work.clone();
    let before = super::tests::rebinds();
    for _ in 0..1_000 {
        bound.rebind(&work);
    }
    assert_eq!(super::tests::rebinds(), before);
    assert!(bound.is_same(&work));

    let forked = work.fork_handle();
    assert!(!forked.is_same(&work));
    bound.rebind(&forked);
    assert_eq!(super::tests::rebinds(), before + 1);
    assert!(bound.is_same(&forked));

    work.classify(|scoped| {
        assert!(!scoped.is_same(&work));
        bound.rebind(scoped);
        bound.rebind(scoped);
        Ok::<_, ()>(())
    })
    .unwrap();
    assert_eq!(super::tests::rebinds(), before + 2);
    let fresh = CheckpointWorkContext::default();
    bound.rebind(&fresh);
    assert_eq!(super::tests::rebinds(), before + 3);
    assert!(bound.is_same(&fresh));
}

/// Without a scheduler each unit still observes cancellation and counts
/// progress exactly; a unit without a progress counter holds nothing.
#[test]
fn unscheduled_units_count_progress_and_observe_cancellation_at_every_unit() {
    for cut in [1usize, 2, N - 1, N, N + 1, 3 * N] {
        let token = RuntimeCancellationToken::new();
        let progress = Arc::new(AtomicU64::new(0));
        let work = CheckpointWorkContext::new(RuntimeTaskContext::without_deadline(token.clone()))
            .with_progress_counter(progress.clone());
        let mut started = 0usize;
        let error = loop {
            match work.start_unit() {
                Ok(unit) => {
                    started += 1;
                    unit.finish();
                    if started == cut {
                        token.cancel();
                    }
                }
                Err(error) => break error,
            }
        };
        assert_eq!(
            error,
            CheckpointWorkError::Stopped(RuntimeCancellationReason::Cancelled)
        );
        assert_eq!(started, cut);
        assert_eq!(progress.load(Ordering::Relaxed), cut as u64);
        assert_eq!(work.unit_batch_stats(), CheckpointUnitBatchStats::default());
    }
    let plain = CheckpointWorkContext::default();
    let unit = plain.start_unit().unwrap();
    assert!(unit.accounting.is_none());
    unit.finish();
}

// Grouped units (#2163): `G` builder units share one accounted unit.

const G: usize = CHECKPOINT_UNITS_PER_GROUP;

/// A grouped context whose group clock stands still: only the unit bound
/// ends a group, so the counts do not depend on how fast the test runs.
fn grouped(
    probe: &Arc<CheckpointWorkProbe>,
    scheduler: &LocalQosScheduler,
) -> CheckpointWorkContext {
    probe.context(scheduler.clone()).with_grouped_units_clocked(
        G,
        CHECKPOINT_UNIT_GROUP_TIME_CAP,
        Arc::new(ManualClock::default()),
    )
}

#[test]
fn grouped_units_charge_one_accounted_unit_per_group_and_count_every_builder_unit() {
    let scheduler = one_operation();
    let probe = Arc::new(CheckpointWorkProbe::default());
    let progress = Arc::new(AtomicU64::new(0));
    let work = grouped(&probe, &scheduler).with_progress_counter(progress.clone());
    let units = 1_000;
    for index in 0..units {
        work.start_unit().unwrap().finish();
        // The open group's accounted unit stays charged between its builder
        // units: the work between them is running work.
        assert_eq!(scheduler.state().running_background_operations, 1);
        // Progress is published per ended group, at most one group late.
        let published = progress.load(Ordering::Relaxed);
        assert_eq!(published, (index / G * G) as u64, "index={index}");
    }
    let groups = units.div_ceil(G);
    let stats = work.unit_batch_stats();
    assert_eq!(stats.units, groups as u64);
    assert_eq!(stats.builder_units, ((groups - 1) * G) as u64);
    assert_eq!(probe.started.load(Ordering::SeqCst), groups);
    assert_eq!(probe.completed.load(Ordering::SeqCst), groups - 1);
    assert_eq!(stats.admissions, batches(groups));
    assert_eq!(stats.clock_reads, batches(groups));
    work.release_unit_batch();
    let stats = work.unit_batch_stats();
    assert_eq!(progress.load(Ordering::Relaxed), units as u64);
    assert_eq!(stats.builder_units, units as u64);
    assert_eq!(stats.finished_units, groups as u64);
    assert_eq!(stats.abandoned_units, 0);
    assert_eq!(probe.active_units.load(Ordering::SeqCst), 0);
    probe.assert_released(&scheduler);

    // The classification unit is not progress; the work inside is.
    let before = progress.load(Ordering::Relaxed);
    work.classify(|work| {
        for _ in 0..(G + 3) {
            work.start_unit().unwrap().finish();
        }
        Ok::<_, ()>(())
    })
    .unwrap();
    assert_eq!(progress.load(Ordering::Relaxed) - before, (G + 3) as u64);
    assert_eq!(
        work.unit_batch_stats().builder_units,
        (units + G + 4) as u64
    );
    probe.assert_released(&scheduler);
}

#[test]
fn grouped_units_observe_cancellation_at_every_builder_unit() {
    let scheduler = one_operation();
    for cut in 1..=(3 * G + 2) {
        let probe = Arc::new(CheckpointWorkProbe::default());
        let progress = Arc::new(AtomicU64::new(0));
        let work = grouped(&probe, &scheduler).with_progress_counter(progress.clone());
        let mut started = 0;
        let error = loop {
            match work.start_unit() {
                Ok(unit) => {
                    started += 1;
                    unit.finish();
                    if started == cut {
                        probe.cancellation.cancel();
                    }
                }
                Err(error) => break error,
            }
        };
        assert_eq!(
            error,
            CheckpointWorkError::Stopped(RuntimeCancellationReason::Cancelled),
            "cut={cut}"
        );
        // Not one builder unit starts after the cancellation, wherever it
        // falls in a group, and the stopped start ends the group and batch.
        assert_eq!(started, cut);
        let stats = work.unit_batch_stats();
        assert_eq!(stats.builder_units, cut as u64, "cut={cut}");
        assert_eq!(stats.units, cut.div_ceil(G) as u64, "cut={cut}");
        assert_eq!(progress.load(Ordering::Relaxed), cut as u64, "cut={cut}");
        assert_eq!(probe.active_units.load(Ordering::SeqCst), 0, "cut={cut}");
        probe.assert_released(&scheduler);
    }
}

#[test]
fn failed_classification_ends_its_group_abandoned_without_progress() {
    let scheduler = one_operation();
    let probe = Arc::new(CheckpointWorkProbe::default());
    let progress = Arc::new(AtomicU64::new(0));
    let work = grouped(&probe, &scheduler).with_progress_counter(progress.clone());
    let result = work.classify(|work| {
        for _ in 0..(G + 5) {
            work.start_unit().unwrap().finish();
        }
        // Dropped unfinished: the group is not ended early.
        drop(work.start_unit().unwrap());
        assert_eq!(scheduler.state().running_background_operations, 1);
        Err::<(), _>("operation failed")
    });
    assert!(matches!(
        result,
        Err(CheckpointOperationError::Operation("operation failed"))
    ));
    let stats = work.unit_batch_stats();
    // The first group (classification unit + G - 1) ended at the next
    // start; the second ended abandoned with the operation.
    assert_eq!(
        (stats.units, stats.finished_units, stats.abandoned_units),
        (2, 1, 1)
    );
    assert_eq!(stats.builder_units, (G + 7) as u64);
    assert_eq!(progress.load(Ordering::Relaxed), (G - 1) as u64);
    assert_eq!(probe.active_units.load(Ordering::SeqCst), 0);
    probe.assert_released(&scheduler);
}

#[test]
fn competing_background_work_takes_the_operation_at_a_group_boundary() {
    let scheduler = one_operation();
    let probe = Arc::new(CheckpointWorkProbe::default());
    let work = grouped(&probe, &scheduler);
    for _ in 0..3 {
        work.start_unit().unwrap().finish();
    }
    // Inside a group the operation stays charged.
    assert!(scheduler
        .try_start(WorkRequest::background(WorkClass::Projection, 1))
        .is_err());
    // An owner releases before it waits: the group ends and the batch
    // is free for competing work, which defers the next group.
    work.release_unit_batch();
    let competitor = scheduler
        .try_start(WorkRequest::background(WorkClass::Projection, 1))
        .unwrap();
    assert!(matches!(
        work.start_unit(),
        Err(CheckpointWorkError::Admission(QosAdmission::Defer { .. }))
    ));
    competitor.finish();
    work.start_unit().unwrap().finish();
    work.release_unit_batch();
    let stats = work.unit_batch_stats();
    assert_eq!((stats.units, stats.admissions, stats.refusals), (2, 3, 1));
    assert_eq!(stats.builder_units, 4);
    probe.assert_released(&scheduler);
}

#[test]
fn grouped_deadline_is_checked_at_every_group() {
    let scheduler = one_operation();
    let probe = Arc::new(CheckpointWorkProbe::default());
    probe.context(scheduler.clone());
    let short = RuntimeTaskContext::new(
        probe.cancellation.clone(),
        Some(Instant::now() + Duration::from_millis(50)),
    );
    // The group clock stands still, so only the unit bound ends groups
    // (the time cap has its own test).
    let work = CheckpointWorkContext::new(short)
        .with_scheduler(scheduler.clone())
        .with_grouped_units_clocked(
            G,
            CHECKPOINT_UNIT_GROUP_TIME_CAP,
            Arc::new(ManualClock::default()),
        );
    work.start_unit().unwrap().finish();
    std::thread::sleep(std::time::Duration::from_millis(60));
    // The deadline passed inside the first group: at most the rest of that
    // group runs, and the next group's start observes it (not only the
    // next batch of `N` groups).
    for _ in 1..G {
        work.start_unit().unwrap().finish();
    }
    assert!(matches!(
        work.start_unit(),
        Err(CheckpointWorkError::Stopped(
            RuntimeCancellationReason::DeadlineExceeded
        ))
    ));
    let stats = work.unit_batch_stats();
    assert_eq!(stats.builder_units, G as u64);
    assert_eq!((stats.units, stats.admissions), (1, 1));
    assert_eq!(scheduler.state().running_background_operations, 0);
}

#[test]
fn dropping_a_grouped_context_ends_its_open_group() {
    let scheduler = one_operation();
    let probe = Arc::new(CheckpointWorkProbe::default());
    let progress = Arc::new(AtomicU64::new(0));
    let work = grouped(&probe, &scheduler).with_progress_counter(progress.clone());
    let clone = work.clone();
    for _ in 0..5 {
        clone.start_unit().unwrap().finish();
    }
    drop(clone);
    assert_eq!(scheduler.state().running_background_operations, 1);
    drop(work);
    assert_eq!(progress.load(Ordering::Relaxed), 5);
    assert_eq!(probe.completed.load(Ordering::SeqCst), 1);
    probe.assert_released(&scheduler);
}

/// A manual group clock (nanoseconds); coarse and precise readings agree.
#[derive(Debug, Default)]
struct ManualClock(AtomicU64);

impl super::group::GroupClock for ManualClock {
    fn precise_nanos(&self) -> u64 {
        self.0.load(Ordering::SeqCst)
    }

    fn coarse_nanos(&self) -> u64 {
        self.0.load(Ordering::SeqCst)
    }
}

#[test]
fn a_group_past_its_time_cap_ends_at_the_next_builder_unit() {
    const CAP: Duration = CHECKPOINT_UNIT_GROUP_TIME_CAP;
    let cap = CAP.as_nanos() as u64;
    let scheduler = one_operation();
    let probe = Arc::new(CheckpointWorkProbe::default());
    let progress = Arc::new(AtomicU64::new(0));
    let clock = Arc::new(ManualClock::default());
    clock.0.store(1_000_000_000, Ordering::SeqCst);
    let work = probe
        .context(scheduler.clone())
        .with_progress_counter(progress.clone())
        .with_grouped_units_clocked(G, CAP, clock.clone());
    // Opens a group at t0; units within the cap join it.
    work.start_unit().unwrap().finish();
    clock.0.fetch_add(cap - 1, Ordering::SeqCst);
    work.start_unit().unwrap().finish();
    work.start_unit().unwrap().finish();
    assert_eq!(work.unit_batch_stats().units, 1);
    assert_eq!(progress.load(Ordering::Relaxed), 0);
    // The group has now held the slot for the cap: the next builder unit
    // ends it (3 builder units, far below `G`) and opens the next group.
    clock.0.fetch_add(1, Ordering::SeqCst);
    work.start_unit().unwrap().finish();
    let stats = work.unit_batch_stats();
    assert_eq!((stats.units, stats.finished_units), (2, 1));
    assert_eq!(stats.builder_units, 3);
    assert_eq!(progress.load(Ordering::Relaxed), 3);
    assert_eq!(probe.completed.load(Ordering::SeqCst), 1);
    // The next group starts its own cap: one long gap ends it at once.
    for _ in 0..3 {
        work.start_unit().unwrap().finish();
    }
    clock.0.fetch_add(10 * cap, Ordering::SeqCst);
    work.start_unit().unwrap().finish();
    let stats = work.unit_batch_stats();
    assert_eq!(stats.units, 3);
    assert_eq!(stats.builder_units, 7);
    // A group whose units are fast still ends at `G` units.
    for _ in 1..G {
        work.start_unit().unwrap().finish();
    }
    assert_eq!(work.unit_batch_stats().units, 3);
    work.start_unit().unwrap().finish();
    assert_eq!(work.unit_batch_stats().units, 4);
    work.release_unit_batch();
    assert_eq!(progress.load(Ordering::Relaxed), (8 + G) as u64);
    probe.assert_released(&scheduler);
}

#[test]
fn group_stats_record_how_long_each_group_held_the_slot() {
    let scheduler = one_operation();
    let probe = Arc::new(CheckpointWorkProbe::default());
    let clock = Arc::new(ManualClock::default());
    let work = probe.context(scheduler.clone()).with_grouped_units_clocked(
        G,
        CHECKPOINT_UNIT_GROUP_TIME_CAP,
        clock.clone(),
    );
    let before = super::group::checkpoint_unit_group_stats();
    work.start_unit().unwrap().finish();
    // A hold far above anything a concurrent test records.
    clock.0.fetch_add(1 << 38, Ordering::SeqCst);
    work.release_unit_batch();
    let after = super::group::checkpoint_unit_group_stats();
    assert!(after.groups > before.groups);
    assert!(after.hold_buckets[38] > before.hold_buckets[38]);
    assert!(after.max_hold_nanos >= 1 << 38);
    probe.assert_released(&scheduler);
}

/// An I/O wave controller whose `acquire` reports entry and then blocks
/// until released, like a wave waiting for a governor I/O slot.
#[derive(Debug, Default)]
struct BlockingIoWaves {
    entered: Mutex<Option<std::sync::mpsc::Sender<()>>>,
    release: Mutex<Option<std::sync::mpsc::Receiver<()>>>,
}

#[derive(Debug)]
struct NoWave;

impl RuntimeIoWaveController for BlockingIoWaves {
    fn try_acquire(
        &self,
        _: NonZeroUsize,
        _: &RuntimeTaskContext,
    ) -> Result<Option<Box<dyn RuntimeIoWavePermit>>, RuntimeIoWaveError> {
        Ok(Some(Box::new(NoWave)))
    }

    fn acquire(
        &self,
        _: NonZeroUsize,
        _: &RuntimeTaskContext,
    ) -> Result<Box<dyn RuntimeIoWavePermit>, RuntimeIoWaveError> {
        let entered = self.entered.lock().unwrap().take();
        if let Some(entered) = entered {
            entered.send(()).unwrap();
            let release = self.release.lock().unwrap().take().unwrap();
            release.recv().unwrap();
        }
        Ok(Box::new(NoWave))
    }
}

/// #2163: a grouped context ends its open group before an I/O wave, so a
/// wave that blocks (or the I/O after it) never holds the local QoS slot:
/// competing background work gets the slot while the builder is blocked.
#[test]
fn a_blocked_io_wave_does_not_hold_the_groups_qos_slot() {
    for direct in [false, true] {
        let scheduler = one_operation();
        let (entered_tx, entered) = std::sync::mpsc::channel();
        let (release, release_rx) = std::sync::mpsc::channel();
        let waves = Arc::new(BlockingIoWaves {
            entered: Mutex::new(Some(entered_tx)),
            release: Mutex::new(Some(release_rx)),
        });
        let progress = Arc::new(AtomicU64::new(0));
        let work = CheckpointWorkContext::new(
            RuntimeTaskContext::default().with_io_wave_controller(waves),
        )
        .with_scheduler(scheduler.clone())
        .with_progress_counter(progress.clone())
        .with_grouped_units_clocked(
            G,
            CHECKPOINT_UNIT_GROUP_TIME_CAP,
            Arc::new(ManualClock::default()),
        );
        for _ in 0..3 {
            work.start_unit().unwrap().finish();
        }
        // The open group holds the slot between its units.
        assert!(scheduler
            .try_start(WorkRequest::background(WorkClass::Projection, 1))
            .is_err());
        let blocked = std::thread::spawn({
            let work = work.clone();
            move || {
                // Builder code waits for a wave between two units, through
                // the context or its task directly.
                let wave = if direct {
                    work.task_context()
                        .acquire_io_wave(NonZeroUsize::MIN)
                        .unwrap()
                } else {
                    work.io_wave().unwrap()
                };
                drop(wave);
                work.start_unit().unwrap().finish();
                work.release_unit_batch();
            }
        });
        entered.recv().unwrap();
        // Blocked mid-catch-up: the group ended before the wave, its units
        // are published as progress, and the slot is free for other work.
        let published = progress.load(Ordering::Relaxed);
        let competitor = scheduler.try_start(WorkRequest::background(WorkClass::Projection, 1));
        let freed = competitor.is_ok();
        if let Ok(competitor) = competitor {
            competitor.finish();
        }
        release.send(()).unwrap();
        blocked.join().unwrap();
        assert!(
            freed,
            "the slot is free while the builder waits (direct={direct})"
        );
        assert_eq!(published, 3, "direct={direct}");
        let stats = work.unit_batch_stats();
        assert_eq!((stats.units, stats.builder_units), (2, 4));
        assert_eq!(progress.load(Ordering::Relaxed), 4);
        assert_eq!(scheduler.state().running_background_operations, 0);
    }
}

/// #2163 review: a live builder unit keeps its group's accounted unit (and
/// the batch's slot) across full groups and an owner release, as a live
/// unit keeps an ungrouped running batch. Only finished units are progress.
#[test]
fn a_live_outer_unit_keeps_the_group_accounted_across_group_boundaries() {
    let scheduler = one_operation();
    let probe = Arc::new(CheckpointWorkProbe::default());
    let progress = Arc::new(AtomicU64::new(0));
    let work = grouped(&probe, &scheduler).with_progress_counter(progress.clone());
    let outer = work.start_unit().unwrap();
    let inner_units = 3 * G;
    for _ in 0..inner_units {
        let inner = work.clone().start_unit().unwrap();
        assert_eq!(scheduler.state().running_background_operations, 1);
        inner.finish();
        assert_eq!(scheduler.state().running_background_operations, 1);
    }
    // Groups 1-3 handed the live outer unit over as they filled; they
    // published their finished inner units only (G - 1, G and G).
    assert_eq!(progress.load(Ordering::Relaxed), (3 * G - 1) as u64);
    let stats = work.unit_batch_stats();
    assert_eq!((stats.units, stats.finished_units), (4, 3));
    // An owner release with a live unit closes the group but keeps it, and
    // the slot, until the unit ends.
    work.release_unit_batch();
    assert_eq!(scheduler.state().running_background_operations, 1);
    assert!(scheduler
        .try_start(WorkRequest::background(WorkClass::Projection, 1))
        .is_err());
    outer.finish();
    assert_eq!(progress.load(Ordering::Relaxed), (inner_units + 1) as u64);
    let stats = work.unit_batch_stats();
    assert_eq!(
        (stats.units, stats.finished_units, stats.abandoned_units),
        (4, 4, 0)
    );
    assert_eq!(stats.builder_units, (inner_units + 1) as u64);
    assert_eq!(probe.active_units.load(Ordering::SeqCst), 0);
    probe.assert_released(&scheduler);
}

/// #2163 review: a dropped builder unit fails its group (abandoned, no
/// progress), and a failed operation's group with a live unit ends
/// abandoned when that unit ends, not before.
#[test]
fn an_abandoned_builder_unit_fails_its_group_and_is_not_progress() {
    let scheduler = one_operation();
    let probe = Arc::new(CheckpointWorkProbe::default());
    let progress = Arc::new(AtomicU64::new(0));
    let work = grouped(&probe, &scheduler).with_progress_counter(progress.clone());
    for _ in 0..3 {
        work.start_unit().unwrap().finish();
    }
    drop(work.start_unit().unwrap());
    for _ in 0..2 {
        work.start_unit().unwrap().finish();
    }
    // The group stays charged until it ends.
    assert_eq!(scheduler.state().running_background_operations, 1);
    work.release_unit_batch();
    let stats = work.unit_batch_stats();
    assert_eq!(
        (stats.units, stats.finished_units, stats.abandoned_units),
        (1, 0, 1)
    );
    assert_eq!(stats.builder_units, 6);
    assert_eq!(progress.load(Ordering::Relaxed), 0);
    probe.assert_released(&scheduler);

    // The next group starts clean.
    work.start_unit().unwrap().finish();
    work.release_unit_batch();
    assert_eq!(progress.load(Ordering::Relaxed), 1);
    assert_eq!(work.unit_batch_stats().finished_units, 1);

    // A failed operation with a live unit: the group ends abandoned only
    // when the unit ends.
    let live = work.start_unit().unwrap();
    work.end_unit_batch(true);
    assert_eq!(scheduler.state().running_background_operations, 1);
    live.finish();
    let stats = work.unit_batch_stats();
    assert_eq!((stats.finished_units, stats.abandoned_units), (1, 2));
    assert_eq!(progress.load(Ordering::Relaxed), 1);
    assert_eq!(probe.active_units.load(Ordering::SeqCst), 0);
    probe.assert_released(&scheduler);
}

/// #2163 review: an I/O wave acquired while a builder unit is live does not
/// end the group under it: the live unit keeps the slot through the wave,
/// as an ungrouped live unit does, and the group ends when the unit ends.
#[test]
fn an_io_wave_does_not_end_a_group_with_a_live_unit() {
    let scheduler = one_operation();
    let (entered_tx, entered) = std::sync::mpsc::channel();
    let (release, release_rx) = std::sync::mpsc::channel();
    let waves = Arc::new(BlockingIoWaves {
        entered: Mutex::new(Some(entered_tx)),
        release: Mutex::new(Some(release_rx)),
    });
    let progress = Arc::new(AtomicU64::new(0));
    let work =
        CheckpointWorkContext::new(RuntimeTaskContext::default().with_io_wave_controller(waves))
            .with_scheduler(scheduler.clone())
            .with_progress_counter(progress.clone())
            .with_grouped_units_clocked(
                G,
                CHECKPOINT_UNIT_GROUP_TIME_CAP,
                Arc::new(ManualClock::default()),
            );
    work.start_unit().unwrap().finish();
    let outer = work.start_unit().unwrap();
    let blocked = std::thread::spawn({
        let work = work.clone();
        move || {
            drop(work.io_wave().unwrap());
            work.start_unit().unwrap().finish();
        }
    });
    entered.recv().unwrap();
    let competitor = scheduler.try_start(WorkRequest::background(WorkClass::Projection, 1));
    let held = competitor.is_err();
    if let Ok(competitor) = competitor {
        competitor.finish();
    }
    let published = progress.load(Ordering::Relaxed);
    release.send(()).unwrap();
    blocked.join().unwrap();
    assert!(held, "the live unit keeps the slot through the wave");
    assert_eq!(published, 0, "nothing is published while the unit is live");
    // The wave closed the group; the unit after the wave handed the live
    // outer unit to a new group.
    assert_eq!(work.unit_batch_stats().units, 2);
    outer.finish();
    work.release_unit_batch();
    let stats = work.unit_batch_stats();
    assert_eq!(
        (stats.units, stats.finished_units, stats.abandoned_units),
        (2, 2, 0)
    );
    assert_eq!(stats.builder_units, 3);
    assert_eq!(progress.load(Ordering::Relaxed), 3);
    assert_eq!(scheduler.state().running_background_operations, 0);
}
