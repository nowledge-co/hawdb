// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

//! Search delta publication and catch-up under a caller-chosen
//! `SearchMaintenanceAdmission`.
//!
//! The plain entry points admit Background maintenance with a default
//! context: they refuse at once while the pool is busy and yield with
//! `queued_ahead` to any queued waiter. The `_with_admission` variants queue
//! in the Background pool for the caller's wait window (FIFO behind earlier
//! waiters), and their deadline or cancellation while queued returns
//! `RuntimeTaskStopped` with nothing applied.

// Helpers serve the `background-maintenance` tests; the minimal build omits them.
#![cfg_attr(
    not(feature = "background-maintenance"),
    allow(dead_code, unused_imports)
)]

use super::search_compaction_2098_tests::{
    delta, files, four_segment_store, pairwise, BOOTSTRAP_DOCUMENTS,
};
use super::*;
use crate::SearchMaintenanceAdmission;
use hawdb_core::RuntimeCancellationToken;
use hawdb_qos::{RuntimeGovernor, RuntimePermit, RuntimeWorkPriority, RuntimeWorkRequest};
use std::path::Path;
use std::time::{Duration, Instant};

const MANIFEST: &str = "search_projection.out_of_core.manifest.hawdb";
/// Generous bound for anything that should happen promptly.
const PROMPT: Duration = Duration::from_secs(20);

fn governor(handle: &EmbeddedStoreHandle) -> RuntimeGovernor {
    handle
        .read_store()
        .unwrap()
        .graph
        .runtime_governor()
        .clone()
}

/// Fills the Background task pool with non-blocking requests, so the shared
/// blocking-task slots stay free (see `hold_foreground`).
fn hold_background(governor: &RuntimeGovernor) -> Vec<RuntimePermit> {
    let mut held = Vec::new();
    loop {
        match governor.try_admit(
            RuntimeWorkRequest::background_maintenance(0)
                .with_blocking(false)
                .with_cpu_slots(0),
        ) {
            Ok(permit) => held.push(permit),
            Err(error) => {
                assert!(error.is_retryable(), "{error:?}");
                break;
            }
        }
        assert!(held.len() < 1024, "background pool never filled");
    }
    assert!(!held.is_empty());
    held
}

fn wait_for_waiters(governor: &RuntimeGovernor, waiters: usize, min_rejections: u64) {
    let started = Instant::now();
    loop {
        let snapshot = governor.snapshot();
        if snapshot.queued_admission_waiters >= waiters
            && snapshot.retryable_admission_rejections >= min_rejections
        {
            break;
        }
        assert!(started.elapsed() < PROMPT, "admission waiters never queued");
        std::thread::yield_now();
    }
}

fn manifest(search_path: &Path) -> Vec<u8> {
    std::fs::read(search_path.join(MANIFEST)).unwrap()
}

fn assert_refused(error: HawDBError, code: &str) {
    match &error {
        HawDBError::RuntimeAdmissionRefused(refusal) => {
            assert_eq!(refusal.code, code, "{error:?}");
            assert!(refusal.retryable, "{error:?}");
        }
        other => panic!("expected a {code} refusal, got {other:?}"),
    }
}

fn assert_stopped(error: HawDBError) {
    assert!(
        matches!(error, HawDBError::RuntimeTaskStopped(_)),
        "{error:?}"
    );
}

fn has_document(handle: &EmbeddedStoreHandle, id: usize) -> bool {
    let id = format!("memory:m{id}");
    handle
        .search_projection_documents(std::slice::from_ref(&id), 1)
        .is_ok_and(|rows| rows.len() == 1)
}

type Call<'a> = dyn Fn(&SearchMaintenanceAdmission) -> crate::Result<()> + Sync + 'a;

fn delta_call(
    handle: &EmbeddedStoreHandle,
    id: usize,
) -> impl Fn(&SearchMaintenanceAdmission) -> crate::Result<()> + Sync + '_ {
    move |admission| {
        handle
            .apply_search_projection_delta_and_checkpoint_with_admission(delta(id), admission)
            .map(|_| ())
    }
}

fn catch_up_call(
    handle: &EmbeddedStoreHandle,
) -> impl Fn(&SearchMaintenanceAdmission) -> crate::Result<()> + Sync + '_ {
    move |admission| {
        handle
            .catch_up_search_projection_with_batch_hydrator_and_admission(
                64,
                64,
                8,
                admission,
                |_, _| Ok(SearchProjectionRelationalDelta::default()),
            )
            .map(|_| ())
    }
}

/// While the Background pool is held, the plain entry point is refused at
/// once and the admitted variant queues, then completes once it frees.
fn queues_behind_holder_and_completes(
    handle: &EmbeddedStoreHandle,
    search_path: &Path,
    plain: &Call<'_>,
    admitted: &Call<'_>,
) {
    let governor = governor(handle);
    let before = manifest(search_path);
    let held = hold_background(&governor);
    // The plain entry point keeps refusing at once.
    let refused = plain(&SearchMaintenanceAdmission::default()).unwrap_err();
    assert!(
        matches!(refused, HawDBError::RuntimeAdmissionRefused(ref refusal) if refusal.retryable),
        "{refused:?}"
    );
    assert_eq!(manifest(search_path), before);
    std::thread::scope(|scope| {
        let rejections_before = governor.snapshot().retryable_admission_rejections;
        let queued = scope.spawn(|| admitted(&SearchMaintenanceAdmission::new().with_wait(PROMPT)));
        wait_for_waiters(&governor, 1, rejections_before + 1);
        assert!(!queued.is_finished(), "admitted call did not queue");
        assert_eq!(manifest(search_path), before);
        drop(held);
        queued.join().unwrap().unwrap();
    });
    assert_eq!(governor.snapshot().queued_admission_waiters, 0);
}

/// With an earlier waiter queued and capacity free, the plain entry point
/// yields with `queued_ahead`; the admitted variant queues FIFO behind the
/// earlier waiter and completes after it.
fn admitted_fifo_behind_queued_waiter(
    handle: &EmbeddedStoreHandle,
    plain: &Call<'_>,
    admitted: &Call<'_>,
) {
    let governor = governor(handle);
    let earlier = governor.admission_waiter(RuntimeWorkPriority::Background);
    assert_refused(
        plain(&SearchMaintenanceAdmission::default()).unwrap_err(),
        "queued_ahead",
    );
    std::thread::scope(|scope| {
        let before = governor.snapshot();
        let queued = scope.spawn(|| admitted(&SearchMaintenanceAdmission::new().with_wait(PROMPT)));
        wait_for_waiters(&governor, 2, before.retryable_admission_rejections + 1);
        assert_eq!(governor.snapshot().admissions, before.admissions);
        assert!(
            !queued.is_finished(),
            "admitted call overtook the earlier waiter"
        );
        // FIFO: the earlier waiter is admitted first; once it leaves the
        // queue, free Background capacity may admit `queued` immediately.
        let permit = governor
            .try_admit_waiter(&earlier, RuntimeWorkRequest::background_maintenance(0))
            .unwrap();
        drop(permit);
        drop(earlier);
        queued.join().unwrap().unwrap();
    });
    assert_eq!(governor.snapshot().queued_admission_waiters, 0);
}

/// Cancellation or the deadline while queued stops the call typed, applies
/// nothing and leaves no waiter.
fn stops_while_queued(handle: &EmbeddedStoreHandle, search_path: &Path, admitted: &Call<'_>) {
    let governor = governor(handle);
    let before = manifest(search_path);
    let files_before = files(search_path);
    let held = hold_background(&governor);
    let token = RuntimeCancellationToken::new();
    std::thread::scope(|scope| {
        let rejections_before = governor.snapshot().retryable_admission_rejections;
        let queued = scope.spawn(|| {
            admitted(
                &SearchMaintenanceAdmission::new()
                    .with_wait(PROMPT)
                    .with_cancellation(token.clone()),
            )
        });
        wait_for_waiters(&governor, 1, rejections_before + 1);
        token.cancel();
        assert_stopped(queued.join().unwrap().unwrap_err());
    });
    let started = Instant::now();
    assert_stopped(
        admitted(
            &SearchMaintenanceAdmission::new()
                .with_wait(PROMPT)
                .with_deadline(Instant::now() + Duration::from_millis(200)),
        )
        .unwrap_err(),
    );
    assert!(started.elapsed() < PROMPT);
    assert_eq!(governor.snapshot().queued_admission_waiters, 0);
    assert_eq!(manifest(search_path), before);
    assert_eq!(files(search_path), files_before);
    assert!(!handle.storage_handle_poisoned().unwrap());
    drop(held);
}

#[test]
#[cfg(feature = "background-maintenance")]
fn delta_with_admission_queues_fifo_and_stops_typed() {
    let (root, handle, _) = four_segment_store("delta_with_admission");
    let search_path = root.join("search");
    let next = BOOTSTRAP_DOCUMENTS + 4;
    let plain = |_: &SearchMaintenanceAdmission| {
        handle
            .apply_search_projection_delta_and_checkpoint(delta(next))
            .map(|_| ())
    };
    stops_while_queued(&handle, &search_path, &delta_call(&handle, next));
    assert!(!has_document(&handle, next));
    queues_behind_holder_and_completes(&handle, &search_path, &plain, &delta_call(&handle, next));
    assert!(has_document(&handle, next));
    let plain = |_: &SearchMaintenanceAdmission| {
        handle
            .apply_search_projection_delta_and_checkpoint(delta(next + 1))
            .map(|_| ())
    };
    admitted_fifo_behind_queued_waiter(&handle, &plain, &delta_call(&handle, next + 1));
    assert!(has_document(&handle, next + 1));
    // The default admission is the plain behaviour.
    handle
        .apply_search_projection_delta_and_checkpoint_with_admission(
            delta(next + 2),
            &SearchMaintenanceAdmission::default(),
        )
        .unwrap();
    assert!(has_document(&handle, next + 2));
    let snapshot = handle.runtime_governor_snapshot().unwrap();
    assert_eq!(snapshot.admissions, snapshot.completions);
    drop(handle);
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
#[cfg(feature = "background-maintenance")]
fn catch_up_with_admission_queues_fifo_and_stops_typed() {
    let (root, handle, _) = four_segment_store("catch_up_with_admission");
    let search_path = root.join("search");
    let plain = |_: &SearchMaintenanceAdmission| {
        handle
            .catch_up_search_projection_with_batch_hydrator(64, 64, 8, |_, _| {
                Ok(SearchProjectionRelationalDelta::default())
            })
            .map(|_| ())
    };
    stops_while_queued(&handle, &search_path, &catch_up_call(&handle));
    queues_behind_holder_and_completes(&handle, &search_path, &plain, &catch_up_call(&handle));
    admitted_fifo_behind_queued_waiter(&handle, &plain, &catch_up_call(&handle));
    let snapshot = handle.runtime_governor_snapshot().unwrap();
    assert_eq!(snapshot.admissions, snapshot.completions);
    drop(handle);
    std::fs::remove_dir_all(root).unwrap();
}

/// #2140: a host reads the live segment counts of the attached search
/// projection from the handle, without runtime admission, so the read
/// succeeds while background maintenance holds every Background slot.
#[test]
#[cfg(feature = "background-maintenance")]
fn issue_2140_handle_reports_live_segment_counts_without_admission() {
    let root = unique_embedded_store_test_dir("issue_2140_graph_only");
    let (graph_only, _) = EmbeddedStoreHandle::open_with_options(
        EmbeddedStoreOpenOptions::graph_only(root.join("graph"), GraphMode::WritableCutover),
    )
    .unwrap();
    assert_eq!(graph_only.search_projection_segment_counts().unwrap(), None);
    drop(graph_only);
    std::fs::remove_dir_all(root).unwrap();

    let (root, handle, _) = four_segment_store("issue_2140_segment_counts");
    let governor = governor(&handle);
    let held = hold_background(&governor);
    // Compaction needs a Background permit and is refused while they are held.
    let refused = handle
        .compact_search_projection_segments_with_context(
            pairwise(),
            Default::default(),
            Default::default(),
        )
        .unwrap_err();
    assert!(
        matches!(refused, HawDBError::RuntimeAdmissionRefused(_)),
        "{refused:?}"
    );
    let started = Instant::now();
    let counts = handle.search_projection_segment_counts().unwrap().unwrap();
    assert!(started.elapsed() < PROMPT);
    assert_eq!(counts.segment_count(), 4);
    assert_eq!(
        counts.segments_by_level().iter().collect::<Vec<_>>(),
        vec![(&0, &4)]
    );
    assert_eq!(counts.document_count(), BOOTSTRAP_DOCUMENTS + 3);
    assert!(counts.total_bytes() > 0);
    drop(held);

    let report = handle
        .compact_search_projection_segments_with_context(
            pairwise(),
            Default::default(),
            Default::default(),
        )
        .unwrap();
    assert!(report.compaction().is_some());
    let after = handle.search_projection_segment_counts().unwrap().unwrap();
    assert!(after.generation() > counts.generation());
    assert_eq!(after.segment_count(), 3);
    assert_eq!(
        after.segments_by_level().iter().collect::<Vec<_>>(),
        vec![(&0, &2), (&1, &1)]
    );
    assert_eq!(after.document_count(), counts.document_count());
    drop(handle);
    std::fs::remove_dir_all(root).unwrap();
}

/// Fills the Foreground task pool with non-blocking requests, so the global
/// blocking-task slots (shared by both pools and sized from the host's CPU
/// count) stay free: the next Foreground request is refused for the pool
/// itself, whatever the machine.
fn hold_foreground(governor: &RuntimeGovernor) -> Vec<RuntimePermit> {
    let mut held = Vec::new();
    loop {
        match governor.try_admit(
            RuntimeWorkRequest::foreground_query(0, 0)
                .with_blocking(false)
                .with_cpu_slots(0),
        ) {
            Ok(permit) => held.push(permit),
            Err(error) => {
                assert!(error.is_retryable(), "{error:?}");
                break;
            }
        }
        assert!(held.len() < 1024, "foreground pool never filled");
    }
    assert!(!held.is_empty());
    held
}

/// The code a Foreground publication admission is refused with.
fn refusal_code(error: HawDBError) -> &'static str {
    match error {
        HawDBError::RuntimeAdmissionRefused(refusal) => {
            assert!(refusal.retryable, "{refusal:?}");
            refusal.code
        }
        other => panic!("not an admission refusal: {other:?}"),
    }
}

/// `SearchMaintenanceAdmission::foreground()` admits the publication in the
/// Foreground pool (a user write waits on it); the default stays Background
/// (nothing else changes, #2388 follow-up).
#[test]
#[cfg(feature = "background-maintenance")]
fn foreground_admission_uses_the_foreground_pool() {
    let (_root, handle, _) = four_segment_store("delta_foreground_pool");
    let governor = governor(&handle);
    let next = BOOTSTRAP_DOCUMENTS + 4;
    let call = delta_call(&handle, next);

    // A full Background pool refuses the default admission and does not
    // touch the Foreground option.
    let held_background = hold_background(&governor);
    let refused = call(&SearchMaintenanceAdmission::default()).unwrap_err();
    assert!(
        matches!(refused, HawDBError::RuntimeAdmissionRefused(ref refusal) if refusal.retryable),
        "{refused:?}"
    );
    assert!(!has_document(&handle, next));
    call(&SearchMaintenanceAdmission::new().foreground()).unwrap();
    assert!(has_document(&handle, next));
    drop(held_background);

    // A full Foreground pool refuses the Foreground option and leaves the
    // default Background admission untouched.
    let held_foreground = hold_foreground(&governor);
    let call = delta_call(&handle, next + 1);
    let refused = call(&SearchMaintenanceAdmission::new().foreground()).unwrap_err();
    assert_eq!(refusal_code(refused), "foreground_task_saturated");
    // (Reading a document is a Foreground request itself, so check after
    // the pool is released.)
    call(&SearchMaintenanceAdmission::default()).unwrap();
    drop(held_foreground);
    assert!(has_document(&handle, next + 1));

    // A Foreground admission queues FIFO in the Foreground pool.
    let held_foreground = hold_foreground(&governor);
    let call = delta_call(&handle, next + 2);
    std::thread::scope(|scope| {
        let rejections_before = governor.snapshot().retryable_admission_rejections;
        let queued = scope.spawn(|| {
            call(
                &SearchMaintenanceAdmission::new()
                    .foreground()
                    .with_wait(PROMPT),
            )
        });
        wait_for_waiters(&governor, 1, rejections_before + 1);
        assert!(!queued.is_finished(), "foreground call did not queue");
        drop(held_foreground);
        queued.join().unwrap().unwrap();
    });
    assert!(has_document(&handle, next + 2));
    assert_eq!(governor.snapshot().queued_admission_waiters, 0);
}

/// The blocking-task slots are one hard cap shared by both pools (bounded
/// threads on an edge host): once they are used up, a Foreground publication
/// is refused with `blocking_task_saturated` (retryable), and so is the
/// default Background one. Nothing here depends on the host's CPU count.
#[test]
#[cfg(feature = "background-maintenance")]
fn exhausted_blocking_slots_refuse_both_pools_retryably() {
    let (_root, handle, _) = four_segment_store("delta_blocking_slots");
    let governor = governor(&handle);
    let next = BOOTSTRAP_DOCUMENTS + 4;
    let call = delta_call(&handle, next);

    // Use the blocking slots up with blocking requests of both priorities
    // until a Foreground one is refused by the shared cap itself.
    let mut held = Vec::new();
    let last = loop {
        let background =
            governor.try_admit(RuntimeWorkRequest::background_maintenance(0).with_blocking(true));
        if let Ok(permit) = background {
            held.push(permit);
        }
        match governor.try_admit(RuntimeWorkRequest::foreground_query(0, 0).with_blocking(true)) {
            Ok(permit) => held.push(permit),
            Err(error) => break error,
        }
        assert!(held.len() < 2048, "blocking slots never filled");
    };
    assert!(
        last.to_string().contains("blocking_task_saturated"),
        "the shared blocking cap did not refuse first: {last:?}"
    );

    let refused = call(&SearchMaintenanceAdmission::new().foreground()).unwrap_err();
    assert_eq!(refusal_code(refused), "blocking_task_saturated");
    let refused = call(&SearchMaintenanceAdmission::default()).unwrap_err();
    refusal_code(refused);
    drop(held);
    assert!(!has_document(&handle, next));
    call(&SearchMaintenanceAdmission::new().foreground()).unwrap();
    assert!(has_document(&handle, next));
}

/// Critical memory pressure refuses Background maintenance, and selecting the
/// Foreground pool must not let a publication (it reserves the search working
/// memory) through: it is refused the same retryable way, and goes through
/// again once the pressure is gone.
#[test]
#[cfg(feature = "background-maintenance")]
fn critical_memory_pressure_refuses_foreground_maintenance_retryably() {
    use crate::{RuntimeMemorySnapshot, RuntimeResourceBudget, RuntimeResourceSnapshot};
    let (_root, handle, _) = four_segment_store("delta_critical_pressure");
    let governor = governor(&handle);
    let normal = governor.snapshot().resources;
    let next = BOOTSTRAP_DOCUMENTS + 4;
    let call = delta_call(&handle, next);

    let limit = 8 * 1024 * 1024 * 1024;
    governor.pin_resources();
    governor.update_resources(RuntimeResourceSnapshot::from_parts(
        RuntimeResourceBudget::from_limits(std::num::NonZeroUsize::new(4).unwrap(), None, None),
        RuntimeMemorySnapshot::from_limits(
            Some(16 * 1024 * 1024 * 1024),
            Some(12 * 1024 * 1024 * 1024),
            Some(limit),
            Some(limit / 2),
            Some(limit),
        ),
    ));
    assert_eq!(
        governor.snapshot().resources.memory.pressure,
        crate::RuntimeMemoryPressure::Critical
    );
    let refused = call(&SearchMaintenanceAdmission::new().foreground()).unwrap_err();
    assert_eq!(refusal_code(refused), "memory_pressure");
    let refused = call(&SearchMaintenanceAdmission::default()).unwrap_err();
    assert_eq!(refusal_code(refused), "memory_pressure");
    assert!(!has_document(&handle, next));

    governor.update_resources(normal);
    call(&SearchMaintenanceAdmission::new().foreground()).unwrap();
    assert!(has_document(&handle, next));
}

/// A Foreground catch-up holds one slot, the write lock and the working
/// memory for all its batches, so asking for more than the cap is refused in
/// code before anything is admitted; Background keeps the caller's limit.
#[test]
#[cfg(feature = "background-maintenance")]
fn foreground_catch_up_batches_are_capped_in_code() {
    let (_root, handle, _) = four_segment_store("catch_up_foreground_cap");
    let cap = SearchMaintenanceAdmission::MAX_FOREGROUND_CATCH_UP_BATCHES;
    let catch_up = |admission: &SearchMaintenanceAdmission, batches: usize| {
        handle.catch_up_search_projection_with_batch_hydrator_and_admission(
            64,
            64,
            batches,
            admission,
            |_, _| Ok(SearchProjectionRelationalDelta::default()),
        )
    };
    let before = handle.runtime_governor_snapshot().unwrap().admissions;
    let refused = catch_up(&SearchMaintenanceAdmission::new().foreground(), cap + 1).unwrap_err();
    assert!(matches!(refused, HawDBError::Semantic(_)), "{refused:?}");
    assert_eq!(
        handle.runtime_governor_snapshot().unwrap().admissions,
        before,
        "the refusal came after admission"
    );
    catch_up(&SearchMaintenanceAdmission::new().foreground(), cap).unwrap();
    catch_up(&SearchMaintenanceAdmission::default(), 1000).unwrap();
}

/// A Foreground call that queued while the pressure was normal is refused if
/// the pressure turned Critical before it was admitted, and its permit is
/// returned.
#[test]
#[cfg(feature = "background-maintenance")]
fn pressure_turning_critical_while_queued_refuses_and_returns_the_permit() {
    let (_root, handle, _) = four_segment_store("delta_pressure_while_queued");
    let governor = governor(&handle);
    governor.pin_resources();
    let normal = governor.snapshot().resources;
    let next = BOOTSTRAP_DOCUMENTS + 4;
    let call = delta_call(&handle, next);
    let held_foreground = hold_foreground(&governor);
    let mut critical = normal;
    critical.memory.pressure = crate::RuntimeMemoryPressure::Critical;
    std::thread::scope(|scope| {
        let rejections_before = governor.snapshot().retryable_admission_rejections;
        let queued = scope.spawn(|| {
            call(
                &SearchMaintenanceAdmission::new()
                    .foreground()
                    .with_wait(PROMPT),
            )
        });
        wait_for_waiters(&governor, 1, rejections_before + 1);
        // The pressure turns Critical while the call is queued; the holders
        // then leave and the call is admitted into the Critical pressure.
        governor.update_resources(critical);
        drop(held_foreground);
        let refused = queued.join().unwrap().unwrap_err();
        assert_eq!(refusal_code(refused), "memory_pressure");
    });
    assert!(!has_document(&handle, next));
    let after = governor.snapshot();
    assert_eq!(after.queued_admission_waiters, 0);
    assert_eq!(
        after.active_foreground_tasks, 0,
        "the refused call kept its permit"
    );
    governor.update_resources(normal);
    call(&SearchMaintenanceAdmission::new().foreground()).unwrap();
    assert!(has_document(&handle, next));
}

/// Admitting the maintenance floor up front in one shot keeps post-admission
/// build/read/stage retained allocations from failing with `memory_saturated`
/// when a concurrent reader or reservation saturates the dynamic budget.
#[test]
#[cfg(feature = "background-maintenance")]
fn post_admission_allocations_use_upfront_floor_when_budget_is_full() {
    use crate::{RuntimeMemorySnapshot, RuntimeResourceBudget, RuntimeResourceSnapshot};
    let (root, handle, _) = four_segment_store("delta_upfront_floor_budget_full");
    let governor = governor(&handle);
    governor.pin_resources();
    governor.update_resources(RuntimeResourceSnapshot::from_parts(
        RuntimeResourceBudget::from_limits(std::num::NonZeroUsize::new(4).unwrap(), None, None),
        RuntimeMemorySnapshot::from_limits(
            Some(160 * 1024 * 1024),
            Some(120 * 1024 * 1024),
            None,
            None,
            None,
        ),
    ));
    let limits = governor.snapshot().limits;
    let floor_room = limits.memory_capacity_bytes / 2;
    let held_bytes = limits.memory_budget_bytes - floor_room;
    let held = governor
        .try_admit(
            RuntimeWorkRequest::foreground_query(0, held_bytes)
                .with_blocking(false)
                .with_cpu_slots(0),
        )
        .unwrap();
    assert_eq!(governor.snapshot().admitted_memory_bytes, held_bytes);

    let next = BOOTSTRAP_DOCUMENTS + 4;
    handle
        .apply_search_projection_delta_and_checkpoint_with_admission(
            delta(next),
            &SearchMaintenanceAdmission::default(),
        )
        .unwrap();
    assert!(has_document(&handle, next));
    assert_eq!(governor.snapshot().admitted_memory_bytes, held_bytes);

    let report = handle
        .compact_search_projection_segments_with_context(
            pairwise(),
            Default::default(),
            Default::default(),
        )
        .unwrap();
    assert!(report.compaction().is_some());
    assert_eq!(governor.snapshot().admitted_memory_bytes, held_bytes);

    handle
        .catch_up_search_projection_with_batch_hydrator_and_admission(
            64,
            64,
            8,
            &SearchMaintenanceAdmission::default(),
            |_, _| Ok(SearchProjectionRelationalDelta::default()),
        )
        .unwrap();
    assert_eq!(governor.snapshot().admitted_memory_bytes, held_bytes);

    drop(held);
    assert_eq!(governor.snapshot().admitted_memory_bytes, 0);
    drop(handle);
    std::fs::remove_dir_all(root).unwrap();
}

/// Under continuous Foreground read load on a contended single-CPU governor,
/// a Background maintenance delta with a wait window still ages (~100 ms) and
/// completes without starving readers or failing admission.
#[test]
#[cfg(feature = "background-maintenance")]
fn background_delta_with_wait_ages_under_continuous_foreground_reads() {
    use crate::{
        EmbeddedReadSnapshotBudget, RuntimeMemorySnapshot, RuntimeResourceBudget,
        RuntimeResourceSnapshot, RuntimeTaskContext,
    };
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
    let (root, handle, _) = four_segment_store("background_delta_ages_under_reads");
    let governor = governor(&handle);
    governor.pin_resources();
    governor.update_resources(RuntimeResourceSnapshot::from_parts(
        RuntimeResourceBudget::from_limits(std::num::NonZeroUsize::MIN, None, None),
        RuntimeMemorySnapshot::from_limits(
            Some(16 * 1024 * 1024 * 1024),
            Some(12 * 1024 * 1024 * 1024),
            None,
            None,
            None,
        ),
    ));

    let stop = AtomicBool::new(false);
    let completed_reads = AtomicUsize::new(0);
    let next = BOOTSTRAP_DOCUMENTS + 4;
    let delta_elapsed = std::thread::scope(|scope| {
        let reader = scope.spawn(|| {
            let mut reads = 0usize;
            let budget = EmbeddedReadSnapshotBudget {
                max_rows: 1024,
                max_payload_bytes: 64 * 1024 * 1024,
            };
            while !stop.load(Ordering::Acquire) {
                let task = RuntimeTaskContext::default().with_admission_wait(PROMPT);
                let hits = handle
                    .with_bounded_read_snapshot_context(budget, &task, |snap| {
                        std::thread::sleep(Duration::from_millis(25));
                        let out = snap
                            .search_candidates_with_report(&SearchCandidateRequest::text(
                                "shared", 5,
                            ))?
                            .into_bounded();
                        Ok(out.result.hits.len())
                    })
                    .unwrap();
                assert!(hits > 0);
                reads += 1;
                completed_reads.store(reads, Ordering::Release);
            }
        });
        while completed_reads.load(Ordering::Acquire) < 2 {
            std::thread::yield_now();
        }
        let started = Instant::now();
        handle
            .apply_search_projection_delta_and_checkpoint_with_admission(
                delta(next),
                &SearchMaintenanceAdmission::new().with_wait(PROMPT),
            )
            .unwrap();
        let elapsed = started.elapsed();
        stop.store(true, Ordering::Release);
        reader.join().unwrap();
        elapsed
    });

    assert!(completed_reads.load(Ordering::Acquire) >= 2);
    assert!(delta_elapsed < PROMPT, "delta took {delta_elapsed:?}");
    assert!(has_document(&handle, next));
    drop(handle);
    std::fs::remove_dir_all(root).unwrap();
}

/// While another thread holds the store write lock, an admitted Background
/// search-maintenance caller releases its slot after
/// `MAINTENANCE_STORE_LOCK_WAIT` instead of holding the slot indefinitely:
/// immediate callers return retryable `BranchBusy`, and queued callers let a
/// queued `automatic_checkpoint` waiter take the slot before re-entering and
/// completing once the lock is released (#2145).
#[test]
#[cfg(feature = "background-maintenance")]
fn delta_releases_background_slot_while_store_lock_is_held_so_queued_waiter_acquires() {
    let (root, handle, _) = four_segment_store("delta_releases_slot_on_lock_wait");
    let governor = governor(&handle);
    let next = BOOTSTRAP_DOCUMENTS + 4;
    // Leave exactly one Background task slot free (mimicking <8 effective CPUs).
    let mut held = hold_background(&governor);
    held.pop().expect("at least one background slot");
    assert!(governor.active_background_tasks().len() <= 1024);

    // 1. Immediate (`Refuse`) caller drops the slot and returns retryable
    //    `BranchBusy` while another caller holds the exclusive database lease.
    {
        let store_lock = handle.concurrent.exclusive_database_lease().unwrap();
        let (err, elapsed) = std::thread::scope(|scope| {
            scope
                .spawn(|| {
                    let started = Instant::now();
                    let err = handle
                        .apply_search_projection_delta_and_checkpoint(delta(next))
                        .unwrap_err();
                    (err, started.elapsed())
                })
                .join()
                .unwrap()
        });
        assert!(
            matches!(
                err,
                HawDBError::BranchBusy {
                    resource: "embedded store write lock",
                    waited: Some(_),
                    ..
                }
            ),
            "expected retryable BranchBusy, got {err:?}"
        );
        assert!(err.is_retryable(), "{err:?}");
        assert!(elapsed < PROMPT, "immediate call waited {elapsed:?}");
        assert!(
            !governor
                .active_background_tasks()
                .iter()
                .any(|task| task.label == "search_delta"),
            "search_delta slot remained held after timeout: {:?}",
            governor.active_background_tasks()
        );
        drop(store_lock);
    }

    // 1b. `write_with_task_and_deadline` also times out cleanly when `inner`
    //     write lock is held directly.
    {
        let _inner_lock = handle.inner.write().unwrap();
        let timed_out = std::thread::scope(|scope| {
            scope
                .spawn(|| {
                    let task = hawdb_core::RuntimeTaskContext::default();
                    let deadline = Instant::now() + Duration::from_millis(50);
                    handle
                        .inner
                        .write_with_task_and_deadline(&task, deadline)
                        .unwrap()
                        .is_none()
                })
                .join()
                .unwrap()
        });
        assert!(timed_out, "write_with_task_and_deadline did not time out");
    }

    // 2. Queued caller releases the slot on lock-wait timeout so a queued
    //    `automatic_checkpoint` waiter acquires it while the lease stays held.
    let store_lock = handle.concurrent.exclusive_database_lease().unwrap();
    let (delta_done_tx, delta_done_rx) = std::sync::mpsc::channel();
    let (owner_got_slot_tx, owner_got_slot_rx) = std::sync::mpsc::channel();
    std::thread::scope(|scope| {
        let delta_thread = scope.spawn(|| {
            let result = handle.apply_search_projection_delta_and_checkpoint_with_admission(
                delta(next),
                &SearchMaintenanceAdmission::new().with_wait(PROMPT),
            );
            delta_done_tx.send(result).unwrap();
        });
        // Wait until the delta thread enters the Background pool once.
        let wait_started = Instant::now();
        while !governor
            .active_background_tasks()
            .iter()
            .any(|task| task.label == "search_delta")
        {
            assert!(
                wait_started.elapsed() < PROMPT,
                "search_delta never acquired the background slot"
            );
            std::thread::yield_now();
        }
        // Now queue an `automatic_checkpoint` waiter on the same single slot.
        let owner_gov = governor.clone();
        let owner_thread = scope.spawn(move || {
            let task = hawdb_core::RuntimeTaskContext::new(
                RuntimeCancellationToken::new(),
                Some(Instant::now() + PROMPT),
            );
            let permit = owner_gov
                .admit_waiting(
                    RuntimeWorkRequest::background_maintenance(0)
                        .with_blocking(false)
                        .with_cpu_slots(0)
                        .with_label("automatic_checkpoint"),
                    &task,
                    Some(Instant::now() + PROMPT),
                )
                .expect("queued checkpoint owner must acquire the released slot");
            owner_got_slot_tx.send(()).unwrap();
            drop(permit);
        });
        owner_got_slot_rx
            .recv_timeout(PROMPT)
            .expect("checkpoint owner remained starved while store lock was held");
        owner_thread.join().unwrap();
        assert!(
            delta_done_rx.try_recv().is_err(),
            "queued delta should not have returned while store lock is held"
        );
        // Release the store write lock; the queued delta must re-admit and succeed.
        drop(store_lock);
        delta_done_rx
            .recv_timeout(PROMPT)
            .expect("queued delta did not finish after store lock release")
            .unwrap();
        delta_thread.join().unwrap();
    });
    assert!(has_document(&handle, next));
    drop(held);
    drop(handle);
    std::fs::remove_dir_all(root).unwrap();
}

/// Two-step admission (#2148): a host admits while another Background holder
/// occupies the slot (never holding its own lock while queued), then acquires
/// its lock and applies the delta on a cloned handle under the held permit
/// (labelled `search_delta`).
#[test]
#[cfg(feature = "background-maintenance")]
fn two_step_admit_then_host_lock_then_apply_never_holds_host_lock_while_queued() {
    let (root, handle, _) = four_segment_store("two_step_admit_host_lock");
    let governor = governor(&handle);
    let next = BOOTSTRAP_DOCUMENTS + 4;
    let payload = delta(next);
    let payload_bytes = crate::search_projection_delta_bytes(&payload);
    let host_lock = std::sync::Mutex::new(());
    let held = hold_background(&governor);
    let rejections_before = governor.snapshot().retryable_admission_rejections;

    std::thread::scope(|scope| {
        let waiter = scope.spawn(|| {
            let permit = handle
                .admit_search_projection_maintenance(
                    payload_bytes,
                    &SearchMaintenanceAdmission::new().with_wait(PROMPT),
                )
                .unwrap();
            assert_eq!(permit.admitted_input_bytes(), payload_bytes);
            assert_eq!(
                permit.priority(),
                crate::SearchMaintenancePriority::Background
            );
            assert!(governor
                .active_background_tasks()
                .iter()
                .any(|task| task.label == "search_delta"));
            // Host lock is only acquired after admission succeeds.
            let _host_guard = host_lock.lock().unwrap();
            handle
                .clone()
                .apply_search_projection_delta_and_checkpoint_with_permit(payload, permit)
                .unwrap()
        });
        wait_for_waiters(&governor, 1, rejections_before);
        // While the waiter is queued in the governor, the host lock is free.
        let probe = host_lock
            .try_lock()
            .expect("host lock must not be held while queued");
        drop(probe);
        drop(held);
        waiter.join().unwrap();
    });

    assert!(has_document(&handle, next));
    assert!(!governor
        .active_background_tasks()
        .iter()
        .any(|task| task.label == "search_delta"));
    drop(handle);
    std::fs::remove_dir_all(root).unwrap();
}

/// Dropping an unused `SearchMaintenancePermit` frees its Background slot (#2148).
#[test]
#[cfg(feature = "background-maintenance")]
fn two_step_dropped_permit_frees_background_slot() {
    let (root, handle, _) = four_segment_store("two_step_drop_frees_slot");
    let governor = governor(&handle);
    let mut held = hold_background(&governor);
    held.pop().expect("at least one background slot");

    let permit = handle
        .admit_search_projection_maintenance(1024, &SearchMaintenanceAdmission::default())
        .unwrap();
    let refused = handle
        .admit_search_projection_maintenance(1024, &SearchMaintenanceAdmission::default())
        .unwrap_err();
    assert!(refused.is_retryable(), "{refused:?}");

    drop(permit);
    let next_permit = handle
        .admit_search_projection_maintenance(1024, &SearchMaintenanceAdmission::default())
        .unwrap();
    drop(next_permit);
    drop(held);
    drop(handle);
    std::fs::remove_dir_all(root).unwrap();
}

/// `_with_permit` refuses over-budget deltas and foreign-handle permits without
/// applying anything, and releases the permit slot on refusal (#2148).
#[test]
#[cfg(feature = "background-maintenance")]
fn two_step_refuses_over_budget_delta_and_foreign_handle_permit() {
    let (root, handle, _) = four_segment_store("two_step_refusals");
    let (other_root, other_handle, _) = four_segment_store("two_step_refusals_other");
    let governor = governor(&handle);
    let other_governor = governor_of(&other_handle);
    let next = BOOTSTRAP_DOCUMENTS + 4;
    let payload = delta(next);
    let payload_bytes = crate::search_projection_delta_bytes(&payload);
    assert!(payload_bytes > 0);

    // 1. Over-budget delta is refused with non-retryable ResourceBudgetExceeded.
    let small_permit = handle
        .admit_search_projection_maintenance(
            payload_bytes - 1,
            &SearchMaintenanceAdmission::default(),
        )
        .unwrap();
    let error = handle
        .apply_search_projection_delta_and_checkpoint_with_permit(delta(next), small_permit)
        .unwrap_err();
    match error {
        HawDBError::ResourceBudgetExceeded(ref budget) => {
            assert!(!budget.retryable, "{budget:?}");
            assert_eq!(budget.requested, payload_bytes as u64);
            assert_eq!(budget.budget, (payload_bytes - 1) as u64);
        }
        other => panic!("expected ResourceBudgetExceeded, got {other:?}"),
    }
    assert!(!has_document(&handle, next));
    assert!(!governor
        .active_background_tasks()
        .iter()
        .any(|task| task.label == "search_delta"));

    // 2. Foreign-handle permit is refused with Semantic and releases its slot.
    let foreign_permit = other_handle
        .admit_search_projection_maintenance(payload_bytes, &SearchMaintenanceAdmission::default())
        .unwrap();
    let error = handle
        .apply_search_projection_delta_and_checkpoint_with_permit(delta(next), foreign_permit)
        .unwrap_err();
    assert!(matches!(error, HawDBError::Semantic(_)), "{error:?}");
    assert!(!has_document(&handle, next));
    assert!(!other_governor
        .active_background_tasks()
        .iter()
        .any(|task| task.label == "search_delta"));

    drop(other_handle);
    drop(handle);
    std::fs::remove_dir_all(other_root).unwrap();
    std::fs::remove_dir_all(root).unwrap();
}

fn governor_of(handle: &EmbeddedStoreHandle) -> RuntimeGovernor {
    governor(handle)
}

/// Two-step catch-up keeps the `"search_catch_up"` label, rejects mismatched
/// permits and over-budget limits, and succeeds with a matching permit (#2148).
#[test]
#[cfg(feature = "background-maintenance")]
fn two_step_catch_up_checks_label_and_budget() {
    let (root, handle, _) = four_segment_store("two_step_catch_up");
    let governor = governor(&handle);
    let next = BOOTSTRAP_DOCUMENTS + 4;
    let payload_bytes = crate::search_projection_delta_bytes(&delta(next));

    // A catch-up permit carries `search_catch_up` and cannot apply a delta.
    let catch_up_permit = handle
        .admit_search_projection_catch_up(64, 64, 2, &SearchMaintenanceAdmission::default())
        .unwrap();
    assert!(governor
        .active_background_tasks()
        .iter()
        .any(|task| task.label == "search_catch_up"));
    let wrong_op = handle
        .apply_search_projection_delta_and_checkpoint_with_permit(delta(next), catch_up_permit)
        .unwrap_err();
    assert!(matches!(wrong_op, HawDBError::Semantic(_)), "{wrong_op:?}");

    // A delta permit cannot drive catch-up.
    let delta_permit = handle
        .admit_search_projection_maintenance(payload_bytes, &SearchMaintenanceAdmission::default())
        .unwrap();
    let wrong_op = handle
        .catch_up_search_projection_with_batch_hydrator_and_permit(
            64,
            64,
            2,
            delta_permit,
            |_, _| Ok(SearchProjectionRelationalDelta::default()),
        )
        .unwrap_err();
    assert!(matches!(wrong_op, HawDBError::Semantic(_)), "{wrong_op:?}");

    // Catch-up rejects limits exceeding the admitted budget.
    let small_catch_up = handle
        .admit_search_projection_catch_up(64, 64, 2, &SearchMaintenanceAdmission::default())
        .unwrap();
    let over_budget = handle
        .catch_up_search_projection_with_batch_hydrator_and_permit(
            64,
            64,
            4,
            small_catch_up,
            |_, _| Ok(SearchProjectionRelationalDelta::default()),
        )
        .unwrap_err();
    assert!(
        matches!(over_budget, HawDBError::ResourceBudgetExceeded(ref b) if !b.retryable),
        "{over_budget:?}"
    );

    // Matching catch-up permit succeeds and releases the slot.
    let catch_up_permit = handle
        .admit_search_projection_catch_up(64, 64, 2, &SearchMaintenanceAdmission::default())
        .unwrap();
    handle
        .catch_up_search_projection_with_batch_hydrator_and_permit(
            64,
            64,
            2,
            catch_up_permit,
            |_, _| Ok(SearchProjectionRelationalDelta::default()),
        )
        .unwrap();
    assert!(!governor
        .active_background_tasks()
        .iter()
        .any(|task| task.label == "search_catch_up"));

    drop(handle);
    std::fs::remove_dir_all(root).unwrap();
}
