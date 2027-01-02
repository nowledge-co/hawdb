// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

//! An idle governor admits one Foreground request above the dynamic memory
//! budget, up to capacity, so a quiet store makes progress on a busy host
//! (#2003).

use super::*;
use crate::{RuntimeMemorySnapshot, RuntimeResourceBudget};
use hawdb_core::RuntimeMemoryError;

const MIB: u64 = 1024 * 1024;
const GIB: u64 = 1024 * MIB;

/// The typed read reservation with defaults and Nowledge Mem's result limit:
/// 256 MiB working memory plus a 64 MiB result ceiling.
const TYPED_READ: RuntimeWorkRequest =
    RuntimeWorkRequest::foreground_query(256 * MIB, 64 * MIB).with_io_slots(1);

fn resources(available: u64) -> RuntimeResourceSnapshot {
    RuntimeResourceSnapshot::from_parts(
        RuntimeResourceBudget::from_limits(NonZeroUsize::new(4).unwrap(), None, None),
        RuntimeMemorySnapshot::from_limits(Some(8 * GIB), Some(available), None, None, None),
    )
}

/// A pinned 8 GiB host with `available` free: capacity is 2 GiB and the
/// dynamic budget is a quarter of `available` while nothing is admitted.
fn governor(available: u64) -> RuntimeGovernor {
    let governor = RuntimeGovernor::new(
        RuntimeGovernorConfig {
            result_budget_bytes: 64 * MIB,
            ..RuntimeGovernorConfig::shared_host()
        },
        resources(available),
        IoConcurrencyBudget::new(4, 1),
    );
    governor.pin_resources();
    governor
}

fn assert_retryable_memory_saturated(error: RuntimeAdmissionError) {
    assert_eq!(error.code, RuntimeAdmissionCode::MemorySaturated, "{error}");
    assert!(error.is_retryable(), "{error}");
}

#[test]
fn idle_governor_admits_one_foreground_request_above_the_dynamic_budget() {
    let governor = governor(GIB);
    let limits = governor.snapshot().limits;
    assert_eq!(limits.memory_capacity_bytes, 2 * GIB);
    assert_eq!(limits.memory_budget_bytes, 256 * MIB);

    let first = governor.try_admit(TYPED_READ).unwrap();
    let snapshot = governor.snapshot();
    assert_eq!(snapshot.admitted_memory_bytes, 320 * MIB);
    assert_eq!(snapshot.active_foreground_tasks, 1);
    // The floor permit is honestly reported above the dynamic budget.
    assert!(snapshot.overcommitted);

    // A second concurrent request, however small, sees the exhausted budget.
    assert_retryable_memory_saturated(
        governor
            .try_admit(RuntimeWorkRequest::foreground_query(MIB, 0))
            .unwrap_err(),
    );
    assert_retryable_memory_saturated(governor.try_admit(TYPED_READ).unwrap_err());

    drop(first);
    let snapshot = governor.snapshot();
    assert_eq!(snapshot.admitted_memory_bytes, 0);
    assert_eq!(snapshot.active_foreground_tasks, 0);
    // Once idle again the floor admits the next request.
    drop(governor.try_admit(TYPED_READ).unwrap());
}

#[test]
fn progress_floor_requires_no_active_permit() {
    let governor = governor(GIB);
    // Any active permit, even one reserving no memory, disables the floor.
    let foreground = governor
        .try_admit(RuntimeWorkRequest::foreground_query(0, 0).with_blocking(false))
        .unwrap();
    assert_retryable_memory_saturated(governor.try_admit(TYPED_READ).unwrap_err());
    drop(foreground);

    let background = governor
        .try_admit(RuntimeWorkRequest::background_maintenance(0))
        .unwrap();
    assert_retryable_memory_saturated(governor.try_admit(TYPED_READ).unwrap_err());
    drop(background);

    drop(governor.try_admit(TYPED_READ).unwrap());
}

#[test]
fn idle_governor_admits_one_background_request_above_the_dynamic_budget() {
    // 1 GiB available: dynamic budget 256 MiB, below a 320 MiB request (#2388).
    let governor = governor(GIB);
    let background = RuntimeWorkRequest::background_maintenance(320 * MIB);
    let permit = governor.try_admit(background).unwrap();
    let snapshot = governor.snapshot();
    assert_eq!(snapshot.admitted_memory_bytes, 320 * MIB);
    assert_eq!(snapshot.active_background_tasks, 1);
    // Anything else is held to the (now exhausted) dynamic budget and refused
    // retryably, whatever its priority.
    assert!(governor.try_admit(background).unwrap_err().is_retryable());
    assert_retryable_memory_saturated(governor.try_admit(TYPED_READ).unwrap_err());
    drop(permit);
    assert_eq!(governor.snapshot().admitted_memory_bytes, 0);
    // Once idle again the floor admits the next request.
    drop(governor.try_admit(background).unwrap());
    // A Foreground request lowered into the Background pool is Background.
    let lowered = RuntimeWorkRequest {
        priority: RuntimeWorkPriority::Background,
        ..TYPED_READ
    };
    drop(governor.try_admit(lowered).unwrap());
    // Background work within the dynamic budget is admitted as before.
    drop(
        governor
            .try_admit(RuntimeWorkRequest::background_maintenance(128 * MIB))
            .unwrap(),
    );
    assert_eq!(governor.snapshot().admitted_memory_bytes, 0);
}

#[test]
fn background_floor_does_not_take_memory_from_a_foreground_request() {
    let governor = governor(GIB);
    let foreground = governor.try_admit(TYPED_READ).unwrap();
    assert_retryable_memory_saturated(
        governor
            .try_admit(RuntimeWorkRequest::background_maintenance(320 * MIB))
            .unwrap_err(),
    );
    drop(foreground);
    drop(
        governor
            .try_admit(RuntimeWorkRequest::background_maintenance(320 * MIB))
            .unwrap(),
    );
}

#[test]
fn background_floor_never_exceeds_capacity_or_sensed_availability() {
    let governor = governor(GIB);
    // Capacity is 2 GiB: a request above it stays refused non-retryably.
    let over = governor
        .try_admit(RuntimeWorkRequest::background_maintenance(3 * GIB))
        .unwrap_err();
    assert_eq!(over.code, RuntimeAdmissionCode::MemorySaturated);
    assert!(!over.is_retryable(), "{over}");
    // Sensed availability of 64 MiB does not cover 320 MiB: the floor stays closed.
    let tight = self::governor(64 * MIB);
    let refused = tight
        .try_admit(RuntimeWorkRequest::background_maintenance(320 * MIB))
        .unwrap_err();
    assert!(refused.is_retryable(), "{refused}");
    assert_eq!(tight.snapshot().admitted_memory_bytes, 0);
}

#[test]
fn progress_floor_keeps_the_capacity_refusal_non_retryable() {
    // 4 GiB free: a 1 GiB dynamic budget below the 2 GiB capacity.
    let governor = governor(4 * GIB);
    let error = governor
        .try_admit(RuntimeWorkRequest::foreground_query(2 * GIB, 1))
        .unwrap_err();
    assert_eq!(error.code, RuntimeAdmissionCode::MemorySaturated);
    assert!(!error.is_retryable());
    assert_eq!(error.available, 2 * GIB);
    // Exactly capacity is admitted by the floor.
    drop(
        governor
            .try_admit(RuntimeWorkRequest::foreground_query(
                2 * GIB - 64 * MIB,
                64 * MIB,
            ))
            .unwrap(),
    );
}

#[test]
fn progress_floor_counts_retained_memory_against_capacity() {
    // Retain 1.5 GiB while the host has room, then lose availability.
    let governor = governor(8 * GIB);
    let retained = governor
        .try_admit(RuntimeWorkRequest::foreground_query(1536 * MIB, 0))
        .unwrap()
        .into_retained_memory()
        .unwrap();
    assert!(governor.update_resources(resources(GIB)));
    let snapshot = governor.snapshot();
    assert_eq!(snapshot.active_foreground_tasks, 0);
    assert_eq!(snapshot.admitted_memory_bytes, 1536 * MIB);

    // 1.5 GiB + 640 MiB exceeds the 2 GiB capacity: still a transient refusal.
    assert_retryable_memory_saturated(
        governor
            .try_admit(RuntimeWorkRequest::foreground_query(576 * MIB, 64 * MIB))
            .unwrap_err(),
    );
    // 1.5 GiB + 320 MiB fits the capacity, and nothing else runs.
    drop(governor.try_admit(TYPED_READ).unwrap());
    drop(retained);
    assert_eq!(governor.snapshot().admitted_memory_bytes, 0);
}

#[test]
fn queued_foreground_waiter_takes_the_floor_once_the_holder_releases() {
    let governor = governor(GIB);
    let first = governor.try_admit(TYPED_READ).unwrap();
    std::thread::scope(|scope| {
        let waiter = scope.spawn(|| {
            governor.admit_waiting(
                TYPED_READ,
                &RuntimeTaskContext::default(),
                Some(Instant::now() + Duration::from_secs(20)),
            )
        });
        let started = Instant::now();
        while governor.snapshot().retryable_admission_rejections == 0 {
            assert!(started.elapsed() < Duration::from_secs(20));
            std::thread::yield_now();
        }
        assert_eq!(governor.snapshot().queued_admission_waiters, 1);
        drop(first);
        let permit = waiter.join().unwrap().unwrap();
        assert_eq!(governor.snapshot().admitted_memory_bytes, 320 * MIB);
        drop(permit);
    });
    assert_eq!(governor.snapshot().admitted_memory_bytes, 0);
}

#[test]
fn progress_floor_never_exceeds_sensed_available_memory() {
    // 64 MiB free: the dynamic budget is 16 MiB and the floor admits at most
    // what the host reports available, not the 2 GiB capacity.
    let constrained = governor(64 * MIB);
    assert_eq!(constrained.snapshot().limits.memory_budget_bytes, 16 * MIB);
    assert_retryable_memory_saturated(constrained.try_admit(TYPED_READ).unwrap_err());
    drop(
        constrained
            .try_admit(RuntimeWorkRequest::foreground_query(32 * MIB, 32 * MIB))
            .unwrap(),
    );

    // Sensed zero headroom stays authoritative.
    let exhausted = governor(0);
    assert_retryable_memory_saturated(
        exhausted
            .try_admit(RuntimeWorkRequest::foreground_query(1, 0))
            .unwrap_err(),
    );
}

#[test]
fn progress_floor_needs_sensed_available_memory() {
    // A host whose limit is known but whose availability is not sensed (for
    // example a failed cgroup read): the floor must not apply, so an idle
    // governor decides exactly as it would without it.
    let state = |available: Option<u64>| {
        let governor = RuntimeGovernor::new(
            RuntimeGovernorConfig {
                result_budget_bytes: 64 * MIB,
                ..RuntimeGovernorConfig::shared_host()
            },
            RuntimeResourceSnapshot::from_parts(
                RuntimeResourceBudget::from_limits(NonZeroUsize::new(4).unwrap(), None, None),
                RuntimeMemorySnapshot::from_limits(Some(8 * GIB), available, None, None, None),
            ),
            IoConcurrencyBudget::new(4, 1),
        );
        governor.pin_resources();
        governor
    };
    let unsensed = state(None);
    assert!(!progress_floor_admits(
        &mutex_lock(&unsensed.inner.state),
        TYPED_READ
    ));
    let sensed = state(Some(GIB));
    assert!(progress_floor_admits(
        &mutex_lock(&sensed.inner.state),
        TYPED_READ
    ));
}

/// Explicit (caller-requested) maintenance: a Foreground owner with a memory
/// controller, admitted at once, whose charges may take the incremental floor.
fn foreground_incremental_owner(governor: &RuntimeGovernor) -> RuntimeMaintenanceWork {
    governor
        .admit_incremental_maintenance_waiting(
            RuntimeWorkPriority::Foreground,
            64 * 1024,
            2 * GIB,
            1,
            false,
            RuntimeTaskContext::default(),
            RuntimeAdmissionWait::Refuse,
        )
        .unwrap()
}

fn charge(work: &RuntimeMaintenanceWork, bytes: u64) -> Result<(), RuntimeMemoryError> {
    work.task_context()
        .expect("owner is running")
        .reserve_working_memory(bytes)
        .map(|permit| std::mem::forget(permit.expect("governed owner returns a lease")))
}

fn assert_retryable_memory_denial(error: RuntimeMemoryError) {
    assert!(
        matches!(
            error,
            RuntimeMemoryError::AdmissionDenied {
                retryable: true,
                ..
            }
        ),
        "{error:?}"
    );
}

#[test]
fn sole_foreground_incremental_owner_may_exceed_the_dynamic_budget() {
    // 1 GiB free: a 256 MiB dynamic budget, 2 GiB capacity.
    let governor = governor(GIB);
    let work = foreground_incremental_owner(&governor);
    assert_eq!(governor.snapshot().active_foreground_tasks, 1);
    let lease = work
        .task_context()
        .unwrap()
        .reserve_working_memory(512 * MIB)
        .unwrap()
        .unwrap();
    assert!(governor.snapshot().admitted_memory_bytes > 512 * MIB);
    // The floor stops at the sensed available memory, counting everything
    // this governor already admitted.
    assert_retryable_memory_denial(charge(&work, 512 * MIB).unwrap_err());
    drop(lease);
    drop(work);
    assert_eq!(governor.snapshot().admitted_memory_bytes, 0);
}

#[test]
fn incremental_floor_never_exceeds_capacity() {
    // 8 GiB free: a 2 GiB dynamic budget equal to capacity, so a charge
    // above capacity is non-retryable whatever the floor.
    let governor = governor(8 * GIB);
    let work = foreground_incremental_owner(&governor);
    let error = charge(&work, 2 * GIB).unwrap_err();
    assert!(
        matches!(
            error,
            RuntimeMemoryError::AdmissionDenied {
                retryable: false,
                ..
            }
        ),
        "{error:?}"
    );
}

#[test]
fn incremental_floor_requires_the_owner_to_be_the_only_active_task() {
    let governor = governor(GIB);
    let work = foreground_incremental_owner(&governor);
    let other = governor
        .try_admit(RuntimeWorkRequest::foreground_query(0, 0).with_blocking(false))
        .unwrap();
    assert_retryable_memory_denial(charge(&work, 512 * MIB).unwrap_err());
    drop(other);
    let background = governor
        .try_admit(RuntimeWorkRequest::background_maintenance(0))
        .unwrap();
    assert_retryable_memory_denial(charge(&work, 512 * MIB).unwrap_err());
    drop(background);
    // Within the dynamic budget a shared governor still admits the charge.
    let other = governor
        .try_admit(RuntimeWorkRequest::foreground_query(0, 0).with_blocking(false))
        .unwrap();
    drop(
        work.task_context()
            .unwrap()
            .reserve_working_memory(128 * MIB)
            .unwrap(),
    );
    drop(other);
}

#[test]
fn incremental_floor_does_not_apply_to_background_owners() {
    let governor = governor(GIB);
    let work = governor
        .try_admit_incremental_maintenance(64 * 1024, 2 * GIB, 1, RuntimeTaskContext::default())
        .unwrap();
    assert_eq!(governor.snapshot().active_background_tasks, 1);
    assert_retryable_memory_denial(charge(&work, 512 * MIB).unwrap_err());
    // A Background owner within the dynamic budget is admitted as before.
    drop(
        work.task_context()
            .unwrap()
            .reserve_working_memory(128 * MIB)
            .unwrap(),
    );
}

#[test]
fn explicit_maintenance_refuses_at_once_or_waits_for_its_deadline() {
    let governor = governor(GIB);
    let held = governor.try_admit(TYPED_READ).unwrap();
    let admit = |wait| {
        governor.admit_incremental_maintenance_waiting(
            RuntimeWorkPriority::Foreground,
            64 * 1024,
            GIB,
            1,
            false,
            RuntimeTaskContext::default(),
            wait,
        )
    };
    match admit(RuntimeAdmissionWait::Refuse).unwrap_err() {
        RuntimeAdmissionWaitError::Refused { error, waited } => {
            assert_retryable_memory_saturated(error);
            assert_eq!(waited, None);
        }
        other => panic!("{other:?}"),
    }
    let started = Instant::now();
    match admit(RuntimeAdmissionWait::Until(
        started + Duration::from_millis(50),
    ))
    .unwrap_err()
    {
        RuntimeAdmissionWaitError::Refused { error, waited } => {
            assert_retryable_memory_saturated(error);
            assert!(waited.is_some());
        }
        other => panic!("{other:?}"),
    }
    assert!(started.elapsed() >= Duration::from_millis(50));
    let error = hawdb_core::HawDBError::from(RuntimeAdmissionWaitError::Refused {
        error: admission_error_value(RuntimeAdmissionCode::MemorySaturated, 2, 1, true),
        waited: Some(Duration::from_millis(7)),
    });
    assert!(
        matches!(
            &error,
            hawdb_core::HawDBError::RuntimeAdmissionRefused(refusal)
                if refusal.waited == Some(Duration::from_millis(7))
        ),
        "{error:?}"
    );
    drop(held);
    let work = admit(RuntimeAdmissionWait::Refuse).unwrap();
    assert_eq!(governor.snapshot().active_foreground_tasks, 1);
    assert!(work.memory_report().incremental);
}

#[test]
fn raising_the_working_ceiling_rebinds_without_a_new_admission() {
    let governor = governor(8 * GIB);
    let mut work = governor
        .admit_incremental_maintenance_waiting(
            RuntimeWorkPriority::Foreground,
            64 * 1024,
            MIB,
            1,
            false,
            RuntimeTaskContext::default(),
            RuntimeAdmissionWait::Refuse,
        )
        .unwrap();
    let admissions = governor.snapshot().admissions;
    // The 1 MiB self-cap refuses a 4 MiB charge as exceeding the reservation.
    assert!(matches!(
        charge(&work, 4 * MIB).unwrap_err(),
        RuntimeMemoryError::ReservationExceeded { .. }
    ));
    assert!(!work.raise_working_ceiling(MIB / 2), "never lowers");
    assert!(work.raise_working_ceiling(8 * MIB));
    assert!(!work.raise_working_ceiling(8 * MIB));
    assert_eq!(work.memory_report().working_ceiling_bytes, 8 * MIB);
    // The rebound context admits the charge individually against the governor.
    let lease = work
        .task_context()
        .unwrap()
        .reserve_working_memory(4 * MIB)
        .unwrap()
        .unwrap();
    assert!(governor.snapshot().admitted_memory_bytes >= 4 * MIB);
    assert_eq!(governor.snapshot().admissions, admissions);
    drop(lease);
    drop(work);
    assert_eq!(governor.snapshot().admitted_memory_bytes, 0);
}
