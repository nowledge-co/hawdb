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

use super::*;
use crate::{
    ProcessMemoryCapabilities, ProcessMemoryPolicyConfig, ProcessMemorySnapshot,
    RuntimeMemorySnapshot, RuntimeResourceBudget,
};
use hawdb_core::{RuntimeMemoryController, RuntimeMemoryError};
use std::num::NonZeroU64;

const OWNER_BYTES: u64 = 128;
const GOVERNOR_BYTES: u64 = 4096;

fn governor(policy: Option<ProcessMemoryPolicy>) -> RuntimeGovernor {
    RuntimeGovernor::new_inner(
        RuntimeGovernorConfig {
            memory_budget_bytes: Some(GOVERNOR_BYTES),
            background_task_limit: NonZeroUsize::new(1),
            ..RuntimeGovernorConfig::shared_host()
        },
        RuntimeResourceSnapshot::from_parts(
            RuntimeResourceBudget::from_limits(NonZeroUsize::MIN, None, None),
            RuntimeMemorySnapshot::from_limits(Some(1 << 30), Some(1 << 30), None, None, None),
        ),
        IoConcurrencyBudget::new(2, 1),
        policy,
    )
}

fn work(governor: &RuntimeGovernor) -> RuntimeMaintenanceWork {
    governor
        .try_admit_incremental_maintenance(OWNER_BYTES, 1 << 30, 1, RuntimeTaskContext::default())
        .unwrap()
}

#[test]
fn incremental_allocations_refund_each_unit_without_a_dataset_sized_reservation() {
    let governor = governor(None);
    let work = work(&governor);
    let task = work.task_context().unwrap().clone();
    assert_eq!(governor.snapshot().admitted_memory_bytes, OWNER_BYTES);
    for _ in 0..256 {
        let memory = task.reserve_working_memory(512).unwrap().unwrap();
        let buffer = vec![7u8; 512];
        assert_eq!(memory.bytes(), buffer.len() as u64);
        let running = governor.snapshot();
        assert!(running.admitted_memory_bytes > OWNER_BYTES + 512);
        assert!(running.admitted_memory_bytes <= GOVERNOR_BYTES);
        assert_eq!(running.active_cpu_slots, 1);
        assert_eq!(running.active_background_tasks, 1);
        assert_eq!(running.admissions, 1);
        drop(buffer);
        drop(memory);
        assert_eq!(governor.snapshot().admitted_memory_bytes, OWNER_BYTES);
    }
    drop(work);
    // Closed task clones still own the shared allocation controller.
    assert_eq!(governor.snapshot().admitted_memory_bytes, OWNER_BYTES);
    assert_eq!(governor.snapshot().active_cpu_slots, 0);
    drop(task);
    assert_eq!(governor.snapshot().admitted_memory_bytes, 0);
}

#[test]
fn incremental_pause_resume_keeps_actual_leases_and_preserves_a_lower_parent_ceiling() {
    let governor = governor(None);
    let mut work = work(&governor);
    let old = work.task_context().unwrap().clone();
    let retained = old.reserve_working_memory(512).unwrap().unwrap();
    let charged = governor.snapshot().admitted_memory_bytes;
    work.pause();
    assert_eq!(governor.snapshot().admitted_memory_bytes, charged);
    assert_eq!(governor.snapshot().active_cpu_slots, 0);
    assert_eq!(governor.snapshot().active_background_tasks, 0);
    assert!(matches!(
        old.reserve_working_memory(1),
        Err(RuntimeMemoryError::Stopped(_))
    ));
    work.try_resume(
        // Above one lease's payload, which includes the permit itself.
        RuntimeTaskContext::default()
            .with_memory_reservation(RuntimeMemoryReservation::new(128, 0)),
    )
    .unwrap();
    let fresh = work.task_context().unwrap().clone();
    assert!(matches!(
        fresh.reserve_working_memory(1),
        Err(RuntimeMemoryError::AdmissionDenied {
            retryable: true,
            available_bytes: 0,
            ..
        })
    ));
    assert!(matches!(
        fresh.reserve_working_memory(129),
        Err(RuntimeMemoryError::ReservationExceeded { .. })
    ));
    drop(retained);
    let next = fresh.reserve_working_memory(1).unwrap().unwrap();
    drop(next);
    drop(work);
    drop(old);
    drop(fresh);
    assert_eq!(governor.snapshot().admitted_memory_bytes, 0);
}

#[test]
fn incremental_denial_is_permanent_only_when_the_allocation_cannot_fit_capacity() {
    let governor = governor(None);
    let mut first = work(&governor);
    let task = first.task_context().unwrap().clone();
    let allocation = task.reserve_working_memory(512).unwrap().unwrap();
    assert!(matches!(
        task.reserve_working_memory(GOVERNOR_BYTES + 1),
        Err(RuntimeMemoryError::AdmissionDenied {
            retryable: false,
            ..
        })
    ));
    first.pause();
    let mut second = work(&governor);
    let other = second.task_context().unwrap().clone();
    let competing = other.reserve_working_memory(2600).unwrap().unwrap();
    second.pause();
    first.try_resume(RuntimeTaskContext::default()).unwrap();
    let fresh = first.task_context().unwrap().clone();
    let before = governor.snapshot().admitted_memory_bytes;
    assert!(matches!(
        fresh.reserve_working_memory(1024),
        Err(RuntimeMemoryError::AdmissionDenied {
            retryable: true,
            ..
        })
    ));
    assert_eq!(governor.snapshot().admitted_memory_bytes, before);
    drop(competing);
    let recovered = fresh.reserve_working_memory(1024).unwrap().unwrap();
    drop(recovered);
    drop(allocation);
    drop(first);
    drop(second);
    drop(task);
    drop(other);
    drop(fresh);
    assert_eq!(governor.snapshot().admitted_memory_bytes, 0);
}

#[test]
fn incremental_owner_floor_makes_an_unfit_unit_a_permanent_denial() {
    let governor = governor(None);
    let work = work(&governor);
    let task = work.task_context().unwrap().clone();
    let denial = task
        .reserve_working_memory(GOVERNOR_BYTES - OWNER_BYTES)
        .unwrap_err();
    let unchanged = governor.snapshot().admitted_memory_bytes;
    drop(work);
    drop(task);
    assert_eq!(unchanged, OWNER_BYTES);
    assert_eq!(governor.snapshot().admitted_memory_bytes, 0);
    assert!(matches!(
        denial,
        RuntimeMemoryError::AdmissionDenied {
            retryable: false,
            ..
        }
    ));
}

#[test]
fn incremental_pressure_denial_recovers_on_the_same_owner_and_closure_stays_closed() {
    let governor = governor(None);
    let work = work(&governor);
    let task = work.task_context().unwrap().clone();
    let ledger = working_memory::GovernorMemoryBinding(work.memory.clone());
    let retained = task.reserve_working_memory(512).unwrap().unwrap();
    let healthy = governor.snapshot().resources;
    let mut critical = healthy;
    critical.memory.pressure = RuntimeMemoryPressure::Critical;
    governor.update_resources(critical);
    let before = governor.snapshot().admitted_memory_bytes;
    assert!(matches!(
        task.reserve_working_memory(1),
        Err(RuntimeMemoryError::AdmissionDenied {
            retryable: true,
            ..
        })
    ));
    assert_eq!(governor.snapshot().admitted_memory_bytes, before);
    governor.update_resources(healthy);
    let recovered = task.reserve_working_memory(1).unwrap().unwrap();
    drop(recovered);
    drop(work);
    assert!(matches!(
        ledger.reserve(1, u64::MAX),
        Err(RuntimeMemoryError::Closed)
    ));
    assert_eq!(governor.snapshot().active_cpu_slots, 0);
    assert_eq!(governor.snapshot().active_background_io_slots, 0);
    drop(retained);
    assert_eq!(governor.snapshot().admitted_memory_bytes, OWNER_BYTES);
    drop(task);
    drop(ledger);
    assert_eq!(governor.snapshot().admitted_memory_bytes, 0);
}

#[test]
fn incremental_parallel_allocations_share_one_capacity_and_outlive_execution() {
    let governor = governor(None);
    let work = work(&governor);
    let task = work.task_context().unwrap().clone();
    let entered = Arc::new(std::sync::Barrier::new(17));
    let released = Arc::new(std::sync::Barrier::new(17));
    let admitted = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let jobs = (0..16)
        .map(|_| {
            let task = task.child();
            let entered = entered.clone();
            let released = released.clone();
            let admitted = admitted.clone();
            std::thread::spawn(move || {
                let allocation = task.reserve_working_memory(512);
                if allocation.is_ok() {
                    admitted.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                }
                entered.wait();
                released.wait();
                match allocation {
                    Ok(allocation) => drop(allocation),
                    Err(RuntimeMemoryError::AdmissionDenied {
                        retryable: true, ..
                    }) => {}
                    error => panic!("unexpected allocation result: {error:?}"),
                }
            })
        })
        .collect::<Vec<_>>();
    entered.wait();
    let count = admitted.load(std::sync::atomic::Ordering::SeqCst);
    let retained = governor.snapshot();
    drop(work);
    let closed = governor.snapshot();
    released.wait();
    for job in jobs {
        job.join().unwrap();
    }
    let after_allocations = governor.snapshot().admitted_memory_bytes;
    drop(task);
    assert!(
        count > 0 && count < 16,
        "the fixture must reach actual admission pressure"
    );
    assert!(retained.admitted_memory_bytes > OWNER_BYTES);
    assert!(retained.admitted_memory_bytes <= GOVERNOR_BYTES);
    assert_eq!(closed.active_cpu_slots, 0);
    assert_eq!(closed.admitted_memory_bytes, retained.admitted_memory_bytes);
    assert_eq!(after_allocations, OWNER_BYTES);
    assert_eq!(governor.snapshot().admitted_memory_bytes, 0);
}

#[test]
fn incremental_allocations_compete_across_governors_with_one_process_policy() {
    let policy = ProcessMemoryPolicy::new(ProcessMemoryPolicyConfig::new(
        NonZeroU64::new(5000).unwrap(),
    ));
    policy.update(ProcessMemorySnapshot {
        capabilities: ProcessMemoryCapabilities {
            resident_memory: true,
            ..Default::default()
        },
        resident_bytes: 64,
        peak_resident_bytes: 64,
        total_page_faults: None,
        minor_page_faults: None,
        major_page_faults: None,
    });
    let first = governor(Some(policy.clone()));
    let second = governor(Some(policy.clone()));
    let first_work = work(&first);
    let first_task = first_work.task_context().unwrap().clone();
    let retained = first_task.reserve_working_memory(3000).unwrap().unwrap();
    let second_work = work(&second);
    let second_task = second_work.task_context().unwrap().clone();
    let before = policy.snapshot().unobserved_reserved_bytes;
    assert!(matches!(
        second_task.reserve_working_memory(2000),
        Err(RuntimeMemoryError::AdmissionDenied {
            retryable: true,
            ..
        })
    ));
    assert_eq!(policy.snapshot().unobserved_reserved_bytes, before);
    drop(first_work);
    assert_eq!(policy.snapshot().unobserved_reserved_bytes, before);
    drop(retained);
    let recovered = second_task.reserve_working_memory(2000).unwrap().unwrap();
    drop(recovered);
    drop(first_task);
    drop(second_work);
    drop(second_task);
    assert_eq!(first.snapshot().admitted_memory_bytes, 0);
    assert_eq!(second.snapshot().admitted_memory_bytes, 0);
    assert_eq!(policy.snapshot().unobserved_reserved_bytes, 0);
}

#[test]
fn incremental_merge_refunds_only_destroyed_payload_and_retains_closed_owner() {
    let governor = governor(None);
    let work = work(&governor);
    let task = work.task_context().unwrap().clone();
    let mut first = task.reserve_working_memory(512).unwrap().unwrap();
    let overhead = governor.snapshot().admitted_memory_bytes - OWNER_BYTES - 512;
    let second = task.reserve_working_memory(256).unwrap().unwrap();
    let before = governor.snapshot().admitted_memory_bytes;
    drop(work);
    first.merge(second).unwrap();
    assert_eq!(first.bytes(), 768);
    let after = governor.snapshot();
    assert_eq!(after.admitted_memory_bytes, before - overhead);
    assert_eq!(after.admitted_memory_bytes, OWNER_BYTES + 768 + overhead);
    assert_eq!(after.active_cpu_slots, 0);
    assert_eq!(after.active_background_tasks, 0);
    drop(first);
    assert_eq!(governor.snapshot().admitted_memory_bytes, OWNER_BYTES);
    drop(task);
    assert_eq!(governor.snapshot().admitted_memory_bytes, 0);
}

#[test]
fn incremental_merge_preserves_partially_observed_process_charges() {
    let policy = ProcessMemoryPolicy::new(ProcessMemoryPolicyConfig::new(
        NonZeroU64::new(5000).unwrap(),
    ));
    let sample = |resident_bytes| ProcessMemorySnapshot {
        capabilities: ProcessMemoryCapabilities {
            resident_memory: true,
            total_page_faults: false,
            split_page_faults: false,
        },
        resident_bytes,
        peak_resident_bytes: resident_bytes,
        total_page_faults: None,
        minor_page_faults: None,
        major_page_faults: None,
    };
    policy.update(sample(64));
    let governor = governor(Some(policy.clone()));
    let work = work(&governor);
    let task = work.task_context().unwrap().clone();
    let mut first = task.reserve_working_memory(512).unwrap().unwrap();
    let overhead = governor.snapshot().admitted_memory_bytes - OWNER_BYTES - 512;
    let second = task.reserve_working_memory(256).unwrap().unwrap();
    let before = governor.snapshot().admitted_memory_bytes;
    // The entire fixed owner and part of the first lease have been observed.
    policy.update(sample(64 + OWNER_BYTES + overhead + 8));
    let unobserved = policy.snapshot().unobserved_reserved_bytes;
    first.merge(second).unwrap();
    assert_eq!(first.bytes(), 768);
    assert_eq!(governor.snapshot().admitted_memory_bytes, before - overhead);
    assert_eq!(
        policy.snapshot().unobserved_reserved_bytes,
        unobserved.min(768 + overhead)
    );
    drop(work);
    assert_eq!(governor.snapshot().active_cpu_slots, 0);
    drop(first);
    assert_eq!(governor.snapshot().admitted_memory_bytes, OWNER_BYTES);
    drop(task);
    assert_eq!(governor.snapshot().admitted_memory_bytes, 0);
    assert_eq!(policy.snapshot().unobserved_reserved_bytes, 0);
}

/// The up-front floor (#2081): admitted with the owner, drawn on before the
/// governor, crowd-proof up to its size, refused at once (not retryable) above
/// capacity and retryably when other work holds the memory, and returned when
/// released or as its leases drop.
#[test]
fn incremental_floor_is_admitted_up_front_and_drawn_on_before_the_governor() {
    const FLOOR: u64 = 2048;
    let governor = governor(None);
    let denial = governor
        .try_admit_incremental_maintenance_with_floor(
            OWNER_BYTES,
            GOVERNOR_BYTES,
            1 << 30,
            1,
            RuntimeTaskContext::default(),
        )
        .unwrap_err();
    assert_eq!(denial.code, RuntimeAdmissionCode::MemorySaturated);
    assert_eq!(denial.requested, OWNER_BYTES + GOVERNOR_BYTES);
    assert!(!denial.retryable);
    assert_eq!(governor.snapshot().admitted_memory_bytes, 0);
    let competing = governor
        .try_admit(RuntimeWorkRequest::foreground_query(1, 0))
        .unwrap();
    let held = competing.reserve_retained_memory(3000).unwrap();
    // Only memory is crowded: the competing execution slot is released.
    drop(competing);
    let baseline = governor.snapshot().admitted_memory_bytes;
    let crowded = governor
        .try_admit_incremental_maintenance_with_floor(
            OWNER_BYTES,
            FLOOR,
            1 << 30,
            1,
            RuntimeTaskContext::default(),
        )
        .unwrap_err();
    assert!(crowded.retryable, "{crowded:?}");
    assert_eq!(crowded.code, RuntimeAdmissionCode::MemorySaturated);
    // The owner admitted before the floor gives everything back at once:
    // memory, CPU and background task slots, I/O.
    let after = governor.snapshot();
    assert_eq!(after.admitted_memory_bytes, baseline);
    assert_eq!(after.active_cpu_slots, 0);
    assert_eq!(after.active_background_tasks, 0);
    assert_eq!(after.active_background_io_slots, 0);
    drop(held);
    let work = governor
        .try_admit_incremental_maintenance_with_floor(
            OWNER_BYTES,
            FLOOR,
            1 << 30,
            1,
            RuntimeTaskContext::default(),
        )
        .unwrap();
    let task = work.task_context().unwrap().clone();
    assert_eq!(
        governor.snapshot().admitted_memory_bytes,
        OWNER_BYTES + FLOOR
    );
    assert_eq!(work.memory_report().upfront_floor_bytes, FLOOR);
    // Other work takes everything but the floor; the owner's first FLOOR
    // bytes still fit.
    let rest = governor.snapshot().limits.memory_budget_bytes - OWNER_BYTES - FLOOR;
    let held = governor
        .inner
        .reserve_retained_memory(RuntimeWorkPriority::Foreground, rest)
        .unwrap();
    let first = task.reserve_working_memory(1024).unwrap().unwrap();
    let second = task.reserve_working_memory(512).unwrap().unwrap();
    // Both leases (and their permit payloads) fit inside the floor.
    assert_eq!(governor.snapshot().admitted_memory_bytes, GOVERNOR_BYTES);
    assert!(work.memory_report().live_accounted_bytes <= FLOOR);
    // Beyond the floor the governor is charged, and it is full: retryable.
    assert!(matches!(
        task.reserve_working_memory(FLOOR),
        Err(RuntimeMemoryError::AdmissionDenied {
            retryable: true,
            ..
        })
    ));
    drop(held);
    let beyond = task.reserve_working_memory(FLOOR).unwrap().unwrap();
    assert!(governor.snapshot().admitted_memory_bytes > OWNER_BYTES + FLOOR);
    drop(beyond);
    assert_eq!(
        governor.snapshot().admitted_memory_bytes,
        OWNER_BYTES + FLOOR
    );
    // Releasing keeps only what live leases hold; they return it as they drop.
    drop(first);
    work.release_unused_floor();
    let held_by_second = work.memory_report().upfront_floor_bytes;
    assert!((512..1024).contains(&held_by_second), "{held_by_second}");
    assert_eq!(
        governor.snapshot().admitted_memory_bytes,
        OWNER_BYTES + held_by_second
    );
    drop(second);
    assert_eq!(work.memory_report().upfront_floor_bytes, 0);
    assert_eq!(governor.snapshot().admitted_memory_bytes, OWNER_BYTES);
    drop(work);
    drop(task);
    assert_eq!(governor.snapshot().admitted_memory_bytes, 0);
}

/// The waiting form of the up-front floor (#2070): refused at once and not
/// retryably above capacity, before any wait; crowded out it is refused
/// retryably (immediately under `Refuse`, after the deadline under `Until`)
/// holding nothing; queued it is admitted once the memory frees, with owner
/// and floor admitted together; the unused floor and its process-policy
/// backing are returned on release.
#[test]
fn waiting_floor_admission_queues_for_owner_and_floor_together() {
    const FLOOR: u64 = 2048;
    let policy = ProcessMemoryPolicy::new(ProcessMemoryPolicyConfig::new(
        NonZeroU64::new(1 << 30).unwrap(),
    ));
    policy.update(ProcessMemorySnapshot {
        capabilities: ProcessMemoryCapabilities {
            resident_memory: true,
            total_page_faults: false,
            split_page_faults: false,
        },
        resident_bytes: 64,
        peak_resident_bytes: 64,
        total_page_faults: None,
        minor_page_faults: None,
        major_page_faults: None,
    });
    let governor = governor(Some(policy.clone()));
    let admit = |floor: u64, wait: RuntimeAdmissionWait| {
        governor.admit_incremental_maintenance_with_floor_waiting(
            RuntimeWorkPriority::Foreground,
            OWNER_BYTES,
            floor,
            1 << 30,
            1,
            false,
            RuntimeTaskContext::default(),
            wait,
        )
    };
    // Above capacity: refused before any wait, even an unbounded one.
    let Err(RuntimeAdmissionWaitError::Refused { error, waited }) =
        admit(GOVERNOR_BYTES, RuntimeAdmissionWait::Unbounded)
    else {
        panic!("a floor above capacity must be refused");
    };
    assert_eq!(error.code, RuntimeAdmissionCode::MemorySaturated);
    assert_eq!(error.requested, OWNER_BYTES + GOVERNOR_BYTES);
    assert!(!error.retryable);
    assert_eq!(waited, None);
    let idle = governor.snapshot();
    assert_eq!(idle.admissions, 0);
    assert_eq!(idle.admitted_memory_bytes, 0);
    assert_eq!(idle.queued_admission_waiters, 0);

    // Crowded: another task holds memory, so owner + floor do not fit.
    let competing = governor
        .try_admit(RuntimeWorkRequest::foreground_query(3000, 0))
        .unwrap();
    let baseline = governor.snapshot().admitted_memory_bytes;
    let Err(RuntimeAdmissionWaitError::Refused { error, waited }) =
        admit(FLOOR, RuntimeAdmissionWait::Refuse)
    else {
        panic!("a crowded floor must be refused under Refuse");
    };
    assert!(error.retryable, "{error:?}");
    assert_eq!(waited, None);
    let deadline = Instant::now() + Duration::from_millis(30);
    let Err(RuntimeAdmissionWaitError::Refused { error, waited }) =
        admit(FLOOR, RuntimeAdmissionWait::Until(deadline))
    else {
        panic!("a crowded floor must be refused at its deadline");
    };
    assert!(error.retryable, "{error:?}");
    assert!(waited.is_some());
    let after = governor.snapshot();
    assert_eq!(after.admitted_memory_bytes, baseline);
    assert_eq!(after.active_foreground_tasks, 1);
    assert_eq!(after.queued_admission_waiters, 0);

    // Queued: admitted once the competing task frees its memory.
    let work = std::thread::scope(|scope| {
        let waiter = scope.spawn(|| admit(FLOOR, RuntimeAdmissionWait::Unbounded));
        while governor.snapshot().queued_admission_waiters == 0 {
            std::thread::yield_now();
        }
        drop(competing);
        waiter.join().unwrap().unwrap()
    });
    let task = work.task_context().unwrap().clone();
    assert_eq!(
        governor.snapshot().admitted_memory_bytes,
        OWNER_BYTES + FLOOR
    );
    assert_eq!(
        policy.snapshot().unobserved_reserved_bytes,
        OWNER_BYTES + FLOOR
    );
    let report = work.memory_report();
    assert_eq!(report.upfront_reserved_bytes, OWNER_BYTES);
    assert_eq!(report.upfront_floor_bytes, FLOOR);
    // Allocations draw on the floor first.
    let lease = task.reserve_working_memory(512).unwrap().unwrap();
    assert_eq!(
        governor.snapshot().admitted_memory_bytes,
        OWNER_BYTES + FLOOR
    );
    drop(lease);
    work.release_unused_floor();
    assert_eq!(work.memory_report().upfront_floor_bytes, 0);
    assert_eq!(governor.snapshot().admitted_memory_bytes, OWNER_BYTES);
    assert_eq!(policy.snapshot().unobserved_reserved_bytes, OWNER_BYTES);
    drop(work);
    drop(task);
    assert_eq!(governor.snapshot().admitted_memory_bytes, 0);
    assert_eq!(policy.snapshot().unobserved_reserved_bytes, 0);
}

#[test]
fn yield_if_queued_waiters_releases_execution_behind_waiter_and_preserves_memory() {
    let governor = governor(None);
    let mut work = work(&governor);
    let task = work.task_context().unwrap().clone();
    let retained = task.reserve_working_memory(512).unwrap().unwrap();
    let slot = std::sync::RwLock::new(work.execution_permit());

    assert!(!governor.has_queued_waiters());
    assert!(!work
        .yield_if_queued_waiters_with(
            || *slot.write().unwrap() = None,
            |permit| *slot.write().unwrap() = Some(permit),
        )
        .unwrap());
    assert!(slot.read().unwrap().is_some());

    let waiter_ran = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let waiter_ran_thread = Arc::clone(&waiter_ran);
    let gov_thread = governor.clone();
    let waiter = std::thread::spawn(move || {
        let permit = gov_thread
            .admit_waiting_beside(
                RuntimeWorkRequest::background_maintenance(64),
                &RuntimeTaskContext::default(),
                Some(Instant::now() + Duration::from_secs(5)),
            )
            .unwrap();
        waiter_ran_thread.store(true, std::sync::atomic::Ordering::Release);
        drop(permit);
    });
    while !governor.has_queued_waiters() {
        std::thread::yield_now();
    }
    assert!(work
        .yield_if_queued_waiters_with(
            || *slot.write().unwrap() = None,
            |permit| *slot.write().unwrap() = Some(permit),
        )
        .unwrap());
    waiter.join().unwrap();
    assert!(waiter_ran.load(std::sync::atomic::Ordering::Acquire));
    assert!(slot.read().unwrap().is_some());
    assert_eq!(governor.snapshot().active_background_tasks, 1);

    let extra = task.reserve_working_memory(256).unwrap().unwrap();
    drop(extra);
    drop(retained);
    *slot.write().unwrap() = None;
    drop(work);
    drop(task);
    let snap = governor.snapshot();
    assert_eq!(snap.active_background_tasks, 0);
    assert_eq!(snap.active_cpu_slots, 0);
    assert_eq!(snap.active_background_io_slots, 0);
    assert_eq!(snap.admitted_memory_bytes, 0);
}

#[test]
fn yield_if_queued_waiters_stops_cleanly_on_cancellation_and_deadline_without_leaks() {
    for cancel_mode in [true, false] {
        let governor = governor(None);
        let parent = if cancel_mode {
            RuntimeTaskContext::default()
        } else {
            RuntimeTaskContext::with_timeout(Duration::from_millis(80))
        };
        let cancellation = parent.cancellation().clone();
        let mut work = governor
            .try_admit_incremental_maintenance(OWNER_BYTES, 1 << 30, 1, parent)
            .unwrap();
        let task = work.task_context().unwrap().clone();
        let retained = task.reserve_working_memory(256).unwrap().unwrap();
        let slot = std::sync::RwLock::new(work.execution_permit());

        let acquired = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let release = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let acquired_w = Arc::clone(&acquired);
        let release_w = Arc::clone(&release);
        let gov_w = governor.clone();
        let blocker = std::thread::spawn(move || {
            let permit = gov_w
                .admit_waiting(
                    RuntimeWorkRequest::background_maintenance(64),
                    &RuntimeTaskContext::default(),
                    Some(Instant::now() + Duration::from_secs(5)),
                )
                .unwrap();
            acquired_w.store(true, std::sync::atomic::Ordering::Release);
            while !release_w.load(std::sync::atomic::Ordering::Acquire) {
                std::thread::sleep(Duration::from_millis(5));
            }
            drop(permit);
        });
        while !governor.has_queued_waiters() {
            std::thread::yield_now();
        }
        let stopper = cancel_mode.then(|| {
            std::thread::spawn(move || {
                while !acquired.load(std::sync::atomic::Ordering::Acquire) {
                    std::thread::yield_now();
                }
                cancellation.cancel();
            })
        });
        let err = work
            .yield_if_queued_waiters_with(
                || *slot.write().unwrap() = None,
                |permit| *slot.write().unwrap() = Some(permit),
            )
            .unwrap_err();
        if let Some(stopper) = stopper {
            stopper.join().unwrap();
        }
        release.store(true, std::sync::atomic::Ordering::Release);
        blocker.join().unwrap();
        let expected = if cancel_mode {
            RuntimeCancellationReason::Cancelled
        } else {
            RuntimeCancellationReason::DeadlineExceeded
        };
        assert_eq!(err, RuntimeAdmissionWaitError::Stopped(expected));
        assert!(slot.read().unwrap().is_none());
        drop(retained);
        drop(work);
        drop(task);
        let snap = governor.snapshot();
        assert_eq!(snap.active_background_tasks, 0);
        assert_eq!(snap.active_cpu_slots, 0);
        assert_eq!(snap.active_background_io_slots, 0);
        assert_eq!(snap.admitted_memory_bytes, 0);
        assert!(!governor.has_queued_waiters());
    }
}

#[test]
fn yield_if_queued_waiters_skips_memory_only_waiter_without_thrashing() {
    let governor = RuntimeGovernor::new_inner(
        RuntimeGovernorConfig {
            memory_budget_bytes: Some(GOVERNOR_BYTES),
            background_task_limit: NonZeroUsize::new(2),
            ..RuntimeGovernorConfig::shared_host()
        },
        RuntimeResourceSnapshot::from_parts(
            RuntimeResourceBudget::from_limits(NonZeroUsize::new(4).unwrap(), None, None),
            RuntimeMemorySnapshot::from_limits(Some(1 << 30), Some(1 << 30), None, None, None),
        ),
        IoConcurrencyBudget::new(2, 2),
        None,
    );
    let mut work = work(&governor);
    let slot = std::sync::RwLock::new(work.execution_permit());
    let admissions_before = governor.snapshot().admissions;

    let stop_waiter = hawdb_core::RuntimeCancellationToken::new();
    let waiter_ctx = RuntimeTaskContext::without_deadline(stop_waiter.clone());
    let gov_w = governor.clone();
    let waiter = std::thread::spawn(move || {
        gov_w.admit_waiting(
            RuntimeWorkRequest::background_maintenance(GOVERNOR_BYTES),
            &waiter_ctx,
            Some(Instant::now() + Duration::from_secs(5)),
        )
    });
    while !governor.has_queued_waiters() {
        std::thread::yield_now();
    }
    assert!(!work
        .yield_if_queued_waiters_with(
            || *slot.write().unwrap() = None,
            |permit| *slot.write().unwrap() = Some(permit),
        )
        .unwrap());
    assert!(slot.read().unwrap().is_some());
    assert_eq!(governor.snapshot().admissions, admissions_before);

    stop_waiter.cancel();
    assert!(matches!(
        waiter.join().unwrap(),
        Err(RuntimeAdmissionWaitError::Stopped(
            RuntimeCancellationReason::Cancelled
        ))
    ));
    *slot.write().unwrap() = None;
    drop(work);
    assert_eq!(governor.snapshot().active_background_tasks, 0);
    assert_eq!(governor.snapshot().admitted_memory_bytes, 0);
}
