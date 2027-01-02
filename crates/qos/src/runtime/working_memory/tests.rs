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
use std::num::NonZeroU64;

fn governor(policy: Option<ProcessMemoryPolicy>) -> RuntimeGovernor {
    RuntimeGovernor::new_inner(
        RuntimeGovernorConfig {
            memory_budget_bytes: Some(100),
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

fn request() -> RuntimeWorkRequest {
    RuntimeWorkRequest::background_maintenance(100).with_io_slots(1)
}

#[test]
fn working_memory_children_share_actual_capacity_and_refund_denial_without_another_admission() {
    let governor = governor(None);
    let permit = governor.try_admit(request()).unwrap();
    let task = permit.bind_task_context(RuntimeTaskContext::default());
    let other = task.child();
    let first = task.reserve_working_memory(40).unwrap().unwrap();
    let second = other.reserve_working_memory(12).unwrap().unwrap();
    assert_eq!(first.bytes(), 40);
    assert_eq!(second.bytes(), 12);
    assert!(matches!(
        task.reserve_working_memory(1),
        Err(RuntimeMemoryError::ReservationExceeded {
            available_bytes: 0,
            ..
        })
    ));
    assert!(matches!(
        other.reserve_working_memory(u64::MAX),
        Err(RuntimeMemoryError::ReservationExceeded { .. })
    ));
    assert_eq!(governor.snapshot().admissions, 1);
    drop(first);
    let retry = other.reserve_working_memory(40).unwrap().unwrap();
    drop(second);
    drop(retry);
    drop(permit);
    assert_eq!(governor.snapshot().admitted_memory_bytes, 0);
}

#[test]
fn working_memory_lower_task_ceiling_does_not_reset_shared_capacity() {
    let governor = governor(None);
    let permit = governor.try_admit(request()).unwrap();
    let task = permit.bind_task_context(RuntimeTaskContext::default());
    let bounded = task
        .child()
        .with_memory_reservation(RuntimeMemoryReservation::new(64, 0));
    let first = task.reserve_working_memory(40).unwrap().unwrap();
    assert!(matches!(
        bounded.reserve_working_memory(1),
        Err(RuntimeMemoryError::ReservationExceeded {
            available_bytes: 0,
            ..
        })
    ));
    drop(first);
    let second = bounded.reserve_working_memory(40).unwrap().unwrap();
    assert!(matches!(
        bounded.reserve_working_memory(1),
        Err(RuntimeMemoryError::ReservationExceeded {
            available_bytes: 0,
            ..
        })
    ));
    drop(second);
    drop(permit);
    assert_eq!(governor.snapshot().admitted_memory_bytes, 0);
}

#[test]
fn working_memory_closure_releases_execution_but_retains_allocations_until_final_drop() {
    let governor = governor(None);
    let permit = governor.try_admit(request()).unwrap();
    let task = permit.bind_task_context(RuntimeTaskContext::default());
    let allocation = task.reserve_working_memory(40).unwrap().unwrap();
    drop(permit);
    let idle = governor.snapshot();
    assert_eq!(idle.active_background_tasks, 0);
    assert_eq!(idle.active_cpu_slots, 0);
    assert_eq!(idle.active_blocking_tasks, 0);
    assert_eq!(idle.active_background_io_slots, 0);
    assert_eq!(idle.admitted_memory_bytes, 100);
    assert!(matches!(
        task.reserve_working_memory(1),
        Err(RuntimeMemoryError::Closed)
    ));
    assert_eq!(
        governor.try_admit(request()).unwrap_err().code,
        RuntimeAdmissionCode::MemorySaturated
    );
    drop(allocation);
    assert_eq!(governor.snapshot().admitted_memory_bytes, 0);
    assert!(matches!(
        task.reserve_working_memory(1),
        Err(RuntimeMemoryError::Closed)
    ));
    drop(governor.try_admit(request()).unwrap());
    assert_eq!(governor.snapshot().completions, 2);
}

#[test]
fn working_memory_parallel_children_never_overgrant_and_survive_owner_closure() {
    let governor = governor(None);
    let permit = governor.try_admit(request()).unwrap();
    let task = permit.bind_task_context(RuntimeTaskContext::default());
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
                let allocation = task.reserve_working_memory(1);
                if allocation.is_ok() {
                    admitted.fetch_add(1, Ordering::SeqCst);
                }
                entered.wait();
                released.wait();
                match allocation {
                    Ok(allocation) => drop(allocation),
                    Err(RuntimeMemoryError::ReservationExceeded { .. }) => {}
                    error => panic!("unexpected allocation result: {error:?}"),
                }
            })
        })
        .collect::<Vec<_>>();
    entered.wait();
    let allocation_count = admitted.load(Ordering::SeqCst);
    drop(permit);
    let retained = governor.snapshot();
    released.wait();
    for job in jobs {
        job.join().unwrap();
    }
    assert_eq!(allocation_count, 4);
    assert_eq!(retained.active_cpu_slots, 0);
    assert_eq!(retained.admitted_memory_bytes, 100);
    assert_eq!(governor.snapshot().admitted_memory_bytes, 0);
    assert_eq!(governor.snapshot().admissions, 1);
}

#[test]
fn working_memory_cancellation_precedes_allocation_and_refunds_all_resources() {
    let governor = governor(None);
    let permit = governor.try_admit(request()).unwrap();
    let task = permit.bind_task_context(RuntimeTaskContext::default());
    task.cancellation().cancel();
    assert!(matches!(
        task.reserve_working_memory(1),
        Err(RuntimeMemoryError::Stopped(_))
    ));
    drop(permit);
    assert_eq!(governor.snapshot().admitted_memory_bytes, 0);
}

#[test]
fn working_memory_critical_pressure_defers_new_allocation_and_recovery_reuses_same_reservation() {
    let governor = governor(None);
    let permit = governor.try_admit(request()).unwrap();
    let task = permit.bind_task_context(RuntimeTaskContext::default());
    mutex_lock(&governor.inner.state).resources.memory.pressure = RuntimeMemoryPressure::Critical;
    assert!(matches!(
        task.reserve_working_memory(1),
        Err(RuntimeMemoryError::Pressure)
    ));
    assert_eq!(governor.snapshot().admitted_memory_bytes, 100);
    mutex_lock(&governor.inner.state).resources.memory.pressure = RuntimeMemoryPressure::Normal;
    let allocation = task.reserve_working_memory(40).unwrap().unwrap();
    assert_eq!(governor.snapshot().admissions, 1);
    drop(allocation);
    drop(permit);
    assert_eq!(governor.snapshot().admitted_memory_bytes, 0);
}

#[test]
fn working_memory_retention_keeps_shared_process_policy_charged_and_releases_last_owner() {
    let policy = ProcessMemoryPolicy::new(ProcessMemoryPolicyConfig::new(
        NonZeroU64::new(120).unwrap(),
    ));
    policy.update(ProcessMemorySnapshot {
        capabilities: ProcessMemoryCapabilities {
            resident_memory: true,
            ..Default::default()
        },
        resident_bytes: 20,
        peak_resident_bytes: 20,
        total_page_faults: None,
        minor_page_faults: None,
        major_page_faults: None,
    });
    let first = governor(Some(policy.clone()));
    let second = governor(Some(policy.clone()));
    let permit = first.try_admit(request()).unwrap();
    let task = permit.bind_task_context(RuntimeTaskContext::default());
    let allocation = task.reserve_working_memory(40).unwrap().unwrap();
    drop(permit);
    assert_eq!(policy.snapshot().unobserved_reserved_bytes, 100);
    assert!(second
        .try_admit(RuntimeWorkRequest::background_maintenance(1))
        .is_err());
    drop(allocation);
    assert_eq!(policy.snapshot().unobserved_reserved_bytes, 0);
    drop(second.try_admit(request()).unwrap());
    assert_eq!(first.snapshot().admitted_memory_bytes, 0);
    assert_eq!(second.snapshot().admitted_memory_bytes, 0);
    assert_eq!(policy.snapshot().unobserved_reserved_bytes, 0);
}

#[test]
fn merging_compatible_leases_refunds_only_destroyed_permit_payload() {
    let governor = governor(None);
    let permit = governor.try_admit(request()).unwrap();
    let task = permit.bind_task_context(RuntimeTaskContext::default());
    let mut first = task.reserve_working_memory(40).unwrap().unwrap();
    let second = task.reserve_working_memory(12).unwrap().unwrap();
    assert!(task.reserve_working_memory(1).is_err());
    first.merge(second).unwrap();
    assert_eq!(first.bytes(), 52);
    // Two payloads previously filled the 100-byte ledger. Exactly one
    // redundant payload died; another zero-byte lease must fit exactly.
    let replacement = task.reserve_working_memory(0).unwrap().unwrap();
    assert!(task.reserve_working_memory(1).is_err());
    assert_eq!(governor.snapshot().admissions, 1);
    drop(permit);
    assert_eq!(governor.snapshot().active_cpu_slots, 0);
    assert_eq!(governor.snapshot().active_background_tasks, 0);
    assert_eq!(governor.snapshot().admitted_memory_bytes, 100);
    drop(replacement);
    assert_eq!(governor.snapshot().admitted_memory_bytes, 100);
    drop(first);
    assert_eq!(governor.snapshot().admitted_memory_bytes, 0);
}

#[test]
fn merging_distinct_controllers_returns_incoming_ownership_without_refunds() {
    let left = governor(None);
    let right = governor(None);
    let left_permit = left.try_admit(request()).unwrap();
    let right_permit = right.try_admit(request()).unwrap();
    let left_task = left_permit.bind_task_context(RuntimeTaskContext::default());
    let right_task = right_permit.bind_task_context(RuntimeTaskContext::default());
    let mut first = left_task.reserve_working_memory(40).unwrap().unwrap();
    let second = right_task.reserve_working_memory(12).unwrap().unwrap();
    let returned = first.merge(second).unwrap_err();
    assert_eq!(first.bytes(), 40);
    assert_eq!(returned.bytes(), 12);
    let left_remainder = left_task.reserve_working_memory(12).unwrap().unwrap();
    let right_remainder = right_task.reserve_working_memory(40).unwrap().unwrap();
    assert!(left_task.reserve_working_memory(1).is_err());
    assert!(right_task.reserve_working_memory(1).is_err());
    drop((first, returned, left_remainder, right_remainder));
    drop((left_permit, right_permit));
    assert_eq!(left.snapshot().admitted_memory_bytes, 0);
    assert_eq!(right.snapshot().admitted_memory_bytes, 0);
}

#[test]
fn unsupported_merge_preserves_custom_controller_and_governor_ownership() {
    #[derive(Debug)]
    struct CustomLease;
    impl RuntimeMemoryPermit for CustomLease {
        fn bytes(&self) -> u64 {
            7
        }
    }
    let governor = governor(None);
    let permit = governor.try_admit(request()).unwrap();
    let task = permit.bind_task_context(RuntimeTaskContext::default());
    let mut first = task.reserve_working_memory(40).unwrap().unwrap();
    let custom = first.merge(Box::new(CustomLease)).unwrap_err();
    assert_eq!(custom.bytes(), 7);
    assert_eq!(first.bytes(), 40);
    let mut custom = custom;
    let returned = custom.merge(first).unwrap_err();
    assert_eq!(returned.bytes(), 40);
    assert_eq!(custom.bytes(), 7);
    let remainder = task.reserve_working_memory(12).unwrap().unwrap();
    assert!(task.reserve_working_memory(1).is_err());
    drop((returned, remainder, custom, permit));
    assert_eq!(governor.snapshot().admitted_memory_bytes, 0);
}

#[test]
fn merging_after_task_closure_preserves_owner_until_combined_backing_closes() {
    let governor = governor(None);
    let permit = governor.try_admit(request()).unwrap();
    let task = permit.bind_task_context(RuntimeTaskContext::default());
    let mut first = task.reserve_working_memory(40).unwrap().unwrap();
    let second = task.reserve_working_memory(12).unwrap().unwrap();
    drop(permit);
    first.merge(second).unwrap();
    assert_eq!(first.bytes(), 52);
    let snapshot = governor.snapshot();
    assert_eq!(snapshot.active_cpu_slots, 0);
    assert_eq!(snapshot.active_background_tasks, 0);
    assert_eq!(snapshot.admitted_memory_bytes, 100);
    assert!(matches!(
        task.reserve_working_memory(1),
        Err(RuntimeMemoryError::Closed)
    ));
    drop(first);
    assert_eq!(governor.snapshot().admitted_memory_bytes, 0);
}

/// #2163: a reserved-mode lease shrinks its charge for a memory pool, and
/// the lock-free pooled-admission signal follows refusals, `Critical`
/// pressure and the owner's closure.
#[test]
fn shrunk_leases_refund_and_pooled_admission_tracks_refusal_pressure_and_closure() {
    let governor = governor(None);
    let permit = governor.try_admit(request()).unwrap();
    let task = permit.bind_task_context(RuntimeTaskContext::default());
    let controller = task.memory_controller().unwrap().clone();
    let mut first = task.reserve_working_memory(40).unwrap().unwrap();
    let epoch = controller.pooled_admission().unwrap();
    assert!(task.reserve_working_memory(40).is_err());
    let refused = controller.pooled_admission().unwrap();
    assert!(refused > epoch);
    assert!(!first.shrink_to(41));
    assert!(first.shrink_to(0));
    assert_eq!(first.bytes(), 0);
    let second = task.reserve_working_memory(40).unwrap().unwrap();
    assert_eq!(controller.pooled_admission(), Some(refused));

    let host = |available| {
        RuntimeResourceSnapshot::from_parts(
            RuntimeResourceBudget::from_limits(NonZeroUsize::MIN, None, None),
            RuntimeMemorySnapshot::from_limits(Some(1 << 30), Some(available), None, None, None),
        )
    };
    governor.update_resources(host(64 << 20));
    assert_eq!(controller.pooled_admission(), None);
    governor.update_resources(host(1 << 30));
    let normal = controller.pooled_admission().unwrap();
    assert!(normal > refused);

    drop((first, second));
    drop(permit);
    assert_eq!(controller.pooled_admission(), None);
    drop((task, controller));
    assert_eq!(governor.snapshot().admitted_memory_bytes, 0);
}

#[test]
fn caller_permit_reserved_controller_enforces_cumulative_limit_without_double_charging() {
    let governor = governor(None);
    let permit = governor
        .try_admit(RuntimeWorkRequest::foreground_query(100, 0))
        .unwrap();
    let task = permit.bind_task_context(RuntimeTaskContext::default());
    assert!(task.memory_controller().is_none());
    assert_eq!(governor.snapshot().admitted_memory_bytes, 100);

    let controller = task.target_reserved_memory_controller(100).unwrap();
    let initial_epoch = controller.pooled_admission().unwrap();
    // Critical pressure must not shed Foreground caller-permit charges.
    mutex_lock(&governor.inner.state).resources.memory.pressure = RuntimeMemoryPressure::Critical;
    assert!(controller.pooled_admission().is_some());
    let mut first = controller.reserve(40, 100).unwrap();
    assert_eq!(governor.snapshot().admitted_memory_bytes, 100);
    let second = controller.reserve(12, 100).unwrap();
    assert_eq!(governor.snapshot().admitted_memory_bytes, 100);
    // Cumulative limit is enforced and notifies the governor's refusal epoch.
    assert!(matches!(
        controller.reserve(1, 100),
        Err(RuntimeMemoryError::ReservationExceeded {
            available_bytes: 0,
            ..
        })
    ));
    assert!(controller.pooled_admission().unwrap() > initial_epoch);

    // Merge and shrink refund properly without touching admitted_memory_bytes.
    first.merge(second).unwrap();
    assert_eq!(first.bytes(), 52);
    assert!(first.shrink_to(20));
    let third = controller.reserve(32, 100).unwrap();
    assert_eq!(governor.snapshot().admitted_memory_bytes, 100);
    assert_eq!(governor.snapshot().admissions, 1);

    drop((first, third, controller, task));
    assert_eq!(governor.snapshot().admitted_memory_bytes, 100);
    drop(permit);
    assert_eq!(governor.snapshot().admitted_memory_bytes, 0);
}
