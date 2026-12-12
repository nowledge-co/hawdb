// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

use super::*;
use crate::{
    IoConcurrencyBudget, ProcessMemoryCapabilities, ProcessMemoryPolicy, ProcessMemoryPolicyConfig,
    ProcessMemorySnapshot, RuntimeGovernorConfig, RuntimeMemorySnapshot, RuntimeResourceBudget,
    RuntimeResourceSnapshot, RuntimeWorkRequest,
};

fn n(bytes: u64) -> NonZeroU64 {
    NonZeroU64::new(bytes).unwrap()
}

fn setup() -> (ElasticMemoryPool, RuntimeGovernor, ProcessMemoryPolicy) {
    let policy = ProcessMemoryPolicy::new(ProcessMemoryPolicyConfig::new(n(100)));
    policy.update(ProcessMemorySnapshot {
        capabilities: ProcessMemoryCapabilities {
            resident_memory: true,
            ..Default::default()
        },
        resident_bytes: 0,
        peak_resident_bytes: 0,
        total_page_faults: None,
        minor_page_faults: None,
        major_page_faults: None,
    });
    let governor = RuntimeGovernor::new_with_process_memory_policy(
        RuntimeGovernorConfig {
            memory_budget_bytes: Some(100),
            ..RuntimeGovernorConfig::shared_host()
        },
        RuntimeResourceSnapshot::from_parts(
            RuntimeResourceBudget::from_limits(NonZeroUsize::new(4).unwrap(), None, None),
            RuntimeMemorySnapshot::from_limits(Some(1 << 30), Some(1 << 30), None, None, None),
        ),
        IoConcurrencyBudget::new(4, 1),
        policy.clone(),
    );
    let pool = ElasticMemoryPool::new_governed(
        governor.clone(),
        n(100),
        n(1),
        NonZeroUsize::new(4).unwrap(),
    )
    .unwrap();
    (pool, governor, policy)
}

#[test]
fn governed_grants_charge_once_and_outlive_execution() {
    let (pool, governor, policy) = setup();
    assert_eq!(governor.snapshot().admitted_memory_bytes, 0);
    let owner = pool
        .request(ElasticMemoryPolicy::new(n(10), n(20), n(100)).unwrap())
        .unwrap()
        .try_admit()
        .unwrap()
        .unwrap();
    assert_eq!(governor.snapshot().admitted_memory_bytes, 20);
    assert_eq!(policy.snapshot().unobserved_reserved_bytes, 20);
    let execution = governor
        .try_admit(RuntimeWorkRequest::foreground_query(0, 0))
        .unwrap();
    let task = owner
        .bind_execution_context(&execution, RuntimeTaskContext::default())
        .unwrap();
    assert!(task.memory_reservation().is_none());
    let allocation = task.memory_controller().unwrap().reserve(60, 100).unwrap();
    assert_eq!(governor.snapshot().admitted_memory_bytes, 60);
    assert_eq!(policy.snapshot().unobserved_reserved_bytes, 60);
    drop((execution, owner));
    assert_eq!(governor.snapshot().active_cpu_slots, 0);
    assert_eq!(governor.snapshot().admitted_memory_bytes, 60);
    assert_eq!(pool.snapshot().retained_owners, 1);
    drop(allocation);
    assert_eq!(governor.snapshot().admitted_memory_bytes, 0);
    assert_eq!(policy.snapshot().unobserved_reserved_bytes, 0);
}

#[test]
fn elastic_execution_keeps_parent_limits_and_permit_io_without_static_memory() {
    let (pool, governor, _) = setup();
    let owner = pool
        .request(ElasticMemoryPolicy::new(n(10), n(20), n(100)).unwrap())
        .unwrap()
        .try_admit()
        .unwrap()
        .unwrap();
    let execution = governor
        .try_admit(
            RuntimeWorkRequest::foreground_query(0, 0)
                .with_cpu_slots(2)
                .with_io_wave_slots(1),
        )
        .unwrap();
    let context = RuntimeTaskContext::default().with_executor_thread_limit(NonZeroUsize::MIN);
    let task = owner
        .bind_execution_context(&execution, context.clone())
        .unwrap();
    assert_eq!(task.admitted_parallelism().get(), 2);
    assert_eq!(task.executor_thread_limit(), Some(NonZeroUsize::MIN));
    assert!(task.memory_reservation().is_none());
    let io = task.io_wave_controller().unwrap();
    let wave = io.try_acquire(NonZeroUsize::MIN, &task).unwrap();
    assert_eq!(governor.snapshot().active_foreground_io_slots, 1);
    drop(wave);
    assert_eq!(governor.snapshot().active_foreground_io_slots, 0);
    assert_eq!(governor.snapshot().admitted_memory_bytes, 20);
    context.cancellation().cancel();
    assert!(task.checkpoint().is_err());
}

#[test]
fn stale_process_sample_and_external_owners_refuse_without_leaking_grants() {
    let (pool, governor, process) = setup();
    let policy = ElasticMemoryPolicy::new(n(10), n(10), n(100)).unwrap();
    let owner = pool.request(policy).unwrap().try_admit().unwrap().unwrap();
    let outside = governor
        .reserve_retained_memory(RuntimeWorkPriority::Foreground, 80)
        .unwrap();
    assert!(matches!(
        owner.reserve(30),
        Err(ElasticMemoryError::Governor(_))
    ));
    assert_eq!(pool.snapshot().granted_bytes, 10);
    assert_eq!(governor.snapshot().admitted_memory_bytes, 90);
    assert_eq!(pool.inner.spare.load(Ordering::Acquire), 90);
    drop(outside);
    process.clear_sample();
    assert!(matches!(
        owner.reserve(20),
        Err(ElasticMemoryError::Governor(_))
    ));
    let mut pending = pool.request(policy).unwrap();
    assert!(matches!(
        pending.try_admit(),
        Err(ElasticMemoryError::Governor(_))
    ));
    assert_eq!(pool.snapshot().granted_bytes, 10);
    assert_eq!(pool.snapshot().pending_queries, 1);
    assert_eq!(pool.inner.spare.load(Ordering::Acquire), 80);
    drop((pending, owner));
    assert_eq!(governor.snapshot().admitted_memory_bytes, 0);
}

#[test]
fn unused_governed_credit_returns_without_releasing_live_allocations() {
    let (pool, governor, process) = setup();
    let owner = pool
        .request(ElasticMemoryPolicy::new(n(10), n(100), n(100)).unwrap())
        .unwrap()
        .try_admit()
        .unwrap()
        .unwrap();
    let live = owner.reserve(30).unwrap();
    assert_eq!(owner.release_unused(), 70);
    assert_eq!(governor.snapshot().admitted_memory_bytes, 30);
    assert_eq!(process.snapshot().unobserved_reserved_bytes, 30);
    drop(owner);
    assert_eq!(governor.snapshot().admitted_memory_bytes, 30);
    drop(live);
    assert_eq!(governor.snapshot().admitted_memory_bytes, 0);
}

#[test]
fn partial_rss_observation_does_not_refund_unobserved_live_backing() {
    let (pool, governor, process) = setup();
    let owner = pool
        .request(ElasticMemoryPolicy::new(n(10), n(100), n(100)).unwrap())
        .unwrap()
        .try_admit()
        .unwrap()
        .unwrap();
    let live = owner.reserve(30).unwrap();
    process.update(ProcessMemorySnapshot {
        capabilities: ProcessMemoryCapabilities {
            resident_memory: true,
            ..Default::default()
        },
        resident_bytes: 70,
        peak_resident_bytes: 70,
        total_page_faults: None,
        minor_page_faults: None,
        major_page_faults: None,
    });
    assert_eq!(process.snapshot().unobserved_reserved_bytes, 30);
    assert_eq!(owner.release_unused(), 70);
    assert_eq!(governor.snapshot().admitted_memory_bytes, 30);
    // RSS does not tell us whether the freed bytes were observed. Keep the
    // conservative backing for every live byte until its owner releases it.
    assert_eq!(process.snapshot().unobserved_reserved_bytes, 30);
    drop(owner);
    assert_eq!(process.snapshot().unobserved_reserved_bytes, 30);
    drop(live);
    assert_eq!(process.snapshot().unobserved_reserved_bytes, 0);
    assert_eq!(governor.snapshot().admitted_memory_bytes, 0);
}

#[test]
fn external_capacity_can_admit_a_floor_and_exact_growth_below_quantum() {
    let (_, governor, _) = setup();
    let outside = governor
        .reserve_retained_memory(RuntimeWorkPriority::Foreground, 70)
        .unwrap();
    let pool = ElasticMemoryPool::new_governed(
        governor.clone(),
        n(100),
        n(32),
        NonZeroUsize::new(2).unwrap(),
    )
    .unwrap();
    let query = pool
        .request(ElasticMemoryPolicy::new(n(10), n(64), n(100)).unwrap())
        .unwrap()
        .try_admit()
        .unwrap()
        .unwrap();
    assert_eq!(query.snapshot().granted_bytes, 10);
    let live = query.reserve(25).unwrap();
    assert_eq!(pool.snapshot().granted_bytes, 25);
    assert_eq!(governor.snapshot().admitted_memory_bytes, 95);
    drop((live, query, outside));
    assert_eq!(governor.snapshot().admitted_memory_bytes, 0);
}

#[test]
fn execution_binding_refuses_foreign_or_double_charged_permits() {
    let (pool, governor, _) = setup();
    let owner = pool
        .request(ElasticMemoryPolicy::new(n(10), n(10), n(100)).unwrap())
        .unwrap()
        .try_admit()
        .unwrap()
        .unwrap();
    let reserved = governor
        .try_admit(RuntimeWorkRequest::foreground_query(10, 0))
        .unwrap();
    assert!(matches!(
        owner.bind_execution_context(&reserved, RuntimeTaskContext::default()),
        Err(ElasticMemoryError::InvalidPolicy)
    ));
    drop(reserved);
    let (_, foreign, _) = setup();
    let foreign = foreign
        .try_admit(RuntimeWorkRequest::foreground_query(0, 0))
        .unwrap();
    assert!(matches!(
        owner.bind_execution_context(&foreign, RuntimeTaskContext::default()),
        Err(ElasticMemoryError::InvalidPolicy)
    ));
    assert_eq!(governor.snapshot().admitted_memory_bytes, 10);
}

#[test]
fn background_policy_keeps_the_governors_pressure_gate() {
    let (pool, governor, _) = setup();
    let mut resources = governor.snapshot().resources;
    resources.memory.pressure = crate::RuntimeMemoryPressure::Critical;
    governor.update_resources(resources);
    let policy = ElasticMemoryPolicy::new(n(10), n(10), n(100)).unwrap();
    let error = pool
        .request(policy.with_priority(RuntimeWorkPriority::Background))
        .unwrap()
        .try_admit()
        .unwrap_err();
    assert!(matches!(error, ElasticMemoryError::Governor(error)
        if error.code == crate::RuntimeAdmissionCode::MemoryPressure && error.retryable));
    assert_eq!(pool.snapshot().granted_bytes, 0);
    let foreground = pool.request(policy).unwrap().try_admit().unwrap().unwrap();
    assert_eq!(foreground.snapshot().granted_bytes, 10);
    drop(foreground);
    assert_eq!(governor.snapshot().admitted_memory_bytes, 0);
}

#[test]
fn pressure_reclaim_returns_only_slack_and_preserves_progress_floor() {
    let (pool, governor, process) = setup();
    let owner = pool
        .request(ElasticMemoryPolicy::new(n(60), n(100), n(100)).unwrap())
        .unwrap()
        .try_admit()
        .unwrap()
        .unwrap();
    let live = owner.reserve(70).unwrap();
    process.clear_sample();
    assert_eq!(owner.reclaim_unused(), 30);
    assert_eq!(governor.snapshot().admitted_memory_bytes, 70);
    drop(live);
    assert_eq!(owner.reclaim_unused(), 10);
    assert_eq!(governor.snapshot().admitted_memory_bytes, 60);
    drop(owner);
    assert_eq!(governor.snapshot().admitted_memory_bytes, 0);
}

#[test]
fn refused_governor_admission_refunds_bypass_allowance() {
    let (pool, governor, _) = setup();
    let active = pool
        .request(ElasticMemoryPolicy::new(n(80), n(80), n(80)).unwrap())
        .unwrap()
        .try_admit()
        .unwrap()
        .unwrap();
    let mut head = pool
        .request(ElasticMemoryPolicy::new(n(60), n(60), n(60)).unwrap())
        .unwrap();
    assert!(head.try_admit().unwrap().is_none());
    let outside = governor
        .reserve_retained_memory(RuntimeWorkPriority::Foreground, 15)
        .unwrap();
    let mut small = pool
        .request(ElasticMemoryPolicy::new(n(10), n(10), n(10)).unwrap())
        .unwrap();
    for _ in 0..5 {
        assert!(matches!(
            small.try_admit(),
            Err(ElasticMemoryError::Governor(_))
        ));
        assert_eq!(pool.snapshot().granted_bytes, 80);
    }
    drop(outside);
    let bypass = small.try_admit().unwrap().unwrap();
    assert_eq!(pool.snapshot().granted_bytes, 90);
    drop((bypass, active));
    let oldest = head.try_admit().unwrap().unwrap();
    drop(oldest);
    assert_eq!(governor.snapshot().admitted_memory_bytes, 0);
}

#[test]
fn governed_phase_refusal_rolls_back_and_success_charges_only_once() {
    let (pool, governor, process) = setup();
    let owner = pool
        .request(ElasticMemoryPolicy::new(n(10), n(20), n(100)).unwrap())
        .unwrap()
        .try_admit()
        .unwrap()
        .unwrap();
    let external = governor
        .reserve_retained_memory(RuntimeWorkPriority::Foreground, 60)
        .unwrap();
    assert!(matches!(
        owner.enter_phase(n(50)),
        Err(ElasticMemoryError::Governor(_))
    ));
    assert_eq!(owner.snapshot().granted_bytes, 20);
    assert_eq!(owner.memory_events().governor_refusals, 1);
    assert_eq!(owner.memory_events().phase_refusals, 1);
    assert_eq!(owner.memory_events().recovered_retries, 0);
    assert_eq!(governor.snapshot().admitted_memory_bytes, 80);
    assert_eq!(process.snapshot().unobserved_reserved_bytes, 80);
    drop(external);
    let phase = owner.enter_phase(n(50)).unwrap();
    let allocation = owner.reserve(50).unwrap();
    assert_eq!(governor.snapshot().admitted_memory_bytes, 60);
    assert_eq!(process.snapshot().unobserved_reserved_bytes, 60);
    drop(phase);
    assert_eq!(governor.snapshot().admitted_memory_bytes, 50);
    drop((allocation, owner));
    assert_eq!(governor.snapshot().admitted_memory_bytes, 0);
    assert_eq!(process.snapshot().unobserved_reserved_bytes, 0);
}
