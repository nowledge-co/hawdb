// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

//! A Consumer publication queues for the background slot that short
//! background maintenance (the automatic checkpoint) holds, instead of
//! refusing at once; an expired wait is the typed retryable refusal.

use super::*;
use hawdb_qos::{
    IoConcurrencyBudget, RuntimeGovernor, RuntimeGovernorConfig, RuntimeMemorySnapshot,
    RuntimePermit, RuntimeResourceBudget, RuntimeResourceSnapshot, RuntimeWorkRequest,
};
use std::num::NonZeroUsize;
use std::time::{Duration, Instant};

/// A database with a consumer, bound to a two-CPU governor with ample memory,
/// and its automatic checkpoint owner suspended so only the test holds
/// background slots.
fn database_with_consumer(
    fixture: &Fixture,
) -> (
    Database,
    SearchProjectionConsumer,
    RuntimeGovernor,
    impl Sized,
) {
    let mut db = fixture.database();
    let suspension = db.runtime.suspend_automatic_checkpoint().unwrap();
    if let Some(suspension) = &suspension {
        suspension.wait_idle().unwrap();
    }
    let governor = RuntimeGovernor::new(
        RuntimeGovernorConfig::shared_host(),
        RuntimeResourceSnapshot::from_parts(
            RuntimeResourceBudget::from_limits(NonZeroUsize::new(2).unwrap(), None, None),
            RuntimeMemorySnapshot::from_limits(Some(4 << 30), Some(4 << 30), None, None, None),
        ),
        IoConcurrencyBudget::new(2, 2),
    );
    db.set_runtime_governor(governor.clone());
    append(&mut db, 1);
    let consumer = db
        .create_search_projection_consumer(
            id("admission"),
            fixture.0.join("projection"),
            options(100),
            initialize,
        )
        .unwrap();
    (db, consumer, governor, suspension)
}

/// Takes every background task slot, as a long background maintenance pass
/// would.
fn saturate_background(governor: &RuntimeGovernor) -> Vec<RuntimePermit> {
    let mut held = Vec::new();
    loop {
        match governor.try_admit(RuntimeWorkRequest::background_maintenance(1)) {
            Ok(permit) => held.push(permit),
            Err(error) => {
                assert_eq!(
                    error.code,
                    hawdb_qos::RuntimeAdmissionCode::BackgroundTaskSaturated
                );
                assert!(error.retryable);
                assert!(!held.is_empty());
                return held;
            }
        }
    }
}

#[test]
fn publication_waits_for_a_briefly_held_background_slot() {
    let fixture = Fixture::new();
    let (mut db, mut consumer, governor, _suspension) = database_with_consumer(&fixture);
    let held = saturate_background(&governor);
    let released = std::thread::spawn(move || {
        std::thread::sleep(Duration::from_millis(200));
        drop(held);
    });
    let started = Instant::now();
    db.resolve_search_projection_consumer_publication(&mut consumer)
        .unwrap();
    assert!(started.elapsed() >= Duration::from_millis(150));
    released.join().unwrap();
    assert!(governor.snapshot().admission_waits >= 1);
}

#[test]
fn publication_held_past_its_wait_is_a_typed_retryable_refusal() {
    let fixture = Fixture::new();
    let (mut db, _consumer, governor, _suspension) = database_with_consumer(&fixture);
    let _held = saturate_background(&governor);
    let task = RuntimeTaskContext::default().with_admission_wait(Duration::from_millis(100));
    let started = Instant::now();
    let error = db
        .consumer_publication_permit_for_task(64 << 20, 0, &task)
        .unwrap_err();
    assert!(started.elapsed() >= Duration::from_millis(100));
    let HawDBError::RuntimeAdmissionRefused(refusal) = &error else {
        panic!("expected a typed admission refusal, got {error:?}");
    };
    assert_eq!(refusal.code, "background_task_saturated");
    assert!(refusal.retryable);
    assert!(refusal.waited.is_some());
    assert!(error.is_retryable());
}

#[test]
fn cancelled_publication_wait_is_a_task_stop() {
    let fixture = Fixture::new();
    let (mut db, _consumer, governor, _suspension) = database_with_consumer(&fixture);
    let _held = saturate_background(&governor);
    let task = RuntimeTaskContext::default().with_admission_wait(Duration::from_secs(60));
    let cancellation = task.cancellation().clone();
    let cancel = std::thread::spawn(move || {
        std::thread::sleep(Duration::from_millis(100));
        cancellation.cancel();
    });
    let error = db
        .consumer_publication_permit_for_task(64 << 20, 0, &task)
        .unwrap_err();
    cancel.join().unwrap();
    assert!(matches!(
        error,
        HawDBError::RuntimeTaskStopped(hawdb_core::RuntimeCancellationReason::Cancelled)
    ));
}

#[test]
fn explicit_refuse_policy_refuses_a_held_background_slot_at_once() {
    let fixture = Fixture::new();
    let (mut db, _consumer, governor, _suspension) = database_with_consumer(&fixture);
    let _held = saturate_background(&governor);
    let task = RuntimeTaskContext::default()
        .with_admission_wait_policy(hawdb_core::RuntimeAdmissionWait::Refuse);
    let started = Instant::now();
    let error = db
        .consumer_publication_permit_for_task(64 << 20, 0, &task)
        .unwrap_err();
    assert!(started.elapsed() < Duration::from_millis(500));
    let HawDBError::RuntimeAdmissionRefused(refusal) = &error else {
        panic!("expected a typed admission refusal, got {error:?}");
    };
    assert_eq!(refusal.code, "background_task_saturated");
    assert!(refusal.retryable);
    assert_eq!(refusal.waited, None);
}
