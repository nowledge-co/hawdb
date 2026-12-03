// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

//! A registry operation that finds the branch catalog metadata lock held, as
//! the automatic checkpoint owner holds it while it publishes, waits for it
//! within the caller's wait deadline (5 s when it sets none) instead of
//! refusing at once; an expired wait is the retryable `BranchBusy` with how
//! long it waited, and a stopped task gets its own error (#2072).

use super::*;
use hawdb_storage::branch_catalog::CatalogMetadataLease;
use std::time::{Duration, Instant};

/// Holds the project's catalog metadata lock, as a publishing owner does.
fn hold_catalog(fixture: &Fixture) -> CatalogMetadataLease {
    CatalogMetadataLease::acquire(&fixture.0.join("database/branches")).unwrap()
}

/// Creates the `name` consumer under `task`, as the public entry points do.
fn create_with_task(
    db: &mut Database,
    fixture: &Fixture,
    name: &str,
    task: RuntimeTaskContext,
) -> SearchProjectionConsumerResult<SearchProjectionConsumer> {
    db.create_consumer_with_initializer::<MAX_CONSUMERS, _>(
        id(name),
        &fixture.0.join(name),
        options(100),
        task,
        hawdb_search::consumer::RegisteredConsumerProjector::HostMapping,
        |snapshot, index, _permit| initialize(snapshot, index),
    )
}

/// The lock is released while the creation waits for it: the creation
/// completes instead of returning `BranchBusy` (before #2072 it refused at
/// once).
#[test]
fn consumer_creation_waits_for_a_briefly_held_catalog_lock() {
    let fixture = Fixture::new();
    let mut db = fixture.database();
    append(&mut db, 1);
    let held = hold_catalog(&fixture);
    let consumer = std::thread::scope(|scope| {
        let creation = scope.spawn(|| {
            db.create_search_projection_consumer(
                id("waits"),
                fixture.0.join("waits"),
                options(100),
                initialize,
            )
        });
        // Holding the lock for a while is the condition under test. The
        // creation's default 5 s bound covers this hold with ample margin.
        std::thread::sleep(Duration::from_millis(200));
        drop(held);
        creation.join().unwrap()
    })
    .unwrap_or_else(|error| panic!("consumer creation failed: {error}"));
    assert_eq!(consumer.id().as_str(), "waits");
}

/// The lock stays held past the caller's explicit wait deadline: the
/// creation returns the retryable `BranchBusy` with the time it waited, and
/// nothing is registered.
#[test]
fn consumer_creation_returns_busy_with_its_wait_after_the_caller_deadline() {
    let fixture = Fixture::new();
    let mut db = fixture.database();
    append(&mut db, 1);
    let held = hold_catalog(&fixture);
    let wait = Duration::from_millis(300);
    let started = Instant::now();
    let task = RuntimeTaskContext::default().with_admission_wait(wait);
    let error = create_with_task(&mut db, &fixture, "expires", task).unwrap_err();
    let elapsed = started.elapsed();
    let Error::Database(error) = error else {
        panic!("expected a database error: {error:?}");
    };
    let HawDBError::BranchBusy {
        resource, waited, ..
    } = &error
    else {
        panic!("expected BranchBusy: {error:?}");
    };
    assert_eq!(*resource, "branch catalog metadata");
    let waited = waited.expect("a refusal after waiting reports its wait");
    assert!(waited <= elapsed, "{waited:?} > {elapsed:?}");
    // The wait ran to the caller's deadline, measured from before the call.
    assert!(elapsed >= wait, "{elapsed:?}");
    assert!(error.is_retryable());
    assert!(
        error
            .to_string()
            .starts_with("branch is busy: branch catalog metadata, after "),
        "{error}"
    );
    drop(held);
    // Nothing was registered: the same id can still be created.
    create_with_task(&mut db, &fixture, "expires", RuntimeTaskContext::default()).unwrap();
}

/// A task cancelled while it waits for the lock stops with its own
/// cancellation, not `BranchBusy`.
#[test]
fn consumer_creation_cancelled_while_waiting_for_the_catalog_lock_stops() {
    let fixture = Fixture::new();
    let mut db = fixture.database();
    append(&mut db, 1);
    let held = hold_catalog(&fixture);
    // A long explicit deadline: only the cancellation can end this wait.
    let task = RuntimeTaskContext::new(
        hawdb_core::RuntimeCancellationToken::new(),
        Some(Instant::now() + Duration::from_secs(600)),
    );
    let cancellation = task.cancellation().clone();
    let error = std::thread::scope(|scope| {
        let creation = scope.spawn(|| create_with_task(&mut db, &fixture, "cancelled", task));
        std::thread::sleep(Duration::from_millis(200));
        cancellation.cancel();
        creation.join().unwrap().unwrap_err()
    });
    drop(held);
    assert!(
        matches!(
            error,
            Error::Database(HawDBError::RuntimeTaskStopped(
                hawdb_core::RuntimeCancellationReason::Cancelled
            ))
        ),
        "{error:?}"
    );
}
