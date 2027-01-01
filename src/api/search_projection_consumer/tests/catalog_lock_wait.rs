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
        crate::api::search_projection_consumer::ConsumerProducer {
            projector: hawdb_search::consumer::RegisteredConsumerProjector::HostMapping,
            limits: Default::default(),
        },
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

/// Every non-create/open consumer operation honors a short caller deadline
/// when the branch catalog metadata lock stays held (#2105), instead of
/// falling back to a fresh 5 s default wait.
#[test]
fn remaining_consumer_operations_honor_short_catalog_lock_deadline() {
    let fixture = Fixture::new();
    let mut db = fixture.database();
    append(&mut db, 1);
    let mut consumer = db
        .create_search_projection_consumer(
            id("ops"),
            fixture.0.join("ops"),
            options(100),
            initialize,
        )
        .unwrap();
    append(&mut db, 2);
    // Catch up once so there is a retired generation directory for cleanup /
    // retry_cleanup to inspect under the catalog metadata lock.
    db.catch_up_search_projection_consumer(&mut consumer, 10, 10, 1, |_, _| Ok(Default::default()))
        .unwrap();
    append(&mut db, 3);
    let held = hold_catalog(&fixture);
    let wait = Duration::from_millis(150);

    let assert_short_busy = |label: &str, started: Instant, error: HawDBError| {
        let elapsed = started.elapsed();
        assert!(
            matches!(
                error,
                HawDBError::BranchBusy {
                    resource: "branch catalog metadata",
                    waited: Some(_),
                    ..
                }
            ),
            "{label}: expected BranchBusy, got {error:?}"
        );
        assert!(
            elapsed < Duration::from_secs(2),
            "{label}: waited {elapsed:?} instead of honoring {wait:?}"
        );
    };

    // begin_search_projection_consumer_catch_up passes config.task directly.
    let started = Instant::now();
    let err = db
        .begin_search_projection_consumer_catch_up(
            &consumer,
            ProjectionConsumerCatchUpConfig {
                task: RuntimeTaskContext::default().with_admission_wait(wait),
                ..super::covered::config()
            },
            |_, _, _| Ok(crate::ProjectionMappingStatus::Done),
        )
        .err()
        .expect("begin catch-up should fail busy");
    match err {
        ProjectionConsumerCatchUpError::Consumer(Error::Database(db_err)) => {
            assert_short_busy("begin_catch_up", started, db_err);
        }
        other => panic!("begin_catch_up: unexpected error {other:?}"),
    }

    // Defined relationship consumers enter below the ordinary catch-up wrapper.
    let started = Instant::now();
    let err = db
        .begin_search_projection_consumer_catch_up_with_relationship_domains(
            &consumer,
            ProjectionConsumerCatchUpConfig {
                task: RuntimeTaskContext::default().with_admission_wait(wait),
                ..super::covered::config()
            },
            |_, _, _| Ok(crate::ProjectionMappingStatus::Done),
            crate::ProjectionSourceScope::Database,
            &["WORKS_AT".to_owned()],
        )
        .err()
        .expect("relationship catch-up should fail busy");
    match err {
        ProjectionConsumerCatchUpError::Consumer(Error::Database(db_err)) => {
            assert_short_busy("relationship_catch_up", started, db_err);
        }
        other => panic!("relationship_catch_up: unexpected error {other:?}"),
    }

    // Operations without a task parameter inherit the active caller scope.
    let scoped = |label: &str, f: &mut dyn FnMut() -> SearchProjectionConsumerResult<()>| {
        let task = RuntimeTaskContext::default().with_admission_wait(wait);
        let started = Instant::now();
        let err = match hawdb_storage::branch_project::with_catalog_lock_wait(Some(&task), f) {
            Err(err) => err,
            Ok(()) => panic!("{label}: expected BranchBusy, got Ok(())"),
        };
        let Error::Database(db_err) = err else {
            panic!("{label}: expected database error, got {err:?}");
        };
        assert_short_busy(label, started, db_err);
    };

    scoped("catch_up", &mut || {
        db.catch_up_search_projection_consumer(&mut consumer, 10, 10, 1, |_, _| {
            Ok(Default::default())
        })
        .map(|_| ())
    });
    scoped("renew", &mut || {
        db.renew_search_projection_consumer(&consumer).map(|_| ())
    });
    let cleanup_task = RuntimeTaskContext::default().with_admission_wait(wait);
    let started = Instant::now();
    let report = hawdb_storage::branch_project::with_catalog_lock_wait(Some(&cleanup_task), || {
        db.cleanup_search_projection_consumer(
            &consumer,
            &hawdb_search::consumer::ConsumerCleanupOptions::default(),
        )
    })
    .expect("cleanup reports busy generations in its report");
    let elapsed = started.elapsed();
    assert!(
        report.busy_generations >= 1 && report.failed_generations == 0 && report.retry_required,
        "cleanup: expected busy report, got {report:?}"
    );
    assert!(
        elapsed < Duration::from_secs(2),
        "cleanup: waited {elapsed:?} instead of honoring {wait:?}"
    );
    let retry_task = RuntimeTaskContext::default().with_admission_wait(wait);
    let started = Instant::now();
    let report = hawdb_storage::branch_project::with_catalog_lock_wait(Some(&retry_task), || {
        db.retry_search_projection_consumer_cleanup(
            &id("ops"),
            fixture.0.join("ops"),
            &hawdb_search::consumer::ConsumerCleanupOptions::default(),
        )
    })
    .expect("retry_cleanup reports busy generations in its report");
    let elapsed = started.elapsed();
    assert!(
        report.busy_generations >= 1 && report.failed_generations == 0 && report.retry_required,
        "retry_cleanup: expected busy report, got {report:?}"
    );
    assert!(
        elapsed < Duration::from_secs(2),
        "retry_cleanup: waited {elapsed:?} instead of honoring {wait:?}"
    );
    scoped("unregister", &mut || {
        db.unregister_search_projection_consumer(&id("ops"))
    });
    scoped("open_or_create", &mut || {
        db.open_or_create_search_projection_consumer(
            id("ops2"),
            fixture.0.join("ops2"),
            options(100),
            initialize,
        )
        .map(|_| ())
    });
    scoped("resolve", &mut || {
        db.resolve_search_projection_consumer_publication(&mut consumer)
    });

    drop(held);
}

#[test]
fn catch_up_error_preserves_runtime_task_stopped() {
    use crate::ProjectionConsumerCatchUpError;
    use hawdb_core::RuntimeCancellationReason;

    for reason in [
        RuntimeCancellationReason::Cancelled,
        RuntimeCancellationReason::DeadlineExceeded,
    ] {
        let from_hawdb =
            ProjectionConsumerCatchUpError::from(HawDBError::RuntimeTaskStopped(reason));
        assert!(
            matches!(from_hawdb, ProjectionConsumerCatchUpError::Stopped(actual) if actual == reason),
            "From<HawDBError> lost Stopped({reason:?}): {from_hawdb:?}"
        );
        let from_consumer = ProjectionConsumerCatchUpError::from(Error::Database(
            HawDBError::RuntimeTaskStopped(reason),
        ));
        assert!(
            matches!(from_consumer, ProjectionConsumerCatchUpError::Stopped(actual) if actual == reason),
            "From<SearchProjectionConsumerError> lost Stopped({reason:?}): {from_consumer:?}"
        );
    }
}
