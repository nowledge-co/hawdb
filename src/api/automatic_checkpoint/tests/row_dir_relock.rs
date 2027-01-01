// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

use super::*;

/// The owner releases its lock after a row-directory migration probe. A `stop`
/// that notifies in that window must not leave the owner waiting forever.
#[test]
fn stop_while_the_owner_is_unlocked_after_a_migration_probe_returns() {
    let fixture = Fixture::new();
    let mut catalog = Catalog::default();
    let store = GraphStore::open(&fixture.0, &mut catalog).unwrap();
    let control = Arc::new(Control::default());
    let (paused, observed) = std::sync::mpsc::channel();
    let (resume, resumed) = std::sync::mpsc::channel();
    control.lock().unwrap().row_dir_relock_probe = Some(Arc::new(OwnerPauseProbe {
        paused,
        resume: Mutex::new(resumed),
    }));
    let mut owner = Owner::start(
        control.clone(),
        &store,
        &catalog,
        Arc::new(Mutex::new(ReaderPins::default())),
        &DatabaseConfig::default(),
        LocalQosScheduler::new(hawdb_qos::LocalQosPolicy::default()),
        None,
    )
    .unwrap()
    .unwrap();
    observed.recv_timeout(Duration::from_secs(15)).unwrap();
    let (stopped, wait) = std::sync::mpsc::channel();
    let stopper = std::thread::spawn(move || {
        owner.stop();
        stopped.send(()).unwrap();
    });
    let deadline = Instant::now() + Duration::from_secs(15);
    while !control
        .state
        .lock()
        .unwrap_or_else(|error| error.into_inner())
        .stopping
    {
        assert!(Instant::now() < deadline, "stop did not start");
        std::thread::yield_now();
    }
    resume.send(()).unwrap();
    wait.recv_timeout(Duration::from_secs(15))
        .expect("stop hung on a lost wakeup");
    stopper.join().unwrap();
}

/// Runs `check` with an owner over a legacy store whose checkpoints are held
/// back by a memory backoff of `backoff`.
fn with_backed_off_legacy_owner(backoff: Duration, check: impl FnOnce(&Control, Instant)) {
    let fixture = Fixture::new();
    let mut builder = crate::physical_bulk_import::PhysicalBulkImportBuilder::new(
        &fixture.0,
        crate::physical_bulk_import::PhysicalBulkImportOptions::default(),
    )
    .with_legacy_flat_row_directory_for_test();
    builder
        .execute_sql_ddl("CREATE TABLE items (id BIGINT PRIMARY KEY NOT NULL)")
        .unwrap();
    let (mut relational, graph, sealer) = builder.into_writers().unwrap();
    let mut table = relational.begin_table("items").unwrap();
    table
        .push_row(vec![hawdb_storage::relational::RelationalValue::BigInt(1)])
        .unwrap();
    table.finish().unwrap();
    sealer
        .seal(relational.finish().unwrap(), graph.finish().unwrap())
        .unwrap();
    // Holds the legacy store without a background owner of its own.
    let db = Database::open_with_config(
        &fixture.0,
        DatabaseConfig {
            runtime_capabilities: hawdb_core::RuntimeCapabilities::mobile_embedded(),
            ..DatabaseConfig::default()
        },
    )
    .unwrap();
    let runtime = db.runtime.get().unwrap();
    let control = Arc::new(Control::default());
    let retry_at = Instant::now() + backoff;
    control.lock().unwrap().memory_stall.retry_at = Some(retry_at);
    let mut owner = Owner::start(
        control.clone(),
        &runtime.store,
        &runtime.catalog,
        Arc::new(Mutex::new(ReaderPins::default())),
        &DatabaseConfig {
            automatic_checkpoint_max_age: Duration::from_secs(3600),
            ..DatabaseConfig::default()
        },
        LocalQosScheduler::new(hawdb_qos::LocalQosPolicy::default()),
        None,
    )
    .unwrap()
    .unwrap();
    // On a slow host a short backoff can expire first, and the cutover then
    // completes before it is observed as due.
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        {
            let state = control.lock().unwrap();
            if state.row_dir_cutover_due || state.report.completed_checkpoints != 0 {
                break;
            }
        }
        assert!(Instant::now() < deadline, "migration did not become ready");
        std::thread::sleep(Duration::from_millis(1));
    }
    check(&control, retry_at);
    owner.stop();
}

/// A staged migration whose cutover is deferred by a memory backoff has nothing
/// left to probe. The owner must wait, not reopen the staging area in a loop.
#[test]
fn deferred_cutover_waits_instead_of_probing_the_migration_again() {
    with_backed_off_legacy_owner(Duration::from_secs(600), |control, _| {
        std::thread::sleep(Duration::from_millis(100));
        let probes = control.lock().unwrap().row_dir_probes;
        // One ordinary wake, as a commit would deliver.
        control.notify_all();
        std::thread::sleep(Duration::from_millis(200));
        assert_eq!(
            control.lock().unwrap().row_dir_probes,
            probes,
            "a deferred cutover kept probing"
        );
    });
}

/// With no write and no wake, the owner's own timer must run the deferred
/// cutover once the backoff expires.
#[test]
fn deferred_cutover_runs_when_the_backoff_expires_without_a_wake() {
    // Staging has to finish inside the backoff for the run to prove anything;
    // lengthen it and start over on a host too slow for that.
    for backoff in [2, 8, 20].map(Duration::from_secs) {
        let mut conclusive = false;
        with_backed_off_legacy_owner(backoff, |control, retry_at| {
            let completed = control.lock().unwrap().report.completed_checkpoints;
            if Instant::now() >= retry_at {
                return;
            }
            assert_eq!(completed, 0, "cutover ignored the backoff");
            let deadline = retry_at + Duration::from_secs(30);
            while control.lock().unwrap().report.completed_checkpoints == 0 {
                assert!(Instant::now() < deadline, "the deferred cutover never ran");
                std::thread::sleep(Duration::from_millis(5));
            }
            assert!(Instant::now() >= retry_at, "cutover ignored the backoff");
            conclusive = true;
        });
        if conclusive {
            return;
        }
    }
    panic!("staging never finished inside the backoff");
}
