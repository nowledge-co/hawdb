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
