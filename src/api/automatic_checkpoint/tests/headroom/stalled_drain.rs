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

/// A drain that cannot converge (#2163): the prepared candidate's catch-up is
/// held back by a test probe while one writer commits as fast as it can. The
/// writer reaches the capacity fence and waits there, never past it: the
/// out-of-core delta stays below the defer threshold, so below the hard
/// limit. While the drain reports progress the writer keeps waiting beyond
/// the first wait limit; once progress stops for a whole limit the writer
/// gets the retryable busy result, with nothing of its commit applied. The
/// report names the limit that fenced it and the backlog. Released, the
/// drain publishes and the writer's retry commits.
#[test]
fn stalled_drain_keeps_writers_below_the_limit_and_refuses_them_busy() {
    let fixture = Fixture::new();
    let (mut db, suspension, mut next) = seeded(&fixture);
    let limit = db
        .runtime
        .peek()
        .unwrap()
        .store
        .checkpoint_debt_snapshot()
        .unwrap()
        .max_delta_bytes
        .unwrap();
    let control = db.runtime.checkpoint_control_for_test();
    let (probe, paused, resume) = pause();
    let (waiting, fenced) = mpsc::channel();
    {
        let mut state = control.lock().unwrap();
        state.catch_up_probe = Some(probe);
        state.frontend_wait_probe = Some(waiting);
    }
    drop(suspension);
    // The candidate is prepared; its catch-up stays parked from here on.
    paused.recv_timeout(Duration::from_secs(15)).unwrap();

    let (finished, outcome) = mpsc::channel();
    let writer = std::thread::spawn(move || {
        let mut peak = 0;
        let error = loop {
            if let Err(error) = create(&mut db, next) {
                break error;
            }
            next += 1;
            let debt = db
                .runtime
                .peek()
                .unwrap()
                .store
                .checkpoint_debt_snapshot()
                .unwrap();
            peak = peak.max(debt.delta_bytes);
            assert!(next < 320, "the writer was never fenced: {debt:?}");
        };
        finished.send(()).unwrap();
        (db, next, peak, error)
    });
    // The writer reaches the fence of the running drain.
    let waits = || control.lock().unwrap().report.capacity_fence_waits;
    while waits() == 0 {
        assert_eq!(
            fenced.recv_timeout(Duration::from_secs(15)).unwrap(),
            Phase::Preparing
        );
    }
    // From here the policy clock moves only when the test moves it. (Frozen
    // earlier, the writer's short preparation backoff would never expire.)
    let mut now = Instant::now();
    control.set_frontend_time(now);
    // A slow drain: progress every 4 s of policy time, past the 5 s limit of
    // the first wait, keeps the writer waiting.
    let step = PREPARATION_CAPACITY_WAIT_LIMIT - Duration::from_secs(1);
    for _ in 0..3 {
        control.work_progress.fetch_add(1, Ordering::Relaxed);
        now += step;
        while fenced.try_recv().is_ok() {}
        control.set_frontend_time(now);
        assert_eq!(
            fenced.recv_timeout(Duration::from_secs(15)).unwrap(),
            Phase::Preparing
        );
        assert!(matches!(outcome.try_recv(), Err(mpsc::TryRecvError::Empty)));
    }
    // Progress stops: one more limit and the writer is refused, retryably.
    control.set_frontend_time(now + PREPARATION_CAPACITY_WAIT_LIMIT);
    outcome.recv_timeout(Duration::from_secs(15)).unwrap();
    let (mut db, next, peak, error) = writer.join().unwrap();
    assert!(
        matches!(
            error,
            HawDBError::BranchBusy {
                resource: AUTOMATIC_CHECKPOINT_CAPACITY,
                ..
            }
        ),
        "{error:?}"
    );
    assert!(error.is_retryable());
    // Fenced at the capacity boundary, far from the hard limit.
    assert!(
        peak < hawdb_storage::pressure::storage_pressure_defer_bytes(limit),
        "{peak} of {limit}"
    );
    let report = db.automatic_checkpoint_report().unwrap().unwrap();
    assert_eq!(report.completed_checkpoints, 0);
    assert_eq!(report.capacity_fence_waits, 1);
    assert_eq!(report.capacity_fence_renewals, 3);
    assert_eq!(report.capacity_fence_refusals, 1);
    let fence = report.last_capacity_fence.unwrap();
    assert_eq!(
        (fence.limit, fence.max),
        (AutomaticCheckpointLimit::OutOfCoreDeltaBytes, limit)
    );
    let backlog = report.backlog.unwrap();
    assert_eq!(backlog.max_delta_bytes, Some(limit));
    assert!(fence.used <= backlog.delta_bytes && backlog.delta_bytes <= peak);
    assert!(backlog.commits > 0);

    // The refused commit applied nothing; the released drain publishes and
    // the writer's retry commits.
    control.lock().unwrap().catch_up_probe = None;
    resume.send(()).unwrap();
    wait_for(&db, |report| report.completed_checkpoints >= 1);
    create(&mut db, next).unwrap();
    let rows = db
        .query("MATCH (n:Memory) RETURN n.id AS id ORDER BY id")
        .unwrap()
        .rows;
    assert_eq!(rows.len(), usize::try_from(next + 1).unwrap());
    let report = db.automatic_checkpoint_report().unwrap().unwrap();
    assert!(report.catch_up_commits > 0, "{report:?}");
    drop(db);
    let mut reopened = Database::open(&fixture.0).unwrap();
    assert_eq!(
        reopened
            .query("MATCH (n:Memory) RETURN n.id AS id ORDER BY id")
            .unwrap()
            .rows,
        rows
    );
}
