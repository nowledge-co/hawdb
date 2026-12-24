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
mod active_cleanup;
mod admitted_transaction;
mod begin_wait;
mod capacity_wait;
mod drain_wait_telemetry;
mod fence_wait;
mod foreground;
mod notifications;
mod preparation_backoff;
mod queued_callers;
mod stalled_drain;
use std::sync::mpsc::{self, Receiver, Sender};

/// Matches the module's other probe and pause timeouts (#2084).
const FRONTEND_WAIT_PROBE_TIMEOUT: Duration = Duration::from_secs(15);

fn pause() -> (Arc<OwnerPauseProbe>, Receiver<()>, Sender<()>) {
    let (paused, observation) = mpsc::channel();
    let (resume, continuation) = mpsc::channel();
    (
        Arc::new(OwnerPauseProbe {
            paused,
            resume: Mutex::new(continuation),
        }),
        observation,
        resume,
    )
}

/// The newest checkpoint file of the main branch's data root, which a
/// concurrent retirement must leave intact. The project root's legacy
/// `checkpoint.1.hawdb` is not a runtime file; the first open retires it
/// (#2162).
fn selected_branch_checkpoint(project: &std::path::Path) -> std::path::PathBuf {
    let hawdb_storage::branch_project::ProjectManifest::Branch(selector) =
        hawdb_storage::branch_project::inspect_project_manifest(project).unwrap()
    else {
        panic!("expected a branch project")
    };
    let data = project
        .join("branches")
        .join(selector.main_branch_id().as_uuid().to_string())
        .join("data");
    std::fs::read_dir(&data)
        .unwrap()
        .filter_map(|entry| {
            let name = entry.unwrap().file_name().into_string().ok()?;
            let generation = name
                .strip_prefix("checkpoint.")?
                .strip_suffix(".hawdb")?
                .parse::<u64>()
                .ok()?;
            Some((generation, data.join(name)))
        })
        .max()
        .expect("main has a checkpoint")
        .1
}

fn create(db: &mut Database, id: i64) -> Result<()> {
    let control = db.runtime.checkpoint_control_for_test();
    let initial_progress = control.work_progress.load(Ordering::Relaxed);
    let started = Instant::now();
    let result = db.query_with_params(
        "CREATE (:Memory {id: $id, body: $body})",
        &std::collections::BTreeMap::from([
            ("id".into(), crate::Value::Int(id)),
            ("body".into(), crate::Value::String("b".repeat(512))),
        ]),
    );
    if let Err(error) = &result {
        let diagnostics = {
            let state = control.state.try_lock().ok();
            wait_diagnostics(&control, state.as_deref(), started, initial_progress)
        };
        eprintln!("headroom CREATE id={id} failed: {error:?}; {diagnostics}");
    }
    result.map(|_| ())
}

fn seeded(fixture: &Fixture) -> (Database, Suspension, i64) {
    let config = DatabaseConfig {
        automatic_checkpoint_max_age: Duration::from_secs(3600),
        storage_residency_mode: hawdb_storage::config::StorageResidencyMode::OutOfCore,
        max_out_of_core_delta_bytes: Some(16 * 1024),
        ..DatabaseConfig::default()
    };
    let mut db = Database::open_with_config(&fixture.0, config).unwrap();
    db.checkpoint().unwrap();
    let suspension = db.runtime.suspend_automatic_checkpoint().unwrap().unwrap();
    let mut next = 0;
    while db
        .runtime
        .peek()
        .unwrap()
        .store
        .checkpoint_debt_snapshot()
        .unwrap()
        .delta_bytes
        * 1_000_000
        < 16 * 1024 * u64::from(hawdb_storage::pressure::STORAGE_PRESSURE_SOFT_RATIO_PER_MILLION)
    {
        create(&mut db, next).unwrap();
        next += 1;
    }
    assert!(next < 320);
    (db, suspension, next)
}

fn assert_values_and_reopen(mut db: Database, fixture: &Fixture) {
    let report = db.automatic_checkpoint_report().unwrap().unwrap();
    assert!(report.completed_checkpoints >= 2, "{report:?}");
    let expected = db
        .query("MATCH (n:Memory) RETURN n.id AS id, n.body AS body ORDER BY id")
        .unwrap()
        .rows;
    assert_eq!(expected.len(), 320);
    for (id, row) in expected.iter().enumerate() {
        assert_eq!(row.get("id"), Some(&crate::Value::Int(id as i64)));
        assert_eq!(
            row.get("body"),
            Some(&crate::Value::String("b".repeat(512)))
        );
    }
    drop(db);
    let mut reopened = Database::open(&fixture.0).unwrap();
    assert_eq!(
        reopened
            .query("MATCH (n:Memory) RETURN n.id AS id, n.body AS body ORDER BY id")
            .unwrap()
            .rows,
        expected
    );
}

#[test]
fn pending_idle_owner_blocks_pressure_growth_before_admission() {
    let fixture = Fixture::new();
    let (mut db, suspension, next) = seeded(&fixture);
    let control = db.runtime.checkpoint_control_for_test();
    control.set_frontend_time(Instant::now());
    let (probe, paused, resume) = pause();
    let (waiting, waited) = mpsc::channel();
    {
        let mut state = control.lock().unwrap();
        state.idle_start_probe = Some(probe);
        state.frontend_wait_probe = Some(waiting);
    }
    drop(suspension);
    paused.recv_timeout(Duration::from_secs(15)).unwrap();
    let producer = std::thread::spawn(move || -> Result<Database> {
        for id in next..320 {
            create(&mut db, id)?;
        }
        Ok(db)
    });
    let observed = waited.recv_timeout(FRONTEND_WAIT_PROBE_TIMEOUT);
    resume.send(()).unwrap();
    let produced = producer.join().unwrap();
    assert_eq!(observed.unwrap(), Phase::Idle);
    assert_values_and_reopen(produced.unwrap(), &fixture);
}

#[test]
fn retiring_owner_blocks_pressure_growth_until_cleanup_finishes() {
    let fixture = Fixture::new();
    let (mut db, suspension, next) = seeded(&fixture);
    let control = db.runtime.checkpoint_control_for_test();
    control.set_frontend_time(Instant::now());
    let (probe, paused, resume) = pause();
    {
        control.lock().unwrap().retirement_probe = Some(probe);
    }
    drop(suspension);
    wait_for(&db, |report| report.completed_checkpoints == 1);
    // Adopt the selected generation before pausing its off-gate retirement.
    drop(db.runtime.get_mut().unwrap());
    paused.recv_timeout(Duration::from_secs(15)).unwrap();
    let (waiting, waited) = mpsc::channel();
    control.lock().unwrap().frontend_wait_probe = Some(waiting);
    let (at_pressure, pressure_reached) = mpsc::channel();
    let producer = std::thread::spawn(move || -> Result<Database> {
        let mut at_pressure = Some(at_pressure);
        for id in next..320 {
            let state = control.lock()?;
            if state.phase == Phase::Retiring
                && pressure_pending(&state)
                && needs_headroom(&state)
                && let Some(at_pressure) = at_pressure.take()
            {
                at_pressure.send(()).unwrap();
            }
            drop(state);
            create(&mut db, id)?;
        }
        Ok(db)
    });
    // Time the blocked call after preceding acknowledged writes have reached
    // the pressure boundary so fixture contention cannot consume the wait bound.
    let reached = pressure_reached.recv_timeout(FRONTEND_WAIT_PROBE_TIMEOUT);
    let observed = reached.and_then(|()| waited.recv_timeout(FRONTEND_WAIT_PROBE_TIMEOUT));
    resume.send(()).unwrap();
    let produced = producer.join().unwrap();
    assert_eq!(observed.unwrap(), Phase::Retiring);
    assert_values_and_reopen(produced.unwrap(), &fixture);
}

#[test]
fn retired_cow_cleanup_allows_writes_and_fences_manual_resource_release() {
    let fixture = Fixture::new();
    let (mut db, suspension, next) = seeded(&fixture);
    let old = db.runtime.get().unwrap().store.snapshot_for_read();
    let control = db.runtime.checkpoint_control_for_test();
    let (probe, paused, resume) = pause();
    control.lock().unwrap().retirement_drop_probe = Some(probe);
    drop(suspension);
    wait_for(&db, |report| report.completed_checkpoints == 1);
    drop(db.runtime.get_mut().unwrap());
    paused.recv_timeout(Duration::from_secs(15)).unwrap();
    assert_eq!(control.lock().unwrap().phase, Phase::Releasing);
    let (finished, observed) = mpsc::channel();
    let producer = std::thread::spawn(move || {
        create(&mut db, next).unwrap();
        finished.send(db).unwrap();
    });
    // Reclamation is complete, but the old COW store and its admission have
    // deliberately not been destroyed. Ordinary writing can still finish.
    let produced = observed.recv_timeout(Duration::from_secs(15));
    let mut db = produced.unwrap();
    producer.join().unwrap();
    let (waiting, waited) = mpsc::channel();
    control.lock().unwrap().manual_wait_probe = Some(waiting);
    let (finished, observed) = mpsc::channel();
    let manual = std::thread::spawn(move || {
        db.checkpoint().unwrap();
        finished.send(db).unwrap();
    });
    let wait_phase = waited.recv_timeout(Duration::from_secs(15));
    let early_return = observed.try_recv();
    resume.send(()).unwrap();
    assert_eq!(wait_phase.unwrap(), Phase::Releasing);
    assert!(matches!(early_return, Err(mpsc::TryRecvError::Empty)));
    let mut db = observed.recv_timeout(Duration::from_secs(15)).unwrap();
    manual.join().unwrap();
    assert_eq!(old.node_count_for_label(None), next as usize);
    assert_eq!(
        db.query("MATCH (n:Memory) RETURN n.id AS id, n.body AS body ORDER BY id")
            .unwrap()
            .rows
            .len(),
        next as usize + 1
    );
    for id in 0..next {
        let node = old
            .node_owned(hawdb_storage::NodeId(id as u64))
            .unwrap()
            .unwrap();
        assert_eq!(node.properties["id"], crate::Value::Int(id));
        assert_eq!(
            node.properties["body"],
            crate::Value::String("b".repeat(512))
        );
    }
    drop(old);
    drop(db);
    drop(control);
    let mut reopened = Database::open(&fixture.0).unwrap();
    let rows = reopened
        .query("MATCH (n:Memory) RETURN n.id AS id, n.body AS body ORDER BY id")
        .unwrap()
        .rows;
    assert_eq!(rows.len(), next as usize + 1);
    for (id, row) in rows.iter().enumerate() {
        assert_eq!(row.get("id"), Some(&crate::Value::Int(id as i64)));
        assert_eq!(
            row.get("body"),
            Some(&crate::Value::String("b".repeat(512)))
        );
    }
}

#[test]
fn pending_idle_admission_denial_releases_the_frontend_without_a_host_retry() {
    let fixture = Fixture::new();
    let (mut db, suspension, next) = seeded(&fixture);
    db.set_runtime_governor(governor(1));
    let control = db.runtime.checkpoint_control_for_test();
    let (probe, paused, resume) = pause();
    let (waiting, waited) = mpsc::channel();
    {
        let mut state = control.lock().unwrap();
        state.idle_start_probe = Some(probe);
        state.frontend_wait_probe = Some(waiting);
    }
    drop(suspension);
    paused.recv_timeout(Duration::from_secs(15)).unwrap();
    let producer = std::thread::spawn(move || -> Result<Database> {
        create(&mut db, next)?;
        Ok(db)
    });
    let observed = waited.recv_timeout(FRONTEND_WAIT_PROBE_TIMEOUT);
    resume.send(()).unwrap();
    let mut produced = producer.join().unwrap().unwrap();
    assert_eq!(observed.unwrap(), Phase::Idle);
    // The writer is released by either the owner's refused attempt or, when
    // the owner's own source refresh woke it during that attempt, by the
    // 10 ms preparation backoff (`preparation_backoff_expirations`); on a
    // busy shared preparation pool the attempt can outlast that backoff.
    // Either way the refused attempt is counted; wait for it, bounded.
    wait_for(&produced, |report| report.deferred_attempts >= 1);
    let report = produced.automatic_checkpoint_report().unwrap().unwrap();
    assert_eq!(report.completed_checkpoints, 0);
    assert_eq!(
        produced
            .query("MATCH (n:Memory) RETURN n.id")
            .unwrap()
            .rows
            .len(),
        next as usize + 1
    );
}
