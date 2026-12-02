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
use crate::Value;
use std::collections::BTreeMap;

fn wait(control: &Control, predicate: impl Fn(&State) -> bool) {
    let deadline = Instant::now() + Duration::from_secs(15);
    loop {
        let state = control.lock().unwrap();
        if predicate(&state) {
            return;
        }
        assert!(
            Instant::now() < deadline,
            "owner stalled at {:?}: {:?}",
            state.phase,
            state.report
        );
        drop(state);
        std::thread::sleep(Duration::from_millis(5));
    }
}

fn assert_rows(rows: &crate::QueryRows, count: i64) {
    assert_eq!(rows.len(), count as usize);
    for (id, row) in rows.iter().enumerate() {
        assert_eq!(row["id"], Value::Int(id as i64));
        assert_eq!(row["body"], Value::String("b".repeat(512)));
    }
}

#[test]
fn admitted_foreground_request_cannot_wait_for_retirement_using_its_only_cpu() {
    let fixture = Fixture::new();
    let (mut db, suspension, mut next) = seeded(&fixture);
    let initial = next;
    let mut old = db.begin_read_transaction().unwrap();
    let control = db.runtime.checkpoint_control_for_test();
    let governor = retirement_governor();
    db.set_runtime_governor(governor.clone());
    let (probe, retirement_started, resume) = pause();
    control.lock().unwrap().retirement_probe = Some(probe);
    let runtime = db.runtime.get().unwrap();
    drop(suspension);
    wait(&control, |state| state.phase == Phase::Handoff);
    let foreground = governor
        .try_admit(
            RuntimeWorkRequest::mutation(
                hawdb_qos::RuntimeWorkPriority::Foreground,
                16 * 1024 * 1024,
            )
            .with_result_bytes(1024 * 1024),
        )
        .unwrap();
    let task = foreground.bind_task_context(RuntimeTaskContext::default());
    // GC uses the existing scheduler/project concurrency, so it need not
    // acquire the foreground caller's occupied governor execution slot.
    drop(runtime);
    drop(db.runtime.get_mut().unwrap());
    retirement_started
        .recv_timeout(Duration::from_secs(15))
        .unwrap();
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
        assert!(next < 320);
    }
    let base = selected_branch_checkpoint(&fixture.0);
    let bytes = std::fs::read(&base).unwrap();
    let (waiting, blocked) = mpsc::channel();
    control.lock().unwrap().frontend_wait_probe = Some(waiting);
    let (completed, result) = mpsc::channel();
    let producer = std::thread::spawn(move || {
        let created = db
            .query_with_params_context(
                "CREATE (:Memory {id: $id, body: $body})",
                &BTreeMap::from([
                    ("id".into(), Value::Int(next)),
                    ("body".into(), Value::String("b".repeat(512))),
                ]),
                &task,
            )
            .map(|_| ());
        completed.send((db, created)).unwrap();
    });
    assert_eq!(
        blocked.recv_timeout(Duration::from_secs(15)).unwrap(),
        Phase::Retiring
    );
    // The physical cleanup may finish while the caller still holds the only
    // governor CPU. Its safety fence ends without a circular admission wait.
    resume.send(()).unwrap();
    let (mut db, created) = result.recv_timeout(Duration::from_secs(15)).unwrap();
    producer.join().unwrap();
    created.unwrap();
    assert_eq!(std::fs::read(&base).unwrap(), bytes);
    assert_rows(
        &old.query("MATCH (n:Memory) RETURN n.id AS id, n.body AS body ORDER BY id")
            .unwrap()
            .rows,
        initial,
    );
    assert_eq!(governor.snapshot().active_cpu_slots, 1);
    assert_eq!(governor.snapshot().active_foreground_tasks, 1);
    assert_eq!(governor.snapshot().active_background_tasks, 0);
    assert_eq!(governor.snapshot().active_background_io_slots, 0);
    drop(foreground);
    let finishing = control.suspend().unwrap();
    wait(&control, |state| {
        state.phase == Phase::Idle && state.retired.is_none()
    });
    db.checkpoint().unwrap();
    assert_rows(
        &db.query("MATCH (n:Memory) RETURN n.id AS id, n.body AS body ORDER BY id")
            .unwrap()
            .rows,
        next + 1,
    );
    drop(old);
    drop(finishing);
    drop(db);
    assert_eq!(governor.snapshot().active_cpu_slots, 0);
    assert_eq!(governor.snapshot().active_background_tasks, 0);
    assert_eq!(governor.snapshot().active_background_io_slots, 0);
    assert_eq!(governor.snapshot().admitted_memory_bytes, 0);
    let mut reopened = Database::open(&fixture.0).unwrap();
    assert_rows(
        &reopened
            .query("MATCH (n:Memory) RETURN n.id AS id, n.body AS body ORDER BY id")
            .unwrap()
            .rows,
        next + 1,
    );
}
