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

//! The catch-up tail of an automatic round is governor-charged only until
//! the frontend adopts it (#2124). Before, every round's decoded tail stayed
//! admitted for the life of the store lineage, so writes overlapping a round
//! left the governor holding memory with no task running and starved the
//! next checkpoint.

use super::*;
use crate::Value;
use std::collections::BTreeMap;

const SEED: i64 = 2048;
const BODY_BYTES: usize = 1024;
const ROUNDS: u64 = 3;

fn write(db: &mut Database, id: i64) {
    db.query_with_params(
        "CREATE (:Tail {id: $id, body: $body})",
        &BTreeMap::from([
            ("id".into(), Value::Int(id)),
            ("body".into(), Value::String("t".repeat(BODY_BYTES))),
        ]),
    )
    .unwrap();
}

#[test]
fn rounds_with_overlapping_writes_return_admitted_memory_to_baseline() {
    let fixture = Fixture::new();
    let resources = governor(256 * 1024 * 1024);
    let mut db = Database::open_with_config(
        &fixture.0,
        DatabaseConfig {
            automatic_checkpoint_max_age: Duration::from_millis(20),
            storage_residency_mode: hawdb_storage::config::StorageResidencyMode::OutOfCore,
            max_out_of_core_delta_bytes: Some(256 * 1024 * 1024),
            ..DatabaseConfig::default()
        },
    )
    .unwrap();
    let suspension = db.runtime.suspend_automatic_checkpoint().unwrap();
    let mut transaction = db.begin_transaction().unwrap();
    for id in 0..SEED {
        transaction
            .query_with_params(
                "CREATE (:Tail {id: $id, body: $body})",
                &BTreeMap::from([
                    ("id".into(), Value::Int(id)),
                    ("body".into(), Value::String("s".repeat(BODY_BYTES))),
                ]),
            )
            .unwrap();
    }
    transaction.commit().unwrap();
    db.set_runtime_governor(resources.clone());
    // Sample the idle baseline before dropping `suspension`: `due()` checks
    // real-time WAL age (`debt.wal_age_millis >= automatic_checkpoint_max_age`),
    // not the frozen `frontend_clock`, so under parallel load round 1 can start
    // and reserve its preparation memory immediately after `drop(suspension)`
    // (#2173).
    let baseline = resources.snapshot().admitted_memory_bytes;
    assert_eq!(baseline, 0);
    // Freeze the owner's retry/backoff clock for deterministic scheduling.
    let control = db.runtime.checkpoint_control_for_test();
    let mut now = Instant::now();
    control.set_frontend_time(now);
    drop(suspension);

    let mut next = SEED;
    let mut overlapped_rounds = 0;
    for round in 1..=ROUNDS {
        now += Duration::from_secs(60);
        control.set_frontend_time(now);
        // Commit while the round prepares and catches up, until it
        // publishes: those commits are its catch-up tail.
        let deadline = Instant::now() + Duration::from_secs(60);
        loop {
            let report = db.automatic_checkpoint_report().unwrap().unwrap();
            if report.completed_checkpoints >= round {
                break;
            }
            assert!(Instant::now() < deadline, "round {round} did not complete");
            write(&mut db, next);
            next += 1;
        }
        // Suspension adopts the selected round and waits for its retirement;
        // the frozen clock starts no further round.
        let suspension = db.runtime.suspend_automatic_checkpoint().unwrap();
        {
            let state = control.lock().unwrap();
            assert!(state.pending.is_none() && state.selected.is_none());
            assert!(state.retired.is_none() && state.task.is_none());
        }
        let delta = db.storage_pressure_snapshot().unwrap().delta_bytes;
        if delta > 0 {
            overlapped_rounds += 1;
        }
        let governor = resources.snapshot();
        assert_eq!(governor.active_background_tasks, 0, "round {round}");
        assert_eq!(
            governor.admitted_memory_bytes, baseline,
            "round {round}: the adopted catch-up tail ({delta} resident delta bytes) \
             is still admitted with no task running"
        );
        drop(suspension);
    }
    // The commits after each capture really were caught up, not checkpointed.
    assert!(overlapped_rounds > 0, "no round caught up a tail");
    let rows = db
        .query("MATCH (n:Tail) RETURN count(n) AS rows")
        .unwrap()
        .rows;
    assert_eq!(rows[0]["rows"], Value::Int(next));
}
