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

//! A round refused because its caught-up delta would exceed
//! `max_out_of_core_delta_bytes` backs off and stalls like a memory denial,
//! keeps its typed refusal in the report, holds nothing while it waits, and
//! recovers once the delta fits (#2124).

use super::*;
use crate::Value;
use std::collections::BTreeMap;

const SEED: i64 = 2048;
const BODY_BYTES: usize = 1024;

fn write(db: &mut Database, id: i64) {
    db.query_with_params(
        "CREATE (:Refused {id: $id, body: $body})",
        &BTreeMap::from([
            ("id".into(), Value::Int(id)),
            ("body".into(), Value::String("r".repeat(BODY_BYTES))),
        ]),
    )
    .unwrap();
}

#[test]
fn delta_limit_refusals_back_off_stall_with_a_typed_code_and_recover() {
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
                "CREATE (:Refused {id: $id, body: $body})",
                &BTreeMap::from([
                    ("id".into(), Value::Int(id)),
                    ("body".into(), Value::String("s".repeat(BODY_BYTES))),
                ]),
            )
            .unwrap();
    }
    transaction.commit().unwrap();
    db.set_runtime_governor(resources.clone());
    let control = db.runtime.checkpoint_control_for_test();
    let mut now = Instant::now();
    control.set_frontend_time(now);
    // Every caught-up candidate's limit drops below its tail.
    control.lock().unwrap().candidate_delta_limit_for_test = Some(1);
    drop(suspension);

    // Writes overlap every round, so each one catches up a tail and its
    // publication is refused. The frozen clock moves past each backoff.
    let mut next = SEED;
    let deadline = Instant::now() + Duration::from_secs(60);
    let stall = loop {
        let stall = db.automatic_checkpoint_stall().unwrap().unwrap();
        if stall.stalled {
            break stall;
        }
        assert!(
            Instant::now() < deadline,
            "refusals never stalled: {stall:?}"
        );
        now += Duration::from_secs(10);
        control.set_frontend_time(now);
        write(&mut db, next);
        next += 1;
    };
    assert!(stall.consecutive_delta_limit_refusals > 0, "{stall:?}");
    assert_eq!(stall.consecutive_memory_denials, 0);
    assert!(stall.stalled_since.is_some());
    let report = db.automatic_checkpoint_report().unwrap().unwrap();
    assert_eq!(report.completed_checkpoints, 0);
    assert_eq!(
        report.last_operation_error_code,
        Some("out_of_core_delta_limit_exceeded")
    );
    let refusal = report.last_delta_limit_refusal.clone().unwrap();
    assert_eq!(
        refusal.cause,
        hawdb_core::error::OutOfCoreDeltaLimitCause::OverLimit
    );
    assert_eq!(refusal.limit_bytes, 1);
    // A resource refusal, not a fault: the operation circuit stays closed.
    assert_eq!(report.operation_failures, 0);
    assert!(!report.operation_retry_exhausted);
    // Holds nothing while it waits for the backoff.
    let suspension = db.runtime.suspend_automatic_checkpoint().unwrap();
    assert_eq!(resources.snapshot().admitted_memory_bytes, 0);
    assert_eq!(resources.snapshot().active_background_tasks, 0);

    // Relief: the next round publishes and the stall clears.
    control.lock().unwrap().candidate_delta_limit_for_test = None;
    drop(suspension);
    let deadline = Instant::now() + Duration::from_secs(60);
    loop {
        let report = db.automatic_checkpoint_report().unwrap().unwrap();
        if report.completed_checkpoints > 0 {
            break;
        }
        assert!(Instant::now() < deadline, "no round published after relief");
        now += Duration::from_secs(10);
        control.set_frontend_time(now);
        std::thread::sleep(Duration::from_millis(5));
    }
    let stall = db.automatic_checkpoint_stall().unwrap().unwrap();
    assert!(!stall.stalled, "{stall:?}");
    assert_eq!(stall.consecutive_delta_limit_refusals, 0);
    let report = db.automatic_checkpoint_report().unwrap().unwrap();
    // The last refusal stays explainable after recovery.
    assert_eq!(
        report.last_operation_error_code,
        Some("out_of_core_delta_limit_exceeded")
    );
    let rows = db
        .query("MATCH (n:Refused) RETURN count(n) AS rows")
        .unwrap()
        .rows;
    assert_eq!(rows[0]["rows"], Value::Int(next));
}
