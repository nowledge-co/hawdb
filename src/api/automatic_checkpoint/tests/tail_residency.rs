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

//! Evidence for #2124 / #2128: how much heap a caught-up tail really keeps
//! resident once the frontend serves it, against the governor charge that
//! adoption releases and the delta estimate (`delta_bytes`) that bounds it.
//!
//! Each shape runs one automatic round paused before catch-up, writes the
//! tail, lets the round catch up and publish, then adopts it with every
//! older store, snapshot and the owner's parked source dropped. The same run
//! with an empty tail is subtracted, so the new generation's own overhead
//! cancels out. Heap is the lib test binary's process-wide live counter
//! (`crate::test_heap`); run alone:
//! `cargo test -p hawdb --lib tail_residency -- --ignored --nocapture --test-threads 1`.

use super::*;
use crate::Value;
use std::collections::BTreeMap;

#[derive(Debug, Clone, Copy, Default)]
struct Phases {
    /// Round prepared and paused before catch-up; no tail yet.
    prepared_heap: i64,
    /// The frontend holds the foreground-written tail.
    written_heap: i64,
    /// Published, not adopted: the frontend's tail and the candidate's
    /// decoded copy are both live.
    selected_heap: i64,
    selected_admitted: u64,
    /// Adopted and retired; only the serving store holds the tail.
    adopted_heap: i64,
    adopted_admitted: u64,
    delta_bytes: u64,
    row_resident_bytes: u64,
    row_entries: u64,
    row_recovery_delta_entries: u64,
    row_recovery_delta_resident_bytes: u64,
    index_entries: u64,
    index_encoded_bytes: u64,
}

#[derive(Clone, Copy)]
enum Shape {
    /// Graph nodes with one `body` string of the given bytes.
    Nodes { rows: usize, body: usize },
    /// Small Memory/Entity-like nodes (a handful of short strings) and a
    /// relationship from each new node to an existing one.
    MemLikeGraph { rows: usize },
    /// Relationships between existing nodes.
    Relationships { rows: usize },
    /// thread_messages-like relational rows of about 200 bytes.
    Rows { rows: usize },
}

const SEED_NODES: i64 = 1024;

fn open(fixture: &Fixture, resources: &RuntimeGovernor) -> Database {
    let mut db = Database::open_with_config(
        &fixture.0,
        DatabaseConfig {
            automatic_checkpoint_max_age: Duration::from_millis(20),
            storage_residency_mode: hawdb_storage::config::StorageResidencyMode::OutOfCore,
            max_out_of_core_delta_bytes: Some(1024 * 1024 * 1024),
            ..DatabaseConfig::default()
        },
    )
    .unwrap();
    let suspension = db.runtime.suspend_automatic_checkpoint().unwrap();
    db.query("CREATE INDEX ON :Seed(id)").unwrap();
    db.query("CREATE INDEX ON :Memory(id)").unwrap();
    let mut transaction = db.begin_transaction().unwrap();
    for id in 0..SEED_NODES {
        transaction
            .query_with_params(
                "CREATE (:Seed {id: $id, name: $name})",
                &BTreeMap::from([
                    ("id".into(), Value::Int(id)),
                    ("name".into(), Value::String(format!("seed-{id}"))),
                ]),
            )
            .unwrap();
    }
    transaction.commit().unwrap();
    db.query_sql(
        "CREATE TABLE thread_messages (id BIGINT PRIMARY KEY, thread_id BIGINT, \
         role TEXT, body TEXT)",
    )
    .unwrap();
    for id in 0..64 {
        insert_message(&mut db, -1 - id);
    }
    // Fold the seed into the canonical base: the delta starts empty.
    db.checkpoint().unwrap();
    db.set_runtime_governor(resources.clone());
    drop(suspension);
    db
}

fn insert_message(db: &mut Database, id: i64) {
    db.query_sql_with_params(
        "INSERT INTO thread_messages (id, thread_id, role, body) VALUES ($1, $2, $3, $4)",
        &[
            Value::Int(id),
            Value::Int(id / 16),
            Value::String("assistant".into()),
            Value::String(format!("{id:08} ").repeat(18)),
        ],
    )
    .unwrap();
}

fn write_tail(db: &mut Database, shape: Shape) {
    match shape {
        Shape::Nodes { rows, body } => {
            for chunk in (0..rows as i64).collect::<Vec<_>>().chunks(256) {
                let mut transaction = db.begin_transaction().unwrap();
                for &id in chunk {
                    let mut properties = BTreeMap::from([("id".into(), Value::Int(id))]);
                    let cypher = if body > 0 {
                        properties.insert("body".into(), Value::String("t".repeat(body)));
                        "CREATE (:Tail {id: $id, body: $body})"
                    } else {
                        "CREATE (:Tail {id: $id})"
                    };
                    transaction.query_with_params(cypher, &properties).unwrap();
                }
                transaction.commit().unwrap();
            }
        }
        Shape::MemLikeGraph { rows } => {
            for chunk in (0..rows as i64).collect::<Vec<_>>().chunks(128) {
                let mut transaction = db.begin_transaction().unwrap();
                for &id in chunk {
                    transaction
                        .query_with_params(
                            "CREATE (:Memory {id: $id, title: $title, kind: 'fact', \
                             source: 'chat', created: $created})",
                            &BTreeMap::from([
                                ("id".into(), Value::Int(id)),
                                ("title".into(), Value::String(format!("memory title {id}"))),
                                (
                                    "created".into(),
                                    Value::String("2026-12-01T00:00:00Z".into()),
                                ),
                            ]),
                        )
                        .unwrap();
                    transaction
                        .query_with_params(
                            "MATCH (m:Memory {id: $id}), (s:Seed {id: $seed}) \
                             CREATE (m)-[:ABOUT {weight: 1}]->(s)",
                            &BTreeMap::from([
                                ("id".into(), Value::Int(id)),
                                ("seed".into(), Value::Int(id % SEED_NODES)),
                            ]),
                        )
                        .unwrap();
                }
                transaction.commit().unwrap();
            }
        }
        Shape::Relationships { rows } => {
            for chunk in (0..rows as i64).collect::<Vec<_>>().chunks(128) {
                let mut transaction = db.begin_transaction().unwrap();
                for &id in chunk {
                    transaction
                        .query_with_params(
                            "MATCH (a:Seed {id: $a}), (b:Seed {id: $b}) \
                             CREATE (a)-[:LINKS {id: $id}]->(b)",
                            &BTreeMap::from([
                                ("id".into(), Value::Int(id)),
                                ("a".into(), Value::Int(id % SEED_NODES)),
                                ("b".into(), Value::Int((id * 7 + 1) % SEED_NODES)),
                            ]),
                        )
                        .unwrap();
                }
                transaction.commit().unwrap();
            }
        }
        Shape::Rows { rows } => {
            for id in 0..rows as i64 {
                insert_message(db, id);
            }
        }
    }
}

fn measure(shape: Shape, empty: bool) -> Phases {
    let fixture = Fixture::new();
    let resources = governor(1024 * 1024 * 1024);
    let mut db = open(&fixture, &resources);
    let control = db.runtime.checkpoint_control_for_test();
    let mut now = Instant::now();
    control.set_frontend_time(now);
    let (paused, observed) = std::sync::mpsc::channel();
    let (resume, continuation) = std::sync::mpsc::channel();
    control.lock().unwrap().catch_up_probe = Some(Arc::new(OwnerPauseProbe {
        paused,
        resume: Mutex::new(continuation),
    }));
    // One trigger commit, in every run, gives the round its debt.
    insert_message(&mut db, -1000);
    now += Duration::from_secs(60);
    control.set_frontend_time(now);
    crate::test_heap::start();
    observed.recv_timeout(Duration::from_secs(60)).unwrap();
    let mut phases = Phases {
        prepared_heap: crate::test_heap::live(),
        ..Phases::default()
    };
    if !empty {
        write_tail(&mut db, shape);
    }
    phases.written_heap = crate::test_heap::live();
    // Hold the published round at the idle handoff: both the frontend's tail
    // and the candidate's decoded copy are live.
    let handoff = control.pause_idle_handoff_for_test().unwrap();
    control.lock().unwrap().catch_up_probe = None;
    resume.send(()).unwrap();
    handoff.wait(Duration::from_secs(60)).unwrap();
    assert!(control.lock().unwrap().selected.is_some());
    phases.selected_heap = crate::test_heap::live();
    phases.selected_admitted = resources.snapshot().admitted_memory_bytes;
    drop(handoff);
    // Adopt, retire, and drop the owner's parked source: only the serving
    // store holds the tail.
    let suspension = db.runtime.suspend_automatic_checkpoint().unwrap();
    db.runtime.release_suspended_checkpoint_source().unwrap();
    phases.adopted_heap = crate::test_heap::live();
    phases.adopted_admitted = resources.snapshot().admitted_memory_bytes;
    crate::test_heap::finish();
    phases.delta_bytes = db.storage_pressure_snapshot().unwrap().delta_bytes;
    let overlay = db.live_overlay_report().unwrap();
    phases.row_resident_bytes = overlay.row_resident_bytes;
    phases.row_entries = overlay.row_entries;
    phases.row_recovery_delta_entries = overlay.row_recovery_delta_entries;
    phases.row_recovery_delta_resident_bytes = overlay.row_recovery_delta_resident_bytes;
    phases.index_entries = overlay.index_entries;
    phases.index_encoded_bytes = overlay.index_encoded_bytes;
    drop(suspension);
    phases
}

#[test]
#[ignore = "heap evidence for #2128; run alone with --test-threads 1"]
fn caught_up_tail_resident_heap_against_released_charge_and_delta_estimate() {
    let shapes = [
        (
            "64 x 4 KiB nodes",
            Shape::Nodes {
                rows: 64,
                body: 4096,
            },
        ),
        ("64 tiny nodes", Shape::Nodes { rows: 64, body: 0 }),
        (
            "4,096 tiny nodes",
            Shape::Nodes {
                rows: 4096,
                body: 0,
            },
        ),
        (
            "2,048 Mem-like nodes + rels",
            Shape::MemLikeGraph { rows: 2048 },
        ),
        (
            "4,096 rels on seed nodes",
            Shape::Relationships { rows: 4096 },
        ),
        ("4,096 x ~200 B SQL rows", Shape::Rows { rows: 4096 }),
    ];
    println!(
        "| shape | real resident Δheap | frontend-written Δheap | transient Δheap (selected) | \
         released charge | delta_bytes | row overlay bytes (entries) | real/delta | charge/real |"
    );
    println!("|---|---|---|---|---|---|---|---|---|");
    // Fixed per-record allocation sizes behind the per-record overhead.
    let value = std::mem::size_of::<Value>();
    println!(
        "  sizes: Value {value} B, String {} B, NodeRecord {} B, RelRecord {} B, \
         one-entry BTreeMap<String, Value> leaf ~{} B (11 slots)",
        std::mem::size_of::<String>(),
        std::mem::size_of::<hawdb_storage::NodeRecord>(),
        std::mem::size_of::<hawdb_storage::RelRecord>(),
        16 + 11 * (std::mem::size_of::<String>() + value),
    );
    for (name, shape) in shapes {
        let base = measure(shape, true);
        let tail = measure(shape, false);
        let real =
            (tail.adopted_heap - tail.prepared_heap) - (base.adopted_heap - base.prepared_heap);
        let written =
            (tail.written_heap - tail.prepared_heap) - (base.written_heap - base.prepared_heap);
        let transient =
            (tail.selected_heap - tail.prepared_heap) - (base.selected_heap - base.prepared_heap);
        let released = (tail.selected_admitted as i64 - tail.adopted_admitted as i64)
            - (base.selected_admitted as i64 - base.adopted_admitted as i64);
        let delta = tail.delta_bytes as i64 - base.delta_bytes as i64;
        let rows = tail.row_resident_bytes as i64 - base.row_resident_bytes as i64;
        let ratio = |a: i64, b: i64| {
            if b == 0 {
                "n/a".to_string()
            } else {
                format!("{:.2}", a as f64 / b as f64)
            }
        };
        println!(
            "| {name} | {real} | {written} | {transient} | {released} | {delta} | {rows} ({}) | {} | {} |",
            tail.row_entries,
            ratio(real, delta),
            ratio(released, real),
        );
        println!(
            "  {name}: row overlay {} B / {} entries, recovery delta {} B / {} entries, \
             index overlay {} B / {} entries",
            tail.row_resident_bytes,
            tail.row_entries,
            tail.row_recovery_delta_resident_bytes,
            tail.row_recovery_delta_entries,
            tail.index_encoded_bytes,
            tail.index_entries,
        );
        // Adoption leaves nothing charged with no task running.
        assert_eq!(tail.adopted_admitted, 0, "{name}");
    }
}
