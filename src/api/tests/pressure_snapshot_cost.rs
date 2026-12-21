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

//! Storage pressure reads adjacency consolidation debt from counts the
//! adjacency maps maintain on every posting change, in constant time,
//! instead of walking every adjacency group (#2112). The walk stays as the
//! consolidation planner and as the oracle here.

use super::*;
use std::time::{Duration, Instant};

fn config(mode: crate::StorageResidencyMode) -> DatabaseConfig {
    DatabaseConfig {
        storage_residency_mode: mode,
        // Isolates the pressure read from planner statistics refreshes.
        optimizer_statistics_inline_commit_lag: Some(u64::MAX),
        ..DatabaseConfig::default()
    }
}

fn params<const N: usize>(entries: [(&str, Value); N]) -> BTreeMap<String, Value> {
    entries
        .into_iter()
        .map(|(key, value)| (key.to_string(), value))
        .collect()
}

/// Each relationship gets two nodes of its own: one outgoing and one incoming
/// adjacency group per relationship, the worst case for a walk.
fn load_relationships(db: &mut Database, count: i64) {
    db.query("CREATE INDEX ON :A(id)").unwrap();
    db.query("CREATE INDEX ON :B(id)").unwrap();
    append_relationships(db, count);
}

fn append_relationships(db: &mut Database, count: i64) {
    const BATCH: i64 = 10_000;
    let first = match db.query("MATCH (a:A) RETURN count(a) AS c").unwrap().rows[0]["c"] {
        Value::Int(existing) => existing,
        ref other => panic!("count is an integer: {other:?}"),
    };
    for start in (first..first + count).step_by(BATCH as usize) {
        let rows = params([(
            "rows",
            Value::List(
                (start..(start + BATCH).min(first + count))
                    .map(|id| Value::Map(BTreeMap::from([("id".to_string(), Value::Int(id))])))
                    .collect(),
            ),
        )]);
        db.query_with_params("UNWIND $rows AS r CREATE (:A {id: r.id})", &rows)
            .unwrap();
        db.query_with_params("UNWIND $rows AS r CREATE (:B {id: r.id})", &rows)
            .unwrap();
        db.query_with_params(
            "UNWIND $rows AS r MATCH (a:A {id: r.id}), (b:B {id: r.id}) CREATE (a)-[:R]->(b)",
            &rows,
        )
        .unwrap();
        if count > BATCH {
            // Bounds the MVCC version index across large loads.
            db.checkpoint().unwrap();
        }
    }
}

/// Adds `count` leaves to hub `hub` in one commit, creating the hub on
/// first use.
fn grow_hub(db: &mut Database, hub: i64, first: i64, count: i64) {
    let hub_params = params([("hub", Value::Int(hub))]);
    if db
        .query_with_params("MATCH (h:H {id: $hub}) RETURN h.id AS id", &hub_params)
        .unwrap()
        .rows
        .is_empty()
    {
        db.query_with_params("CREATE (:H {id: $hub})", &hub_params)
            .unwrap();
    }
    let leaves = (first..first + count)
        .map(|k| {
            Value::Map(BTreeMap::from([
                ("hub".to_string(), Value::Int(hub)),
                ("k".to_string(), Value::Int(k)),
            ]))
        })
        .collect();
    db.query_with_params(
        "UNWIND $rows AS r CREATE (:L {hub: r.hub, k: r.k})",
        &params([("rows", Value::List(leaves))]),
    )
    .unwrap();
    db.query_with_params(
        "MATCH (h:H {id: $hub}), (l:L {hub: $hub}) WHERE l.k >= $first AND l.k < $end \
         CREATE (h)-[:LINK {k: l.k}]->(l)",
        &params([
            ("hub", Value::Int(hub)),
            ("first", Value::Int(first)),
            ("end", Value::Int(first + count)),
        ]),
    )
    .unwrap();
}

fn groups_visited(db: &Database) -> u64 {
    db.runtime
        .get()
        .unwrap()
        .store
        .adjacency_consolidation_groups_visited()
}

/// Asserts the maintained debt, the pressure snapshot and the consolidation
/// walk agree, and returns the debt.
fn verified_debt(db: &Database, step: &str) -> usize {
    let reported = db
        .storage_pressure_snapshot()
        .unwrap()
        .adjacency_debt_entries;
    let runtime = db.runtime.get().unwrap();
    let maintained = runtime.store.adjacency_debt_entries();
    let walked = runtime
        .store
        .adjacency_consolidation_plan()
        .estimated_entries;
    assert_eq!(maintained, walked, "{step}");
    assert_eq!(reported, walked, "{step}");
    maintained
}

/// A hub whose shared pivot took more than the consolidation threshold of
/// mini-delta entries while a reader held the previous version.
fn hub_with_debt(db: &mut Database, hub: i64) {
    grow_hub(db, hub, 0, 80);
    let reader = db.begin_read_transaction().unwrap();
    grow_hub(db, hub, 80, 150);
    drop(reader);
}

#[test]
fn storage_pressure_snapshot_visits_no_adjacency_groups() {
    let path = unique_test_dir("pressure_snapshot_no_adjacency_walk");
    let mut db =
        Database::open_with_config(&path, config(crate::StorageResidencyMode::Materialized))
            .unwrap();
    load_relationships(&mut db, 2_000);
    db.checkpoint().unwrap();
    hub_with_debt(&mut db, 0);
    assert!(!db.storage_residency_report().unwrap().out_of_core);
    let before = groups_visited(&db);
    let snapshots = (0..64)
        .map(|_| db.storage_pressure_snapshot().unwrap())
        .collect::<Vec<_>>();
    assert_eq!(groups_visited(&db), before);
    // The reported debt is still the walked value, and it is not zero.
    let walked = verified_debt(&db, "after snapshots");
    assert!(walked > 0);
    assert!(groups_visited(&db) > before, "the oracle walk is counted");
    assert!(snapshots
        .iter()
        .all(|snapshot| snapshot.adjacency_debt_entries == walked));
    drop(db);
    std::fs::remove_dir_all(path).unwrap();
}

#[test]
fn maintained_adjacency_debt_matches_walk_through_commits_checkpoint_reopen_and_branch() {
    for mode in [
        crate::StorageResidencyMode::Materialized,
        crate::StorageResidencyMode::OutOfCore,
    ] {
        let path = unique_test_dir("adjacency_debt_matches_walk");
        let mut db = Database::open_with_config(&path, config(mode)).unwrap();
        // Adopting an automatic checkpoint can clear out-of-core adjacency
        // debt between the two rollback samples. Only the explicit checkpoint
        // below should consolidate it, and the following WAL tail must survive.
        let suspension = db.runtime.suspend_automatic_checkpoint().unwrap();
        db.query("CREATE INDEX ON :H(id)").unwrap();
        assert_eq!(verified_debt(&db, "empty"), 0);
        load_relationships(&mut db, 500);
        verified_debt(&db, "plain relationships");

        // Inserts on shared high-degree pivots build consolidation debt.
        for hub in 0..3 {
            hub_with_debt(&mut db, hub);
            verified_debt(&db, &format!("hub {hub}"));
        }
        assert!(verified_debt(&db, "hubs") > 0, "{mode:?}");

        // Updates, deletes and detach deletes of hub relationships.
        let reader = db.begin_read_transaction().unwrap();
        db.query("MATCH (:H {id: 0})-[r:LINK]->() SET r.w = 1")
            .unwrap();
        verified_debt(&db, "update");
        db.query("MATCH (:H {id: 1})-[r:LINK]->() WHERE r.k < 60 DELETE r")
            .unwrap();
        verified_debt(&db, "delete relationships");
        db.query("MATCH (l:L {hub: 2}) WHERE l.k < 100 DETACH DELETE l")
            .unwrap();
        verified_debt(&db, "detach delete leaves");
        drop(reader);
        db.query("MATCH (h:H {id: 2}) DETACH DELETE h").unwrap();
        verified_debt(&db, "detach delete hub");

        // A rolled-back transaction leaves the published debt unchanged.
        let debt = verified_debt(&db, "before rollback");
        {
            let mut transaction = db.begin_transaction().unwrap();
            let leaves = (1000..1200)
                .map(|k| Value::Map(BTreeMap::from([("k".to_string(), Value::Int(k))])))
                .collect();
            transaction
                .query_with_params(
                    "UNWIND $rows AS r CREATE (:L {hub: 0, k: r.k})",
                    &params([("rows", Value::List(leaves))]),
                )
                .unwrap();
            transaction
                .query(
                    "MATCH (h:H {id: 0}), (l:L {hub: 0}) WHERE l.k >= 1000 \
                     CREATE (h)-[:LINK {k: l.k}]->(l)",
                )
                .unwrap();
            transaction.rollback();
        }
        assert_eq!(verified_debt(&db, "rollback"), debt);

        // Bounded consolidation pays part of the debt, then all of it.
        let plan = db.adjacency_consolidation_plan().unwrap();
        db.consolidate_bounded_adjacency_deltas(plan.estimated_entries / 2)
            .unwrap();
        verified_debt(&db, "partial consolidation");
        hub_with_debt(&mut db, 3);
        verified_debt(&db, "debt after consolidation");

        // Checkpoint adoption, then a WAL tail that recovery replays.
        db.checkpoint().unwrap();
        verified_debt(&db, "checkpoint");
        hub_with_debt(&mut db, 4);
        let before_reopen = verified_debt(&db, "uncheckpointed tail");
        assert!(before_reopen > 0, "{mode:?}");
        drop(db);
        drop(suspension);
        let mut db = Database::open_with_config(&path, config(mode)).unwrap();
        verified_debt(&db, "reopen with WAL replay");
        hub_with_debt(&mut db, 5);
        verified_debt(&db, "commit after reopen");
        db.consolidate_bounded_adjacency_deltas(usize::MAX).unwrap();
        assert_eq!(verified_debt(&db, "full consolidation"), 0);

        // Branch selection opens another head; writes there stay exact.
        hub_with_debt(&mut db, 6);
        let epoch = db.commit_epoch().unwrap();
        db.query_sql_with_params(
            "CREATE BRANCH side FROM main AT REVISION $1 REQUEST KEY 'adjacency-debt'",
            &[Value::Int(i64::try_from(epoch).unwrap())],
        )
        .unwrap();
        db.query_sql("USE BRANCH side").unwrap();
        verified_debt(&db, "branch selected");
        hub_with_debt(&mut db, 7);
        assert!(verified_debt(&db, "branch commit") > 0, "{mode:?}");
        db.query_sql("USE BRANCH main").unwrap();
        verified_debt(&db, "main selected again");
        drop(db);
        std::fs::remove_dir_all(path).unwrap();
    }
}

fn median(mut samples: Vec<Duration>) -> Duration {
    samples.sort_unstable();
    samples[samples.len() / 2]
}

fn median_snapshot_time(relationships: i64) -> Duration {
    let path = unique_test_dir("pressure_snapshot_cost");
    let mut db =
        Database::open_with_config(&path, config(crate::StorageResidencyMode::Materialized))
            .unwrap();
    load_relationships(&mut db, relationships);
    db.checkpoint().unwrap();
    assert!(!db.storage_residency_report().unwrap().out_of_core);
    let samples = (0..400)
        .map(|_| {
            let started = Instant::now();
            std::hint::black_box(db.storage_pressure_snapshot().unwrap());
            started.elapsed()
        })
        .collect();
    let checkpointed = median(samples);
    // An uncheckpointed delta on top, as in the issue's measurement.
    append_relationships(&mut db, 2_000);
    let samples = (0..400)
        .map(|_| {
            let started = Instant::now();
            std::hint::black_box(db.storage_pressure_snapshot().unwrap());
            started.elapsed()
        })
        .collect();
    let with_delta = median(samples);
    eprintln!(
        "storage_pressure_snapshot rels={relationships} \
         p50={checkpointed:?} p50_with_delta={with_delta:?}"
    );
    drop(db);
    std::fs::remove_dir_all(path).unwrap();
    checkpointed.max(with_delta)
}

/// Wall-clock guard, ignored because building 200k relationships needs a
/// release build: `cargo test --release -p hawdb --lib
/// storage_pressure_snapshot_cost_does_not_grow_with_relationships -- --ignored
/// --nocapture`. The counted proxy above runs in CI.
#[test]
#[ignore = "timing; run in release on idle cores"]
fn storage_pressure_snapshot_cost_does_not_grow_with_relationships() {
    let small = median_snapshot_time(10_000);
    median_snapshot_time(50_000);
    let large = median_snapshot_time(200_000);
    // 20x the relationships; the old walk took ~68x as long (#2112).
    assert!(
        large <= small.saturating_mul(4).max(Duration::from_micros(50)),
        "10k p50 {small:?}, 200k p50 {large:?}"
    );
}
