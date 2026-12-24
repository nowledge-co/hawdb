// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

//! Integration tests and pinned replay oracle for `system.branch_changes`.

use super::{
    BranchCreateRequest, BranchSelector, ConcurrentDatabase, Database, DatabaseConfig,
    DatabaseReadTransaction,
};
use crate::error::{HawDBError, ReadBudgetResource};
use hawdb_core::{RuntimeCancellationToken, RuntimeTaskContext, Value};
use hawdb_executor::QueryRows;
use hawdb_integrity::sha256;
use std::collections::{BTreeMap, BTreeSet};
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};

struct TestDir(PathBuf);

impl TestDir {
    fn new(label: &str) -> Self {
        static SEQ: AtomicU64 = AtomicU64::new(0);
        let id = SEQ.fetch_add(1, Ordering::Relaxed);
        let path = std::env::temp_dir().join(format!(
            "hawdb_branch_changes_{label}_{}_{id}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&path);
        std::fs::create_dir_all(&path).unwrap();
        Self(path)
    }

    fn path(&self) -> &std::path::Path {
        &self.0
    }
}

impl Drop for TestDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn create_child(db: &mut Database, name: &str) -> super::BranchInfo {
    let parent_epoch = db.commit_epoch().unwrap();
    db.create_branch(BranchCreateRequest {
        name: Some(name.to_string()),
        parent: BranchSelector::Name("main".to_string()),
        expected_source_commit_epoch: parent_epoch,
        owner: None,
        idempotency_key: format!("create-{name}-{parent_epoch}"),
    })
    .unwrap()
}

fn val_str(value: &Value) -> &str {
    match value {
        Value::String(s) => s.as_str(),
        other => panic!("expected Value::String, got {other:?}"),
    }
}

fn change_tuples(rows: &QueryRows) -> Vec<(String, String, String, String, Option<String>)> {
    rows.iter()
        .map(|row| {
            (
                val_str(row.get("domain_kind").unwrap()).to_string(),
                val_str(row.get("schema_name").unwrap()).to_string(),
                val_str(row.get("logical_key").unwrap()).to_string(),
                val_str(row.get("change_kind").unwrap()).to_string(),
                match row.get("changed_fields").unwrap() {
                    Value::String(s) => Some(s.clone()),
                    Value::Null => None,
                    other => panic!("unexpected changed_fields: {other:?}"),
                },
            )
        })
        .collect()
}

fn canonical_prop_json(map: &BTreeMap<String, Value>) -> String {
    let mut parts = Vec::with_capacity(map.len());
    for (k, v) in map {
        let val = match v {
            Value::Null => "null".to_string(),
            Value::Bool(b) => format!("b:{b}"),
            Value::Int(i) => format!("i:{i}"),
            Value::Float(f) => format!("f:{:016x}", f.to_bits()),
            Value::String(s) => format!("s:{s}"),
            other => format!("o:{other:?}"),
        };
        parts.push(format!("{k}={val}"));
    }
    parts.join("|")
}

type ReplayRel = (String, String, BTreeMap<String, Value>);

#[derive(Debug, Default, Clone, PartialEq, Eq)]
struct ReplayState {
    nodes: BTreeMap<(String, String), BTreeMap<String, Value>>,
    rels: BTreeMap<(String, String), ReplayRel>,
    rows: BTreeMap<(String, String), BTreeMap<String, Value>>,
}

impl ReplayState {
    fn digest(&self) -> String {
        let mut buf = String::new();
        for ((schema, key), props) in &self.nodes {
            buf.push_str(&format!(
                "N|{schema}|{key}|{}\n",
                canonical_prop_json(props)
            ));
        }
        for ((schema, key), (src, dst, props)) in &self.rels {
            buf.push_str(&format!(
                "R|{schema}|{key}|{src}->{dst}|{}\n",
                canonical_prop_json(props)
            ));
        }
        for ((table, pk), cols) in &self.rows {
            buf.push_str(&format!("T|{table}|{pk}|{}\n", canonical_prop_json(cols)));
        }
        sha256(buf.as_bytes()).to_string()
    }
}

fn snapshot_state(tx: &mut DatabaseReadTransaction) -> ReplayState {
    let mut state = ReplayState::default();
    // Use explicit property projection for deterministic replay across Item nodes.
    let item_out = tx
        .query(
            "MATCH (n:Item) RETURN n.id AS id, n.title AS title, n.note AS note, n.score AS score",
        )
        .unwrap();
    for row in &item_out.rows {
        let key = val_str(row.get("id").unwrap()).to_string();
        let mut props = BTreeMap::new();
        for (k, v) in row.iter() {
            if !matches!(v, Value::Null) {
                props.insert(k.to_string(), v.clone());
            }
        }
        state.nodes.insert(("Item".to_string(), key), props);
    }

    let rel_out = tx
        .query(
            "MATCH (a:Item)-[r:LINK]->(b:Item) RETURN r.id AS id, a.id AS src, b.id AS dst, r.weight AS weight, r.tag AS tag",
        )
        .unwrap();
    for row in &rel_out.rows {
        let key = val_str(row.get("id").unwrap()).to_string();
        let src = val_str(row.get("src").unwrap()).to_string();
        let dst = val_str(row.get("dst").unwrap()).to_string();
        let mut props = BTreeMap::new();
        for k in ["id", "weight", "tag"] {
            if let Some(v) = row.get(k)
                && !matches!(v, Value::Null)
            {
                props.insert(k.to_string(), v.clone());
            }
        }
        state
            .rels
            .insert(("LINK".to_string(), key), (src, dst, props));
    }

    let sql_out = tx
        .query_sql("SELECT pk, val, note FROM items_sql ORDER BY pk")
        .unwrap();
    for row in &sql_out.rows {
        let pk = match row.get("pk").unwrap() {
            Value::Int(i) => i.to_string(),
            other => panic!("unexpected pk: {other:?}"),
        };
        let mut cols = BTreeMap::new();
        for (k, v) in row.iter() {
            cols.insert(k.to_string(), v.clone());
        }
        state.rows.insert(("items_sql".to_string(), pk), cols);
    }
    state
}

fn hydrate_node(tx: &mut DatabaseReadTransaction, key: &str) -> BTreeMap<String, Value> {
    let params = BTreeMap::from([("id".to_string(), Value::String(key.to_string()))]);
    let out = tx
        .query_with_params(
            "MATCH (n:Item {id: $id}) RETURN n.id AS id, n.title AS title, n.note AS note, n.score AS score",
            &params,
        )
        .unwrap();
    assert_eq!(out.rows.len(), 1);
    let mut props = BTreeMap::new();
    for (k, v) in out.rows[0].iter() {
        if !matches!(v, Value::Null) {
            props.insert(k.to_string(), v.clone());
        }
    }
    props
}

fn hydrate_rel(
    tx: &mut DatabaseReadTransaction,
    key: &str,
) -> (String, String, BTreeMap<String, Value>) {
    let params = BTreeMap::from([("id".to_string(), Value::String(key.to_string()))]);
    let out = tx
        .query_with_params(
            "MATCH (a:Item)-[r:LINK {id: $id}]->(b:Item) RETURN a.id AS src, b.id AS dst, r.id AS id, r.weight AS weight, r.tag AS tag",
            &params,
        )
        .unwrap();
    assert_eq!(out.rows.len(), 1);
    let row = &out.rows[0];
    let src = val_str(row.get("src").unwrap()).to_string();
    let dst = val_str(row.get("dst").unwrap()).to_string();
    let mut props = BTreeMap::new();
    for k in ["id", "weight", "tag"] {
        if let Some(v) = row.get(k)
            && !matches!(v, Value::Null)
        {
            props.insert(k.to_string(), v.clone());
        }
    }
    (src, dst, props)
}

fn hydrate_sql_row(tx: &DatabaseReadTransaction, pk: &str) -> BTreeMap<String, Value> {
    let pk_int = pk.parse::<i64>().unwrap();
    let out = tx
        .query_sql_with_params(
            "SELECT pk, val, note FROM items_sql WHERE pk = $1",
            &[Value::Int(pk_int)],
        )
        .unwrap();
    assert_eq!(out.rows.len(), 1);
    out.rows[0].to_owned_row()
}

fn value_bits_equal(left: &Value, right: &Value) -> bool {
    match (left, right) {
        (Value::Float(a), Value::Float(b)) => a.to_bits() == b.to_bits(),
        _ => left == right,
    }
}

fn diff_keys(base: &BTreeMap<String, Value>, head: &BTreeMap<String, Value>) -> BTreeSet<String> {
    let mut diff = BTreeSet::new();
    for (k, bv) in base {
        if !head.get(k).is_some_and(|hv| value_bits_equal(bv, hv)) {
            diff.insert(k.clone());
        }
    }
    for k in head.keys() {
        if !base.contains_key(k) {
            diff.insert(k.clone());
        }
    }
    diff
}

#[test]
fn branch_changes_refuses_main_and_in_memory_databases() {
    let mut mem = Database::new();
    let err = mem
        .query_sql("SELECT * FROM system.branch_changes")
        .unwrap_err();
    assert!(matches!(err, HawDBError::Execution(_)), "got {err:?}");

    let dir = TestDir::new("refuse-main");
    let mut db = Database::open(dir.path()).unwrap();
    db.query("CREATE (:Item {id: 'a'})").unwrap();
    let main_id = db.current_branch().unwrap().unwrap().info.id.to_string();
    let err = db
        .query_sql("SELECT * FROM system.branch_changes")
        .unwrap_err();
    assert!(matches!(err, HawDBError::Semantic(_)), "got {err:?}");
    let err = db
        .query_sql_with_params(
            "SELECT * FROM system.branch_changes WHERE branch_id = $1",
            &[Value::String(main_id)],
        )
        .unwrap_err();
    assert!(matches!(err, HawDBError::Semantic(_)), "got {err:?}");
}

#[test]
fn branch_changes_net_delta_folding_and_where_branch_id_filter() {
    let dir = TestDir::new("folding");
    let mut db = Database::open(dir.path()).unwrap();
    db.query("CREATE (:Item {id: 'keep', title: 'orig', note: 'bye'})")
        .unwrap();
    db.query("CREATE (:Item {id: 'revert', title: 'same'})")
        .unwrap();
    db.query("CREATE (:Item {id: 'recreate-same', title: 'v1'})")
        .unwrap();
    db.query("CREATE (:Item {id: 'recreate-diff', title: 'v1'})")
        .unwrap();
    db.query("CREATE (:Item {id: 'dst1'})").unwrap();
    db.query("CREATE (:Item {id: 'dst2'})").unwrap();
    db.query(
        "MATCH (a:Item {id: 'keep'}), (b:Item {id: 'dst1'}) CREATE (a)-[:LINK {id: 'e1', weight: 1}]->(b)",
    )
    .unwrap();
    db.query_sql("CREATE TABLE items_sql (pk BIGINT PRIMARY KEY, val TEXT, note TEXT)")
        .unwrap();
    db.query_sql("INSERT INTO items_sql VALUES (1, 'a', 'drop'), (2, 'b', 'keep')")
        .unwrap();

    let child = create_child(&mut db, "child");
    db.query_sql("USE BRANCH child").unwrap();

    // Create + update -> created
    db.query("CREATE (:Item {id: 'new1', title: 'first'})")
        .unwrap();
    db.query("MATCH (n:Item {id: 'new1'}) SET n.title = 'second'")
        .unwrap();
    // Create + delete -> elided
    db.query("CREATE (:Item {id: 'temp', title: 'gone'})")
        .unwrap();
    db.query("MATCH (n:Item {id: 'temp'}) DETACH DELETE n")
        .unwrap();
    // Update + revert -> elided
    db.query("MATCH (n:Item {id: 'revert'}) SET n.title = 'tmp'")
        .unwrap();
    db.query("MATCH (n:Item {id: 'revert'}) SET n.title = 'same'")
        .unwrap();
    // Delete + recreate identical -> elided
    db.query("MATCH (n:Item {id: 'recreate-same'}) DELETE n")
        .unwrap();
    db.query("CREATE (:Item {id: 'recreate-same', title: 'v1'})")
        .unwrap();
    // Delete + recreate different -> updated
    db.query("MATCH (n:Item {id: 'recreate-diff'}) DELETE n")
        .unwrap();
    db.query("CREATE (:Item {id: 'recreate-diff', title: 'v2'})")
        .unwrap();
    // Property removal -> updated
    db.query("MATCH (n:Item {id: 'keep'}) SET n.note = null")
        .unwrap();
    // Moved relationship endpoint -> deleted + created
    db.query("MATCH ()-[r:LINK {id: 'e1'}]->() DELETE r")
        .unwrap();
    db.query(
        "MATCH (a:Item {id: 'keep'}), (b:Item {id: 'dst2'}) CREATE (a)-[:LINK {id: 'e1', weight: 2}]->(b)",
    )
    .unwrap();
    // Relational row update clearing nullable column + delete
    db.query_sql("UPDATE items_sql SET note = NULL WHERE pk = 1")
        .unwrap();
    db.query_sql("DELETE FROM items_sql WHERE pk = 2").unwrap();

    let out = db.query_sql("SELECT * FROM system.branch_changes").unwrap();
    let tuples = change_tuples(&out.rows);
    assert_eq!(
        tuples,
        vec![
            (
                "node".into(),
                "Item".into(),
                "keep".into(),
                "updated".into(),
                Some("[\"note\"]".into()),
            ),
            (
                "node".into(),
                "Item".into(),
                "new1".into(),
                "created".into(),
                Some("[\"id\",\"title\"]".into()),
            ),
            (
                "node".into(),
                "Item".into(),
                "recreate-diff".into(),
                "updated".into(),
                Some("[\"title\"]".into()),
            ),
            (
                "relationship".into(),
                "LINK".into(),
                "e1".into(),
                "deleted".into(),
                None,
            ),
            (
                "relationship".into(),
                "LINK".into(),
                "e1".into(),
                "created".into(),
                Some("[\"id\",\"weight\"]".into()),
            ),
            (
                "relational_row".into(),
                "items_sql".into(),
                "1".into(),
                "updated".into(),
                Some("[\"note\"]".into()),
            ),
            (
                "relational_row".into(),
                "items_sql".into(),
                "2".into(),
                "deleted".into(),
                None,
            ),
        ]
    );

    // Querying from main using WHERE branch_id = $1 returns the same delta.
    db.query_sql("USE BRANCH main").unwrap();
    let from_main = db
        .query_sql_with_params(
            "SELECT * FROM system.branch_changes WHERE branch_id = $1",
            &[Value::String(child.id.to_string())],
        )
        .unwrap();
    assert_eq!(change_tuples(&from_main.rows), tuples);

    // WHERE domain_kind + ORDER BY + LIMIT
    let filtered = db
        .query_sql_with_params(
            "SELECT logical_key FROM system.branch_changes WHERE branch_id = $1 AND domain_kind = 'node' ORDER BY logical_key DESC LIMIT 2",
            &[Value::String(child.id.to_string())],
        )
        .unwrap();
    assert_eq!(filtered.rows.len(), 2);
    assert_eq!(
        val_str(filtered.rows[0].get("logical_key").unwrap()),
        "recreate-diff"
    );
    assert_eq!(
        val_str(filtered.rows[1].get("logical_key").unwrap()),
        "new1"
    );

    // Unknown branch UUID fails closed.
    let err = db
        .query_sql_with_params(
            "SELECT * FROM system.branch_changes WHERE branch_id = $1",
            &[Value::String(
                hawdb_core::Uuid::from_bytes([9; 16]).to_string(),
            )],
        )
        .unwrap_err();
    assert!(matches!(err, HawDBError::Semantic(_)), "got {err:?}");

    // OR predicate involving branch_id is rejected instead of falling back.
    let err = db
        .query_sql_with_params(
            "SELECT * FROM system.branch_changes WHERE branch_id = $1 OR domain_kind = 'node'",
            &[Value::String(child.id.to_string())],
        )
        .unwrap_err();
    assert!(matches!(err, HawDBError::Semantic(_)), "got {err:?}");
}

#[test]
fn branch_changes_pinned_replay_oracle_matches_head_digest_under_concurrent_head_advance() {
    let dir = TestDir::new("replay-oracle");
    let mut db = Database::open(dir.path()).unwrap();
    db.query("CREATE (:Item {id: 'n1', title: 'base-1', note: 'rm', score: 1})")
        .unwrap();
    db.query("CREATE (:Item {id: 'n2', title: 'base-2'})")
        .unwrap();
    db.query("CREATE (:Item {id: 'n3', title: 'base-3'})")
        .unwrap();
    db.query(
        "MATCH (a:Item {id: 'n1'}), (b:Item {id: 'n2'}) CREATE (a)-[:LINK {id: 'r1', weight: 10, tag: 'old'}]->(b)",
    )
    .unwrap();
    db.query(
        "MATCH (a:Item {id: 'n2'}), (b:Item {id: 'n3'}) CREATE (a)-[:LINK {id: 'r2', weight: 20, tag: 'mv'}]->(b)",
    )
    .unwrap();
    db.query_sql("CREATE TABLE items_sql (pk BIGINT PRIMARY KEY, val TEXT, note TEXT)")
        .unwrap();
    db.query_sql("INSERT INTO items_sql VALUES (1, 'one', 'clear-me'), (2, 'two', 'stay')")
        .unwrap();

    // Capture base state before forking.
    let mut base_tx = db.begin_read_transaction().unwrap();
    let base_state = snapshot_state(&mut base_tx);
    drop(base_tx);

    let child = create_child(&mut db, "child");
    db.query_sql("USE BRANCH child").unwrap();

    db.query("CREATE (:Item {id: 'n4', title: 'added'})")
        .unwrap();
    db.query("MATCH (n:Item {id: 'n1'}) SET n.score = 99, n.note = null")
        .unwrap();
    db.query("MATCH (n:Item {id: 'n3'}) DETACH DELETE n")
        .unwrap();
    db.query("MATCH ()-[r:LINK {id: 'r1'}]->() SET r.weight = 11, r.tag = null")
        .unwrap();
    db.query(
        "MATCH (a:Item {id: 'n1'}), (b:Item {id: 'n4'}) CREATE (a)-[:LINK {id: 'r2', weight: 30}]->(b)",
    )
    .unwrap();
    db.query_sql("UPDATE items_sql SET val = 'one-updated', note = NULL WHERE pk = 1")
        .unwrap();
    db.query_sql("INSERT INTO items_sql VALUES (3, 'three', 'new')")
        .unwrap();

    let concurrent = ConcurrentDatabase::new(db);
    let mut pinned = concurrent.begin_read_transaction().unwrap();
    let pinned_epoch = pinned.commit_epoch();

    // Commit a concurrent head advance while `pinned` remains open.
    concurrent
        .query("CREATE (:Item {id: 'future', title: 'invisible-to-pinned'})")
        .unwrap();
    concurrent
        .query("MATCH (n:Item {id: 'n1'}) SET n.score = 999")
        .unwrap();

    // Diff, hydrate, and reference digest all run inside the single pinned tx.
    let diff = pinned
        .query_sql("SELECT * FROM system.branch_changes")
        .unwrap();
    assert!(!diff.rows.is_empty());
    for row in &diff.rows {
        assert_eq!(row["head_revision"], Value::Int(pinned_epoch as i64));
    }
    // Explicit WHERE branch_id = <active> must also stay pinned to the snapshot.
    let diff_by_id = pinned
        .query_sql_with_params(
            "SELECT * FROM system.branch_changes WHERE branch_id = $1",
            &[Value::String(child.id.to_string())],
        )
        .unwrap();
    assert_eq!(change_tuples(&diff_by_id.rows), change_tuples(&diff.rows));
    for row in &diff_by_id.rows {
        assert_eq!(row["head_revision"], Value::Int(pinned_epoch as i64));
    }

    let mut replayed = base_state.clone();
    // Apply in referential order: node creates/updates, rel deletes,
    // rel creates/updates, node deletes, relational upserts/deletes.
    let parsed: Vec<_> = diff
        .rows
        .iter()
        .map(|row| {
            let domain = val_str(row.get("domain_kind").unwrap());
            let schema = val_str(row.get("schema_name").unwrap());
            let key = val_str(row.get("logical_key").unwrap());
            let kind = val_str(row.get("change_kind").unwrap());
            let fields: Option<BTreeSet<String>> = match &row["changed_fields"] {
                Value::String(raw) => {
                    let list: Vec<String> = serde_json::from_str(raw).unwrap();
                    Some(list.into_iter().collect())
                }
                Value::Null => None,
                other => panic!("unexpected changed_fields: {other:?}"),
            };
            (domain, schema, key, kind, fields)
        })
        .collect();

    for (domain, schema, key, kind, fields) in &parsed {
        if *domain == "node" && matches!(*kind, "created" | "updated") {
            let head_props = hydrate_node(&mut pinned, key);
            if *kind == "updated" {
                let base_props = &replayed.nodes[&((*schema).to_string(), (*key).to_string())];
                assert_eq!(diff_keys(base_props, &head_props), fields.clone().unwrap());
            }
            replayed
                .nodes
                .insert(((*schema).to_string(), (*key).to_string()), head_props);
        }
    }
    for (domain, schema, key, kind, _) in &parsed {
        if *domain == "relationship" && *kind == "deleted" {
            replayed
                .rels
                .remove(&((*schema).to_string(), (*key).to_string()));
        }
    }
    for (domain, schema, key, kind, fields) in &parsed {
        if *domain == "relationship" && matches!(*kind, "created" | "updated") {
            let (src, dst, head_props) = hydrate_rel(&mut pinned, key);
            if *kind == "updated" {
                let (_, _, base_props) =
                    &replayed.rels[&((*schema).to_string(), (*key).to_string())];
                assert_eq!(diff_keys(base_props, &head_props), fields.clone().unwrap());
            }
            replayed.rels.insert(
                ((*schema).to_string(), (*key).to_string()),
                (src, dst, head_props),
            );
        }
    }
    for (domain, schema, key, kind, _) in &parsed {
        if *domain == "node" && *kind == "deleted" {
            replayed
                .nodes
                .remove(&((*schema).to_string(), (*key).to_string()));
        }
    }
    for (domain, schema, key, kind, fields) in &parsed {
        if *domain == "relational_row" {
            if *kind == "deleted" {
                replayed
                    .rows
                    .remove(&((*schema).to_string(), (*key).to_string()));
            } else {
                let head_cols = hydrate_sql_row(&pinned, key);
                if *kind == "updated" {
                    let base_cols = &replayed.rows[&((*schema).to_string(), (*key).to_string())];
                    assert_eq!(diff_keys(base_cols, &head_cols), fields.clone().unwrap());
                }
                replayed
                    .rows
                    .insert(((*schema).to_string(), (*key).to_string()), head_cols);
            }
        }
    }

    let reference = snapshot_state(&mut pinned);
    assert!(!reference
        .nodes
        .contains_key(&("Item".into(), "future".into())));
    assert_eq!(replayed.digest(), reference.digest());
}

#[test]
fn branch_changes_handles_out_of_core_checkpointed_relational_rows() {
    let dir = TestDir::new("ooc-relational");
    let config = DatabaseConfig {
        storage_residency_mode: hawdb_storage::config::StorageResidencyMode::OutOfCore,
        ..DatabaseConfig::default()
    };
    let mut db = Database::open_with_config(dir.path(), config).unwrap();
    db.query_sql("CREATE TABLE kv (k BIGINT PRIMARY KEY, v TEXT)")
        .unwrap();
    db.query_sql("INSERT INTO kv VALUES (1, 'one'), (2, 'two')")
        .unwrap();
    db.checkpoint().unwrap();

    let _child = create_child(&mut db, "child");
    db.query_sql("USE BRANCH child").unwrap();
    db.query_sql("UPDATE kv SET v = 'two-mod' WHERE k = 2")
        .unwrap();
    db.query_sql("INSERT INTO kv VALUES (3, 'three')").unwrap();
    db.checkpoint().unwrap();

    let out = db.query_sql("SELECT * FROM system.branch_changes").unwrap();
    assert_eq!(
        change_tuples(&out.rows),
        vec![
            (
                "relational_row".into(),
                "kv".into(),
                "2".into(),
                "updated".into(),
                Some("[\"v\"]".into()),
            ),
            (
                "relational_row".into(),
                "kv".into(),
                "3".into(),
                "created".into(),
                Some("[\"k\",\"v\"]".into()),
            ),
        ]
    );
}

#[test]
fn branch_changes_enforces_row_payload_budgets_and_cancellation() {
    let dir = TestDir::new("budgets");
    let mut db = Database::open(dir.path()).unwrap();
    let _child = create_child(&mut db, "child");
    db.query_sql("USE BRANCH child").unwrap();
    db.query("CREATE (:Item {id: 'a', title: 'first'})")
        .unwrap();
    db.query("CREATE (:Item {id: 'b', title: 'second'})")
        .unwrap();

    let row_err = db
        .query_sql_with_params_bounded("SELECT * FROM system.branch_changes", &[], Some(1))
        .unwrap_err();
    assert!(
        matches!(
            row_err,
            HawDBError::ReadBudgetExceeded(ref e) if e.resource == ReadBudgetResource::Rows
        ),
        "got {row_err:?}"
    );

    let payload_tx = db.begin_read_transaction().unwrap();
    let token = RuntimeCancellationToken::new();
    token.cancel();
    let cancelled = RuntimeTaskContext::without_deadline(token);
    let cancel_err = payload_tx
        .query_sql_with_params_options_context(
            "SELECT * FROM system.branch_changes",
            &[],
            super::QueryStreamOptions::default(),
            &cancelled,
        )
        .unwrap_err();
    assert!(
        matches!(cancel_err, HawDBError::RuntimeTaskStopped(_)),
        "got {cancel_err:?}"
    );
    drop(payload_tx);

    drop(db);
    let payload_cfg = DatabaseConfig {
        max_read_result_payload_bytes: Some(16),
        ..DatabaseConfig::default()
    };
    let mut db = Database::open_with_config(dir.path(), payload_cfg).unwrap();
    db.query_sql("USE BRANCH child").unwrap();
    let payload_err = db
        .query_sql("SELECT * FROM system.branch_changes")
        .unwrap_err();
    assert!(
        matches!(
            payload_err,
            HawDBError::ReadBudgetExceeded(ref e) if e.resource == ReadBudgetResource::PayloadBytes
        ),
        "got {payload_err:?}"
    );
}

#[test]
fn branch_changes_missing_or_corrupt_base_root_fails_closed() {
    let dir = TestDir::new("corrupt-base");
    let mut db = Database::open(dir.path()).unwrap();
    db.query("CREATE (:Item {id: 'a'})").unwrap();
    let child = create_child(&mut db, "child");
    db.query_sql("USE BRANCH child").unwrap();
    db.query("CREATE (:Item {id: 'b'})").unwrap();

    let catalog =
        hawdb_storage::branch_catalog::read_catalog(&dir.path().join("branches/catalog.hawdb"))
            .unwrap();
    let record = catalog
        .branches
        .iter()
        .find(|b| b.id.as_uuid() == child.id)
        .unwrap();
    let digest = hawdb_integrity::Sha256Digest::from_bytes(record.base_root_digest.unwrap());
    let digest_hex = digest.to_string();
    let root_path = find_file_containing(&dir.path().join("branches/objects"), &digest_hex)
        .expect("sealed root object matching base_root_digest");

    let saved = std::fs::read(&root_path).unwrap();
    let mut corrupted = saved.clone();
    corrupted[0] ^= 0xff;
    std::fs::write(&root_path, &corrupted).unwrap();
    let corrupt_err = db
        .query_sql("SELECT * FROM system.branch_changes")
        .unwrap_err();
    assert!(
        matches!(corrupt_err, HawDBError::Storage(ref msg) if msg.contains("corrupt")),
        "expected Storage corrupt error for corrupt base root, got {corrupt_err:?}"
    );

    std::fs::remove_file(&root_path).unwrap();
    let missing_err = db
        .query_sql("SELECT * FROM system.branch_changes")
        .unwrap_err();
    assert!(
        matches!(missing_err, HawDBError::StorageIntegrity(_)),
        "expected StorageIntegrity for missing base root, got {missing_err:?}"
    );

    // Restore so Drop / cleanup stays healthy.
    std::fs::write(&root_path, &saved).unwrap();
}

#[test]
fn branch_changes_aligns_with_postgresql_uuid_null_order_3vl_datetime_and_tx_rules() {
    let dir = TestDir::new("pg_compat");
    let mut db = Database::open(dir.path()).unwrap();
    db.query("CREATE (:Note {id: 'n1', title: 'orig', at: datetime('2026-01-01T00:00:00Z')})")
        .unwrap();
    db.query("CREATE (:Note {id: 'n_del', title: 'bye'})")
        .unwrap();
    db.checkpoint().unwrap();

    let child = create_child(&mut db, "pg_child");
    db.query_sql("USE BRANCH pg_child").unwrap();
    // Deleted node has changed_fields = NULL; created node lists its properties;
    // updated node changes DateTime offset at the same UTC instant.
    db.query("CREATE (:Note {id: 'n2', title: 'new'})").unwrap();
    db.query("MATCH (n:Note {id: 'n_del'}) DELETE n").unwrap();
    db.query("MATCH (n:Note {id: 'n1'}) SET n.at = datetime('2026-01-01T08:00:00+08:00')")
        .unwrap();
    db.checkpoint().unwrap();

    // 1. branch_id / parent_branch_id emit Value::Uuid and match both Uuid and uppercase string.
    let by_uuid = db
        .query_sql_with_params(
            "SELECT branch_id, parent_branch_id, logical_key, changed_fields \
             FROM system.branch_changes WHERE branch_id = $1",
            &[Value::Uuid(child.id)],
        )
        .unwrap();
    assert_eq!(by_uuid.rows.len(), 3);
    assert!(matches!(by_uuid.rows[0].get("branch_id"), Some(Value::Uuid(id)) if *id == child.id));
    assert!(matches!(
        by_uuid.rows[0].get("parent_branch_id"),
        Some(Value::Uuid(_))
    ));

    let by_upper = db
        .query_sql_with_params(
            "SELECT logical_key FROM system.branch_changes WHERE branch_id = $1",
            &[Value::String(child.id.to_string().to_uppercase())],
        )
        .unwrap();
    assert_eq!(by_upper.rows.len(), 3);

    // DateTime offset change at same UTC instant is preserved as updated (not elided).
    let keys: BTreeSet<String> = by_uuid
        .rows
        .iter()
        .map(|row| val_str(row.get("logical_key").unwrap()).to_string())
        .collect();
    assert!(
        keys.iter().any(|k| k.contains("n1") || k == "n1"),
        "expected DateTime offset change on n1 to appear in branch_changes, got {keys:?}"
    );

    // 2. IS NULL, = NULL, and conflicting equalities return 0 rows; IS NOT NULL returns active rows.
    for empty_sql in [
        "SELECT logical_key FROM system.branch_changes WHERE branch_id IS NULL".to_string(),
        "SELECT logical_key FROM system.branch_changes WHERE branch_id = NULL".to_string(),
        format!(
            "SELECT logical_key FROM system.branch_changes WHERE branch_id = '{}' AND branch_id = '{}'",
            child.id,
            hawdb_core::Uuid::from_bytes([9; 16])
        ),
    ] {
        let rows = db.query_sql(&empty_sql).unwrap();
        assert!(rows.rows.is_empty(), "expected 0 rows for {empty_sql}");
    }
    let not_null = db
        .query_sql("SELECT logical_key FROM system.branch_changes WHERE branch_id IS NOT NULL")
        .unwrap();
    assert_eq!(not_null.rows.len(), 3);

    // 3. ORDER BY defaults match PostgreSQL: ASC => NULLS LAST, DESC => NULLS FIRST,
    //    and explicit NULLS FIRST / NULLS LAST overrides work.
    let asc_default = db
        .query_sql("SELECT changed_fields FROM system.branch_changes ORDER BY changed_fields ASC")
        .unwrap();
    assert_eq!(
        asc_default.rows[0].get("changed_fields").unwrap(),
        &Value::String("[\"at\"]".into())
    );
    assert_eq!(
        asc_default.rows[1].get("changed_fields").unwrap(),
        &Value::String("[\"id\",\"title\"]".into())
    );
    assert_eq!(
        asc_default.rows[2].get("changed_fields").unwrap(),
        &Value::Null
    );

    let desc_default = db
        .query_sql("SELECT changed_fields FROM system.branch_changes ORDER BY changed_fields DESC")
        .unwrap();
    assert_eq!(
        desc_default.rows[0].get("changed_fields").unwrap(),
        &Value::Null
    );
    assert_eq!(
        desc_default.rows[1].get("changed_fields").unwrap(),
        &Value::String("[\"id\",\"title\"]".into())
    );
    assert_eq!(
        desc_default.rows[2].get("changed_fields").unwrap(),
        &Value::String("[\"at\"]".into())
    );

    let asc_nulls_first = db
        .query_sql(
            "SELECT changed_fields FROM system.branch_changes ORDER BY changed_fields ASC NULLS FIRST",
        )
        .unwrap();
    assert_eq!(
        asc_nulls_first.rows[0].get("changed_fields").unwrap(),
        &Value::Null
    );

    let desc_nulls_last = db
        .query_sql(
            "SELECT changed_fields FROM system.branch_changes ORDER BY changed_fields DESC NULLS LAST",
        )
        .unwrap();
    assert_eq!(
        desc_nulls_last.rows[2].get("changed_fields").unwrap(),
        &Value::Null
    );

    // 4. SQL 3VL: NOT (changed_fields = ...) and NOT IN exclude NULL rows.
    let not_eq = db
        .query_sql(
            "SELECT logical_key FROM system.branch_changes WHERE NOT (changed_fields = '[\"title\"]')",
        )
        .unwrap();
    assert_eq!(not_eq.rows.len(), 2);
    let not_in = db
        .query_sql(
            "SELECT logical_key FROM system.branch_changes WHERE changed_fields NOT IN ('[\"title\"]')",
        )
        .unwrap();
    assert_eq!(not_in.rows.len(), 2);

    // 5. Read-only DML refusal.
    for dml in [
        "INSERT INTO system.branch_changes (branch_name) VALUES ('x')",
        "UPDATE system.branch_changes SET branch_name = 'x'",
        "DELETE FROM system.branch_changes",
    ] {
        let err = db.query_sql(dml).unwrap_err();
        assert!(
            err.to_string().contains("read-only"),
            "expected read-only refusal for {dml}, got: {err}"
        );
    }

    // 6. Uncommitted write transaction returns a clear scope error.
    let mut tx = db.begin_transaction().unwrap();
    let tx_err = tx
        .query_sql("SELECT * FROM system.branch_changes")
        .unwrap_err();
    assert!(
        tx_err.to_string().contains("uncommitted write transaction"),
        "unexpected write-tx error: {tx_err}"
    );
}

#[test]
fn branch_changes_reports_cross_label_endpoint_moves_on_pinned_snapshot() {
    let dir = TestDir::new("cross-label-move");
    let mut db = Database::open(dir.path()).unwrap();
    db.query("CREATE (:Src {id: 's'}), (:Dst {id: 'd'}), (:Person {id: 'x'}), (:Team {id: 'x'})")
        .unwrap();
    db.query(
        "MATCH (s:Src {id: 's'}), (p:Person {id: 'x'}) CREATE (s)-[:ASSIGNED {id: 'e_target', role: 'owner'}]->(p)",
    )
    .unwrap();
    db.query(
        "MATCH (p:Person {id: 'x'}), (d:Dst {id: 'd'}) CREATE (p)-[:OWNS {id: 'e_source', rank: 1}]->(d)",
    )
    .unwrap();

    let child = create_child(&mut db, "child");
    db.query_sql("USE BRANCH child").unwrap();

    // Move target endpoint from (:Person {id: 'x'}) to (:Team {id: 'x'}) with
    // identical relationship type, logical id, and properties.
    db.query("MATCH (:Src {id: 's'})-[r:ASSIGNED {id: 'e_target'}]->(:Person {id: 'x'}) DELETE r")
        .unwrap();
    db.query(
        "MATCH (s:Src {id: 's'}), (t:Team {id: 'x'}) CREATE (s)-[:ASSIGNED {id: 'e_target', role: 'owner'}]->(t)",
    )
    .unwrap();

    // Move source endpoint from (:Person {id: 'x'}) to (:Team {id: 'x'}) with
    // identical relationship type, logical id, and properties.
    db.query("MATCH (:Person {id: 'x'})-[r:OWNS {id: 'e_source'}]->(:Dst {id: 'd'}) DELETE r")
        .unwrap();
    db.query(
        "MATCH (t:Team {id: 'x'}), (d:Dst {id: 'd'}) CREATE (t)-[:OWNS {id: 'e_source', rank: 1}]->(d)",
    )
    .unwrap();

    // Pin a read snapshot, then advance the branch head with another write to
    // verify system.branch_changes reads the pinned snapshot.
    let pinned = db.begin_read_transaction().unwrap();
    db.query("CREATE (:Marker {id: 'after_pin'})").unwrap();

    let pinned_out = pinned
        .query_sql("SELECT * FROM system.branch_changes")
        .unwrap();
    let expected_moves = vec![
        (
            "relationship".to_string(),
            "ASSIGNED".to_string(),
            "e_target".to_string(),
            "deleted".to_string(),
            None,
        ),
        (
            "relationship".to_string(),
            "ASSIGNED".to_string(),
            "e_target".to_string(),
            "created".to_string(),
            Some("[\"id\",\"role\"]".to_string()),
        ),
        (
            "relationship".to_string(),
            "OWNS".to_string(),
            "e_source".to_string(),
            "deleted".to_string(),
            None,
        ),
        (
            "relationship".to_string(),
            "OWNS".to_string(),
            "e_source".to_string(),
            "created".to_string(),
            Some("[\"id\",\"rank\"]".to_string()),
        ),
    ];
    assert_eq!(change_tuples(&pinned_out.rows), expected_moves);
    drop(pinned);

    // Querying the live head from main via WHERE branch_id = $1 sees both the
    // cross-label endpoint moves and the post-pin Marker node.
    db.query_sql("USE BRANCH main").unwrap();
    let live_out = db
        .query_sql_with_params(
            "SELECT * FROM system.branch_changes WHERE branch_id = $1",
            &[Value::String(child.id.to_string())],
        )
        .unwrap();
    let mut expected_live = vec![(
        "node".to_string(),
        "Marker".to_string(),
        "after_pin".to_string(),
        "created".to_string(),
        Some("[\"id\"]".to_string()),
    )];
    expected_live.extend(expected_moves);
    assert_eq!(change_tuples(&live_out.rows), expected_live);
}

fn find_file_containing(dir: &std::path::Path, needle: &str) -> Option<PathBuf> {
    for entry in std::fs::read_dir(dir).ok()? {
        let entry = entry.ok()?;
        let path = entry.path();
        if path.is_dir() {
            if let Some(found) = find_file_containing(&path, needle) {
                return Some(found);
            }
        } else if path
            .file_name()
            .and_then(|name| name.to_str())
            .is_some_and(|name| name.contains(needle))
        {
            return Some(path);
        }
    }
    None
}
