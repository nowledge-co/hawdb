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

#[test]
fn transaction_rollback_discards_buffered_mutations() {
    let mut db = Database::new();
    {
        let mut tx = db.begin_transaction().unwrap();
        tx.query("CREATE (:Memory {id: 1, title: 'Graph foundations'})")
            .unwrap();
        let staged = tx
            .query("MATCH (m:Memory) WHERE m.id = 1 RETURN m.title AS title")
            .unwrap();
        assert_eq!(
            staged.rows[0].get("title"),
            Some(&Value::String("Graph foundations".to_string()))
        );
        tx.rollback();
    }

    let output = db
        .query("MATCH (m:Memory) WHERE m.id = 1 RETURN m.title AS title")
        .unwrap();
    assert!(output.rows.is_empty());
}

#[test]
fn transaction_commit_applies_buffered_mutations() {
    let mut db = Database::new();
    let output = {
        let mut tx = db.begin_transaction().unwrap();
        tx.query("CREATE (:Memory {id: 1, title: 'Graph foundations'})")
            .unwrap();
        tx.query(
            "CREATE (:Memory {id: 2, title: 'Runtime strategy'})-[:MENTIONS]->(:Entity {id: 10, name: 'Rust'})",
        )
        .unwrap();
        tx.commit().unwrap()
    };

    assert_eq!(output.rows.len(), 2);
    let output = db
        .query(
            "MATCH (m:Memory)-[:MENTIONS]->(e:Entity) WHERE e.id = 10 RETURN m.title AS memory, e.name AS entity",
        )
        .unwrap();
    assert_eq!(output.rows.len(), 1);
    assert_eq!(
        output.rows[0].get("memory"),
        Some(&Value::String("Runtime strategy".to_string()))
    );
}

#[test]
fn transaction_commit_replays_as_one_wal_batch() {
    let path = unique_test_dir("transaction_batch_wal");
    {
        let mut db = Database::open(&path).unwrap();
        let mut tx = db.begin_transaction().unwrap();
        tx.query("CREATE (:Memory {id: 1, title: 'Graph foundations'})")
            .unwrap();
        tx.query(
            "CREATE (:Memory {id: 2, title: 'Runtime strategy'})-[:MENTIONS]->(:Entity {id: 10, name: 'Rust'})",
        )
        .unwrap();
        tx.commit().unwrap();
    }

    let wal = read_test_wal(&path).unwrap();
    // Engine bootstrap is already checkpointed; count the private user WAL.
    assert_eq!(wal.lines().count(), 1);
    assert!(wal.contains("\tbatch\t"));
    {
        let mut db = Database::open(&path).unwrap();
        let output = db
            .query(
                "MATCH (m:Memory)-[:MENTIONS]->(e:Entity) RETURN m.title AS memory, e.name AS entity",
            )
            .unwrap();
        assert_eq!(output.rows.len(), 1);
        assert_eq!(
            output.rows[0].get("entity"),
            Some(&Value::String("Rust".to_string()))
        );
    }
    std::fs::remove_dir_all(path).unwrap();
}

#[test]
fn transaction_reads_own_writes_and_commits_exact_staged_operations() {
    let mut db = Database::new();
    db.query("CREATE (:Memory {id: 1, state: 'old'})").unwrap();

    {
        let mut tx = db.begin_transaction().unwrap();
        tx.query("CREATE (:Memory {id: 2, state: 'created'})")
            .unwrap();
        let created = tx
            .query("MATCH (m:Memory) WHERE m.id = 2 RETURN m.state AS state")
            .unwrap();
        assert_eq!(
            created.rows[0].get("state"),
            Some(&Value::String("created".to_string()))
        );

        tx.query("MATCH (m:Memory) WHERE m.id = 1 SET m.state = 'staged'")
            .unwrap();
        tx.query("MATCH (m:Memory) WHERE m.state = 'staged' SET m.marker = 'matched-staged-state'")
            .unwrap();

        let returned = tx
            .query(
                "MATCH (m:Memory) WHERE m.id = 2 SET m.state = 'returned' RETURN m.id AS id, m.state AS state",
            )
            .unwrap();
        assert_eq!(returned.rows.len(), 1);
        assert_eq!(returned.rows[0].get("id"), Some(&Value::Int(2)));
        assert_eq!(
            returned.rows[0].get("state"),
            Some(&Value::String("returned".to_string()))
        );

        let staged = tx
            .query(
                "MATCH (m:Memory) WHERE m.marker = 'matched-staged-state' RETURN m.id AS id, m.state AS state",
            )
            .unwrap();
        assert_eq!(staged.rows.len(), 1);
        assert_eq!(staged.rows[0].get("id"), Some(&Value::Int(1)));
        assert_eq!(
            staged.rows[0].get("state"),
            Some(&Value::String("staged".to_string()))
        );

        tx.commit().unwrap();
    }

    let committed = db
        .query(
            "MATCH (m:Memory) WHERE m.marker = 'matched-staged-state' RETURN m.id AS id, m.state AS state",
        )
        .unwrap();
    assert_eq!(committed.rows.len(), 1);
    assert_eq!(committed.rows[0].get("id"), Some(&Value::Int(1)));
    assert_eq!(
        committed.rows[0].get("state"),
        Some(&Value::String("staged".to_string()))
    );
    let returned = db
        .query("MATCH (m:Memory) WHERE m.id = 2 RETURN m.state AS state")
        .unwrap();
    assert_eq!(
        returned.rows[0].get("state"),
        Some(&Value::String("returned".to_string()))
    );
}

#[test]
fn transaction_commit_updates_property_index() {
    let mut db = Database::new();
    db.query("CREATE INDEX ON :Memory(id)").unwrap();
    {
        let mut tx = db.begin_transaction().unwrap();
        tx.query("CREATE (:Memory {id: 42, title: 'Indexed memory'})")
            .unwrap();
        for id in 100..116 {
            tx.query(&format!(
                "CREATE (:Memory {{id: {id}, title: 'Indexed extra {id}'}})"
            ))
            .unwrap();
        }
        tx.commit().unwrap();
    }

    let explain = db
        .explain_query("MATCH (m:Memory) WHERE m.id = 42 RETURN m.title AS title")
        .unwrap();
    assert!(explain.trace.selected_plan.contains("IndexNodeSeek"));
    let output = db
        .query("MATCH (m:Memory) WHERE m.id = 42 RETURN m.title AS title")
        .unwrap();
    assert_eq!(
        output.rows[0].get("title"),
        Some(&Value::String("Indexed memory".to_string()))
    );
}

#[test]
fn readme_open_database_example_returns_the_linked_note() {
    let mut db = Database::new();
    let mut note = BTreeMap::new();
    note.insert(
        "title".to_string(),
        Value::String("Graph foundations".to_string()),
    );

    let mut tx = db.begin_transaction().unwrap();
    tx.query_with_params(
        "CREATE (:Note {title: $title})-[:MENTIONS]->(:Entity {name: 'context layer'})",
        &note,
    )
    .unwrap();
    tx.commit().unwrap();

    let found = db
        .query(
            "MATCH (note:Note)-[:MENTIONS]->(entity:Entity)
             RETURN note.title AS title, entity.name AS name
             ORDER BY title",
        )
        .unwrap();
    assert_eq!(
        found.rows[0].get("title"),
        Some(&Value::String("Graph foundations".to_string()))
    );
    assert_eq!(
        found.rows[0].get("name"),
        Some(&Value::String("context layer".to_string()))
    );
}

#[test]
fn fast_adopt_relational_commit_preserves_recovery_rollback_errors_and_mixed_fallback() {
    let dir = super::unique_test_dir("fast_adopt_rel_commit");
    let mut db = Database::open(&dir).unwrap();
    db.query_sql("CREATE TABLE acct (id BIGINT PRIMARY KEY, bal BIGINT NOT NULL, tag TEXT)")
        .unwrap();
    db.query_sql("CREATE INDEX acct_tag ON acct (tag)").unwrap();

    // 1. Fast-adopt commit across INSERT + UPDATE + duplicate-PK error caught mid-tx.
    {
        let mut tx = db.begin_transaction().unwrap();
        tx.query_sql_with_params(
            "INSERT INTO acct (id, bal, tag) VALUES ($1, $2, $3)",
            &[Value::Int(1), Value::Int(100), Value::String("a".into())],
        )
        .unwrap();
        let dup = tx.query_sql_with_params(
            "INSERT INTO acct (id, bal, tag) VALUES ($1, $2, $3)",
            &[Value::Int(1), Value::Int(999), Value::String("bad".into())],
        );
        assert!(dup.is_err());
        tx.query_sql_with_params(
            "UPDATE acct SET bal = bal + $1 WHERE id = $2",
            &[Value::Int(25), Value::Int(1)],
        )
        .unwrap();
        tx.query_sql_with_params(
            "INSERT INTO acct (id, bal, tag) VALUES ($1, $2, $3)",
            &[Value::Int(2), Value::Int(50), Value::String("b".into())],
        )
        .unwrap();
        tx.commit().unwrap();
    }

    // 2. Explicit rollback leaves zero residue.
    {
        let mut tx = db.begin_transaction().unwrap();
        tx.query_sql_with_params(
            "INSERT INTO acct (id, bal, tag) VALUES ($1, $2, $3)",
            &[Value::Int(3), Value::Int(77), Value::String("rb".into())],
        )
        .unwrap();
        tx.rollback();
    }

    // 3. Mixed graph + relational tx falls back cleanly and publishes both atomically.
    {
        let mut tx = db.begin_transaction().unwrap();
        tx.query("CREATE (:Audit {step: 'mixed'})").unwrap();
        tx.query_sql_with_params(
            "INSERT INTO acct (id, bal, tag) VALUES ($1, $2, $3)",
            &[Value::Int(4), Value::Int(10), Value::String("m".into())],
        )
        .unwrap();
        tx.commit().unwrap();
    }

    // 4. Verify live state and secondary index lookup.
    let rows = db
        .query_sql("SELECT id, bal, tag FROM acct ORDER BY id")
        .unwrap();
    assert_eq!(rows.rows.len(), 3);
    assert_eq!(rows.rows[0].get("bal"), Some(&Value::Int(125)));
    assert_eq!(rows.rows[1].get("bal"), Some(&Value::Int(50)));
    assert_eq!(rows.rows[2].get("bal"), Some(&Value::Int(10)));
    let by_tag = db.query_sql("SELECT id FROM acct WHERE tag = 'b'").unwrap();
    assert_eq!(by_tag.rows.len(), 1);
    assert_eq!(by_tag.rows[0].get("id"), Some(&Value::Int(2)));
    assert!(db
        .query_sql("SELECT id FROM acct WHERE tag = 'bad'")
        .unwrap()
        .rows
        .is_empty());
    drop(db);

    // 5. Reopen from durable WAL to confirm 100% crash/replay parity.
    let mut reopened = Database::open(&dir).unwrap();
    let recovered = reopened
        .query_sql("SELECT id, bal, tag FROM acct ORDER BY id")
        .unwrap();
    assert_eq!(recovered.rows, rows.rows);
    let audit = reopened
        .query("MATCH (a:Audit) RETURN a.step AS step")
        .unwrap();
    assert_eq!(
        audit.rows[0].get("step"),
        Some(&Value::String("mixed".into()))
    );
}
