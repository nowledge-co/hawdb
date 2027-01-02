// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

//! Relationship CREATE and MERGE between nodes bound by a general read
//! (#1790): `IN` lists, pattern predicates, `UNWIND` rows and self-loops.
//! Expected effects and rows were checked against Ladybug.

use super::set_expressions::{column, on_every_surface, params, string};
use super::*;

const NODES: &[&str] = &[
    "CREATE (:Owner {id: 'o'})",
    "CREATE (:Item {id: 'a', name: 'Alpha'})",
    "CREATE (:Item {id: 'b', name: 'Be'})",
];
const LINKS: &str = "MATCH (o)-[r:HAS]->(i) RETURN o.id AS source, i.id AS target, \
    r.w AS w, r.k AS k ORDER BY source, target, w, k";

fn ids(values: &[&str]) -> Value {
    Value::List(values.iter().map(|value| string(value)).collect())
}

fn links(rows: &[BTreeMap<String, Value>]) -> Vec<(Value, Value, Value, Value)> {
    rows.iter()
        .map(|row| {
            (
                row["source"].clone(),
                row["target"].clone(),
                row["w"].clone(),
                row["k"].clone(),
            )
        })
        .collect()
}

fn link(source: &str, target: &str, w: Value, k: Value) -> (Value, Value, Value, Value) {
    (string(source), string(target), w, k)
}

/// `IN $list` selects the targets: one relationship per matched node, a
/// missing or repeated id adds nothing, and a second run merges every one.
#[test]
fn merge_from_an_in_list_creates_once_per_matched_pair() {
    let statement = "MATCH (o:Owner {id: $owner}), (i:Item) WHERE i.id IN $items \
        MERGE (o)-[r:HAS]->(i) ON CREATE SET r.w = 1.0, r.k = $key";
    let parameters = params(&[
        ("owner", string("o")),
        ("items", ids(&["a", "missing", "b", "a"])),
        ("key", string("k1")),
    ]);
    let expected = vec![
        link("o", "a", Value::Float(1.0), string("k1")),
        link("o", "b", Value::Float(1.0), string("k1")),
    ];
    on_every_surface(
        NODES,
        statement,
        &parameters,
        LINKS,
        |surface, _, stored| {
            assert_eq!(links(&stored), expected, "{surface}");
        },
    );
    let mut setup = NODES.to_vec();
    let first_run = "MATCH (o:Owner {id: 'o'}), (i:Item) WHERE i.id IN ['a'] \
        MERGE (o)-[r:HAS]->(i) ON CREATE SET r.w = 2.0, r.k = 'old'";
    setup.push(first_run);
    // The existing relationship is reused: ON CREATE does not run again.
    on_every_surface(
        &setup,
        statement,
        &parameters,
        LINKS,
        |surface, _, stored| {
            assert_eq!(
                links(&stored),
                vec![
                    link("o", "a", Value::Float(2.0), string("old")),
                    link("o", "b", Value::Float(1.0), string("k1")),
                ],
                "{surface}"
            );
        },
    );
}

/// `UNWIND` rows drive a CREATE: one relationship and one returned row per
/// matched row, with property values read from the row.
#[test]
fn create_from_unwind_rows_returns_one_row_per_created_relationship() {
    on_every_surface(
        NODES,
        "MATCH (o:Owner {id: $owner}) UNWIND $items AS item MATCH (i:Item {id: item}) \
         CREATE (o)-[:HAS {w: $w, k: item}]->(i) RETURN i.id AS id",
        &params(&[
            ("owner", string("o")),
            ("items", ids(&["a", "b", "missing", "a"])),
            ("w", Value::Float(3.0)),
        ]),
        LINKS,
        |surface, returned, stored| {
            let mut returned = column(&returned, "id");
            returned.sort();
            assert_eq!(
                returned,
                [string("a"), string("a"), string("b")],
                "{surface}"
            );
            assert_eq!(
                links(&stored),
                vec![
                    link("o", "a", Value::Float(3.0), string("a")),
                    link("o", "a", Value::Float(3.0), string("a")),
                    link("o", "b", Value::Float(3.0), string("b")),
                ],
                "{surface}"
            );
        },
    );
    // A property read from a matched node, and an incoming pattern.
    on_every_surface(
        NODES,
        "MATCH (o:Owner {id: 'o'}), (i:Item) CREATE (i)<-[:HAS {w: 5, k: i.name}]-(o)",
        &BTreeMap::new(),
        LINKS,
        |surface, _, stored| {
            assert_eq!(
                links(&stored),
                vec![
                    link("o", "a", Value::Int(5), string("Alpha")),
                    link("o", "b", Value::Int(5), string("Be")),
                ],
                "{surface}"
            );
        },
    );
}

/// Later rows see the relationships earlier rows merged.
#[test]
fn merge_from_unwind_rows_reuses_a_relationship_an_earlier_row_created() {
    on_every_surface(
        NODES,
        "UNWIND $items AS item MATCH (o:Owner {id: 'o'}), (i:Item {id: item}) \
         MERGE (o)-[r:HAS {k: 'u'}]->(i) RETURN i.id AS id",
        &params(&[("items", ids(&["a", "a"]))]),
        LINKS,
        |surface, returned, stored| {
            assert_eq!(
                column(&returned, "id"),
                [string("a"), string("a")],
                "{surface}"
            );
            assert_eq!(
                links(&stored),
                vec![link("o", "a", Value::Null, string("u"))],
                "{surface}"
            );
        },
    );
}

/// `NOT EXISTS { ... }` guards the CREATE, so a repeated statement is a no-op.
#[test]
fn create_guarded_by_a_pattern_predicate_runs_once() {
    let statement = "MATCH (o:Owner {id: $owner}), (i:Item {id: $item}) \
        WHERE NOT EXISTS { MATCH (o)-[:HAS]->(i) } CREATE (o)-[:HAS {k: $key}]->(i)";
    let parameters = params(&[
        ("owner", string("o")),
        ("item", string("a")),
        ("key", string("first")),
    ]);
    let expected = vec![link("o", "a", Value::Null, string("first"))];
    on_every_surface(
        NODES,
        statement,
        &parameters,
        LINKS,
        |surface, _, stored| {
            assert_eq!(links(&stored), expected, "{surface}");
        },
    );
    let mut db = Database::new();
    for query in NODES {
        db.query(query).unwrap();
    }
    db.query_with_params(statement, &parameters).unwrap();
    let epoch = db.commit_epoch().unwrap();
    db.query_with_params(statement, &parameters).unwrap();
    assert_eq!(db.commit_epoch().unwrap(), epoch);
    let stored = db.query(LINKS).unwrap().rows.into_rows();
    assert_eq!(links(&stored), expected);
}

/// A node at both ends of the pattern; MERGE reuses the loop. Ladybug's
/// self-loop MERGE neither returns nor creates a row, which HawDB does not
/// reproduce.
#[test]
fn self_loops_create_and_merge() {
    let read = "MATCH (a)-[r:LINK]->(b) RETURN a.id AS a, b.id AS b, r.n AS n ORDER BY n";
    on_every_surface(
        NODES,
        "MATCH (i:Item {id: 'a'}) CREATE (i)-[:LINK {n: 1}]->(i)",
        &BTreeMap::new(),
        read,
        |surface, _, stored| {
            assert_eq!(column(&stored, "a"), [string("a")], "{surface}");
            assert_eq!(column(&stored, "b"), [string("a")], "{surface}");
        },
    );
    let mut db = Database::new();
    for query in NODES {
        db.query(query).unwrap();
    }
    for _ in 0..2 {
        db.query("MATCH (i:Item {id: 'b'}) MERGE (i)-[l:LINK {n: 9}]->(i)")
            .unwrap();
    }
    let rows = db.query(read).unwrap().rows.into_rows();
    assert_eq!(column(&rows, "n"), [Value::Int(9)]);
    assert_eq!(column(&rows, "a"), [string("b")]);
}

#[test]
fn refusals_write_nothing() {
    let mut db = Database::new_with_config(DatabaseConfig {
        mutation_limits: crate::store::MutationLimits {
            max_affected_rows: NonZeroUsize::new(1).unwrap(),
            ..Default::default()
        },
        ..Default::default()
    });
    for query in NODES {
        db.query(query).unwrap();
    }
    for statement in [
        // Two matched rows exceed the one-row budget.
        "MATCH (o:Owner), (i:Item) WHERE i.id IN ['a', 'b'] CREATE (o)-[:HAS]->(i)",
        // A type error in any row.
        "MATCH (o:Owner), (i:Item) WHERE i.id IN ['a'] CREATE (o)-[:HAS {w: i.name + 1}]->(i)",
        // The created relationship is not readable by RETURN.
        "MATCH (o:Owner), (i:Item) WHERE i.id IN ['a'] CREATE (o)-[r:HAS]->(i) RETURN r",
        // ON MATCH SET is not evaluated over rows yet.
        "MATCH (o:Owner), (i:Item) WHERE i.id IN ['a'] MERGE (o)-[r:HAS]->(i) \
         ON MATCH SET r.k = 'm'",
        // New endpoint nodes are not created from rows.
        "MATCH (o:Owner) WHERE o.id IN ['o'] CREATE (o)-[:HAS]->(:Item {id: 'new'})",
    ] {
        assert!(db.query(statement).is_err(), "{statement}");
        assert!(db.query(LINKS).unwrap().rows.is_empty(), "{statement}");
    }
    assert_eq!(
        db.query("MATCH (i:Item) RETURN count(i) AS n")
            .unwrap()
            .rows[0]
            .get("n"),
        Some(&Value::Int(2))
    );
}

#[test]
fn relationship_constraints_and_explain() {
    let mut db = Database::new();
    for query in NODES {
        db.query(query).unwrap();
    }
    db.query("CREATE CONSTRAINT ON -[:HAS(k)]-> ASSERT UNIQUE")
        .unwrap();
    let error = db
        .query(
            "MATCH (o:Owner), (i:Item) WHERE i.id IN ['a', 'b'] CREATE (o)-[:HAS {k: 'same'}]->(i)",
        )
        .unwrap_err();
    assert!(
        error.to_string().to_lowercase().contains("unique"),
        "{error}"
    );
    assert!(db.query(LINKS).unwrap().rows.is_empty());

    let output = db
        .query("EXPLAIN MATCH (o:Owner), (i:Item) WHERE i.id IN ['a'] CREATE (o)-[:HAS]->(i)")
        .unwrap();
    let plan = format!("{:?}", output.rows);
    assert!(plan.contains("MatchSetExec"), "{plan}");
    assert!(plan.contains("create=(o)-[:HAS]->(i)"), "{plan}");
    assert!(db.query(LINKS).unwrap().rows.is_empty());
}

/// A row whose endpoint is NULL (an unmatched OPTIONAL MATCH) writes nothing,
/// for CREATE and MERGE alike; the other rows still write and are returned.
#[test]
fn rows_with_a_null_endpoint_write_nothing() {
    let setup = [NODES, &["CREATE (:Owner {id: 'lonely'})"]].concat();
    for (statement, kind) in [
        (
            "MATCH (o:Owner) OPTIONAL MATCH (o)-[:PREFERS]->(i:Item) \
             CREATE (o)-[:HAS {k: o.id}]->(i) RETURN o.id AS id",
            "create",
        ),
        (
            "MATCH (o:Owner) OPTIONAL MATCH (o)-[:PREFERS]->(i:Item) \
             MERGE (o)-[r:HAS {k: o.id}]->(i) RETURN o.id AS id",
            "merge",
        ),
    ] {
        let mut setup = setup.clone();
        setup.push("MATCH (o:Owner {id: 'o'}), (i:Item {id: 'b'}) CREATE (o)-[:PREFERS]->(i)");
        on_every_surface(
            &setup,
            statement,
            &BTreeMap::new(),
            LINKS,
            |surface, returned, stored| {
                // Both owners are returned; only the one with an item writes.
                let mut ids = column(&returned, "id");
                ids.sort();
                assert_eq!(ids, [string("lonely"), string("o")], "{surface} {kind}");
                assert_eq!(
                    links(&stored),
                    vec![link("o", "b", Value::Null, string("o"))],
                    "{surface} {kind}"
                );
            },
        );
    }
}

const PAIR: &[&str] = &[
    "CREATE (:A {id: 1})",
    "CREATE (:B {id: 2})",
    "CREATE (:C {id: 3})",
    "CREATE (:C {id: 4})",
    "MATCH (a:A), (b:B) CREATE (a)-[:R {k: 1, n: 0}]->(b)",
];
const COUNTS: &str = "MATCH (a:A)-[r:R]->(b:B) RETURN r.n AS n ORDER BY n";
const REPEATED: &str = "MATCH (a:A {id:$a}), (b:B {id:$b}), (c:C) MERGE (a)-[r:R {k: 1}]->(b) ON CREATE SET r.n = 0 ON MATCH SET r.n = r.n + 1 RETURN r.n AS n";

/// Independent extra node matches keep repeated input rows for relationship
/// `MERGE ... ON MATCH SET`, returning each row's post-update value (#1808).
#[test]
fn relationship_merge_on_match_keeps_repeated_input_rows() {
    let parameters = params(&[("a", Value::Int(1)), ("b", Value::Int(2))]);
    for (setup, expected_rows, stored_count) in [
        (PAIR, vec![Value::Int(1), Value::Int(2)], 2),
        (&PAIR[..4], vec![Value::Int(0), Value::Int(1)], 1),
    ] {
        on_every_surface(
            setup,
            REPEATED,
            &parameters,
            COUNTS,
            |surface, rows, stored| {
                assert_eq!(column(&rows, "n"), expected_rows, "{surface}");
                assert_eq!(
                    column(&stored, "n"),
                    vec![Value::Int(stored_count)],
                    "{surface}"
                );
            },
        );
    }
}

/// Relationship `MERGE ... ON MATCH SET` updates every matching parallel edge
/// for every input row, leaving non-matching edges untouched (#1808).
#[test]
fn relationship_merge_on_match_updates_all_matching_edges() {
    let mut setup = PAIR.to_vec();
    setup.push("MATCH (a:A), (b:B) CREATE (a)-[:R {k: 1, n: 10}]->(b)");
    setup.push("MATCH (a:A), (b:B) CREATE (a)-[:R {k: 2, n: 20}]->(b)");
    for (statement, expected_rows, stored_n) in [
        (
            "MATCH (a:A), (b:B) MERGE (a)-[r:R {k: 1}]->(b) ON MATCH SET r.n = r.n + 1 RETURN r.n AS n",
            vec![Value::Int(1), Value::Int(11)],
            vec![Value::Int(1), Value::Int(11), Value::Int(20)],
        ),
        (
            REPEATED,
            vec![Value::Int(1), Value::Int(2), Value::Int(11), Value::Int(12)],
            vec![Value::Int(2), Value::Int(12), Value::Int(20)],
        ),
    ] {
        let parameters = params(&[("a", Value::Int(1)), ("b", Value::Int(2))]);
        on_every_surface(&setup, statement, &parameters, COUNTS, |surface, rows, stored| {
            let mut values = column(&rows, "n");
            values.sort_by_key(|value| match value {
                Value::Int(n) => *n,
                other => panic!("expected integer, got {other:?}"),
            });
            assert_eq!(values, expected_rows, "{surface}");
            assert_eq!(column(&stored, "n"), stored_n, "{surface}");
        });
    }
}

/// Per-row `ON MATCH SET` updates remain visible to subsequent rows even when
/// they change a match key, and without `RETURN` still persist every update (#1808).
#[test]
fn relationship_merge_on_match_key_change_and_no_return() {
    let parameters = params(&[("a", Value::Int(1)), ("b", Value::Int(2))]);
    let no_return = &REPEATED[..REPEATED.find(" RETURN").unwrap()];
    on_every_surface(
        PAIR,
        no_return,
        &parameters,
        COUNTS,
        |surface, rows, stored| {
            assert_eq!(rows.len(), 2, "{surface}");
            assert_eq!(column(&stored, "n"), vec![Value::Int(2)], "{surface}");
        },
    );

    let rekey = "MATCH (a:A {id:$a}), (b:B {id:$b}), (c:C)         MERGE (a)-[r:R {k: 1}]->(b) ON CREATE SET r.n = 0 ON MATCH SET r.k = 2         RETURN c.id AS c, r.k AS k ORDER BY c";
    let read_keys = "MATCH (:A)-[r:R]->(:B) RETURN r.k AS k, r.n AS n ORDER BY k";
    on_every_surface(
        PAIR,
        rekey,
        &parameters,
        read_keys,
        |surface, rows, stored| {
            assert_eq!(
                column(&rows, "c"),
                vec![Value::Int(3), Value::Int(4)],
                "{surface}"
            );
            assert_eq!(
                column(&rows, "k"),
                vec![Value::Int(2), Value::Int(1)],
                "{surface}"
            );
            assert_eq!(
                column(&stored, "k"),
                vec![Value::Int(1), Value::Int(2)],
                "{surface}"
            );
            assert_eq!(
                column(&stored, "n"),
                vec![Value::Int(0), Value::Int(0)],
                "{surface}"
            );
        },
    );

    let mut db = Database::new();
    for query in PAIR {
        db.query(query).unwrap();
    }
    let bad_queries = [
        "MATCH (a:A {id:1}), (b:B {id:2}), (c:C) MERGE (a)-[r:R {k: 1}]->(b) ON MATCH SET r.n = r.n + 1.5",
        "MATCH (a:A {id:1}), (b:B {id:2}), (c:C) MERGE (a)-[:R {k: 1}]->(b) ON MATCH SET r.n = 1",
        "MATCH (a:A {id:1}), (b:B {id:2}), (c:C) MERGE (a)-[r:R {k: 1}]->(b) ON MATCH SET a.n = 1",
        "UNWIND [3, 4] AS cid MATCH (a:A {id:1}), (b:B {id:2}), (c:C {id: cid}) MERGE (a)-[r:R {k: 1}]->(b) ON MATCH SET r.n = r.n + 1",
    ];
    for query in bad_queries {
        assert!(db.query(query).is_err(), "{query}");
    }
    assert_eq!(
        column(
            &db.query(COUNTS)
                .unwrap()
                .rows
                .iter()
                .map(|r| r.to_owned_row())
                .collect::<Vec<_>>(),
            "n"
        ),
        vec![Value::Int(0)]
    );
}

/// Exceeding `max_affected_rows` across repeated parallel-edge `ON MATCH`
/// updates fails atomically without persisting partial increments (#1808).
#[test]
fn relationship_merge_on_match_parallel_edges_respect_affected_row_limit() {
    let mut setup = PAIR.to_vec();
    setup.push("MATCH (a:A), (b:B) CREATE (a)-[:R {k: 1, n: 10}]->(b)");
    let mut db = Database::new_with_config(DatabaseConfig {
        mutation_limits: crate::store::MutationLimits {
            max_affected_rows: NonZeroUsize::new(2).unwrap(),
            ..Default::default()
        },
        ..Default::default()
    });
    for query in setup {
        db.query(query).unwrap();
    }
    let error = db
        .query_with_params(
            REPEATED,
            &params(&[("a", Value::Int(1)), ("b", Value::Int(2))]),
        )
        .unwrap_err();
    assert!(
        error.to_string().contains("max_mutation_affected_rows"),
        "{error}"
    );
    let stored = db
        .query(COUNTS)
        .unwrap()
        .rows
        .iter()
        .map(|row| row.to_owned_row())
        .collect::<Vec<_>>();
    assert_eq!(column(&stored, "n"), vec![Value::Int(0), Value::Int(10)]);
}

/// Creating a relationship of a previously unregistered type via row-evaluated
/// `MERGE ... ON CREATE ... ON MATCH ... RETURN type(r)` must report the new
/// type instead of falling back to an unrelated existing type id (#1808).
#[test]
fn relationship_merge_on_match_returns_unregistered_relationship_type() {
    let setup = [
        "CREATE (:A {id: 1})",
        "CREATE (:B {id: 2})",
        "CREATE (:C {id: 3})",
        "CREATE (:C {id: 4})",
        "MATCH (a:A), (b:B) CREATE (a)-[:KNOWS]->(b)",
    ];
    let query = "MATCH (a:A {id:$a}), (b:B {id:$b}), (c:C)         MERGE (a)-[r:NEW_REL {k: 1}]->(b)         ON CREATE SET r.n = 0         ON MATCH SET r.n = r.n + 1         RETURN type(r) AS t, r.n AS n ORDER BY n";
    let parameters = params(&[("a", Value::Int(1)), ("b", Value::Int(2))]);
    let read = "MATCH (:A)-[r:NEW_REL]->(:B) RETURN type(r) AS t, r.n AS n";
    on_every_surface(&setup, query, &parameters, read, |surface, rows, stored| {
        assert_eq!(
            column(&rows, "t"),
            vec![string("NEW_REL"), string("NEW_REL")],
            "{surface}"
        );
        assert_eq!(
            column(&rows, "n"),
            vec![Value::Int(0), Value::Int(1)],
            "{surface}"
        );
        assert_eq!(column(&stored, "t"), vec![string("NEW_REL")], "{surface}");
        assert_eq!(column(&stored, "n"), vec![Value::Int(1)], "{surface}");
    });
}

/// Relationship table property defaults must be visible to both subsequent
/// `ON MATCH SET` rows and `RETURN` projections on the creating statement (#1808).
#[test]
fn relationship_merge_on_match_applies_relationship_property_defaults() {
    let setup = [
        "CREATE RELATIONSHIP TABLE R",
        "CREATE PROPERTY ON RELATIONSHIP TABLE R(n) TYPE INT DEFAULT 10",
        "CREATE PROPERTY ON RELATIONSHIP TABLE R(tag) TYPE STRING DEFAULT 'def'",
        "CREATE (:A {id: 1})",
        "CREATE (:B {id: 2})",
        "CREATE (:C {id: 3})",
        "CREATE (:C {id: 4})",
    ];
    let query = "MATCH (a:A {id:$a}), (b:B {id:$b}), (c:C)         MERGE (a)-[r:R {k: 1}]->(b)         ON MATCH SET r.n = r.n + 1         RETURN r.n AS n, r.tag AS tag ORDER BY n";
    let parameters = params(&[("a", Value::Int(1)), ("b", Value::Int(2))]);
    let read = "MATCH (:A)-[r:R]->(:B) RETURN r.n AS n, r.tag AS tag";
    on_every_surface(&setup, query, &parameters, read, |surface, rows, stored| {
        assert_eq!(
            column(&rows, "n"),
            vec![Value::Int(10), Value::Int(11)],
            "{surface}"
        );
        assert_eq!(
            column(&rows, "tag"),
            vec![string("def"), string("def")],
            "{surface}"
        );
        assert_eq!(column(&stored, "n"), vec![Value::Int(11)], "{surface}");
        assert_eq!(column(&stored, "tag"), vec![string("def")], "{surface}");
    });
}
