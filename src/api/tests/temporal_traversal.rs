// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

//! End-to-end tests for inline per-hop `WHERE` predicates on bounded
//! variable-length traversals (PR 4 Part A).

use super::*;

fn temporal_graph() -> Database {
    let mut db = Database::new();
    for id in ["n1", "n2", "n3", "n4", "n5"] {
        db.query_with_params(
            "CREATE (:Entity {id: $id, space_id: 'public', cutoff: 5})",
            &BTreeMap::from([("id".into(), Value::String(id.into()))]),
        )
        .unwrap();
    }
    // n1 -> n2: RELATES_TO [1, 10) active=true
    // n1 -> n2: RELATES_TO [20, NULL) active=true (parallel edge, different window)
    // n2 -> n3: EVOLVES [3, NULL) active=true (open-end NULL)
    // n2 -> n4: EVOLVES [1, 4) active=true (expired before t=5)
    // n3 -> n1: RELATES_TO [1, NULL) active=true (cycle back to n1)
    // n3 -> n5: RELATES_TO [2, NULL) active=false (filtered by inline {active: true})
    for stmt in [
        "MATCH (a:Entity {id: 'n1'}), (b:Entity {id: 'n2'}) CREATE (a)-[:RELATES_TO {rel_start: 1, rel_end: 10, active: true}]->(b)",
        "MATCH (a:Entity {id: 'n1'}), (b:Entity {id: 'n2'}) CREATE (a)-[:RELATES_TO {rel_start: 20, active: true}]->(b)",
        "MATCH (a:Entity {id: 'n2'}), (b:Entity {id: 'n3'}) CREATE (a)-[:EVOLVES {rel_start: 3, active: true}]->(b)",
        "MATCH (a:Entity {id: 'n2'}), (b:Entity {id: 'n4'}) CREATE (a)-[:EVOLVES {rel_start: 1, rel_end: 4, active: true}]->(b)",
        "MATCH (a:Entity {id: 'n3'}), (b:Entity {id: 'n1'}) CREATE (a)-[:RELATES_TO {rel_start: 1, active: true}]->(b)",
        "MATCH (a:Entity {id: 'n3'}), (b:Entity {id: 'n5'}) CREATE (a)-[:RELATES_TO {rel_start: 2, active: false}]->(b)",
    ] {
        db.query(stmt).unwrap();
    }
    db
}

fn sorted_ids(output: &QueryOutput, column: &str) -> Vec<String> {
    let mut ids: Vec<String> = output
        .rows
        .iter()
        .map(|row| match &row[column] {
            Value::String(s) => s.clone(),
            other => panic!("expected string {column}, got {other:?}"),
        })
        .collect();
    ids.sort();
    ids
}

#[test]
fn inline_where_filters_directions_disjunctions_props_and_cycles() {
    let mut db = temporal_graph();
    let t5 = BTreeMap::from([("t".into(), Value::Int(5))]);
    let t25 = BTreeMap::from([("t".into(), Value::Int(25))]);

    // Outgoing with rel-type disjunction, inline property map, open-end NULL, cycle.
    let out_q = "MATCH (a:Entity {id: 'n1'})-[r:RELATES_TO|EVOLVES*1..3 {active: true} WHERE r.rel_start <= $t AND (r.rel_end IS NULL OR r.rel_end > $t)]->(b:Entity) RETURN DISTINCT b.id AS id";
    assert_eq!(
        sorted_ids(&db.query_with_params(out_q, &t5).unwrap(), "id"),
        vec!["n1", "n2", "n3"]
    );
    // At t=25, only the parallel n1->n2 edge [20, NULL) is valid; n2->n3 [3, NULL), n3->n1 [1, NULL).
    // With 1..2 hops, n1 reaches n2 and n3 (not n1).
    let out_2 = "MATCH (a:Entity {id: 'n1'})-[r:RELATES_TO|EVOLVES*1..2 {active: true} WHERE r.rel_start <= $t AND (r.rel_end IS NULL OR r.rel_end > $t)]->(b:Entity) RETURN DISTINCT b.id AS id";
    assert_eq!(
        sorted_ids(&db.query_with_params(out_2, &t25).unwrap(), "id"),
        vec!["n2", "n3"]
    );

    // Incoming direction.
    let in_q = "MATCH (a:Entity {id: 'n3'})<-[r:RELATES_TO|EVOLVES*1..2 {active: true} WHERE r.rel_start <= $t AND (r.rel_end IS NULL OR r.rel_end > $t)]-(b:Entity) RETURN DISTINCT b.id AS id";
    assert_eq!(
        sorted_ids(&db.query_with_params(in_q, &t5).unwrap(), "id"),
        vec!["n1", "n2"]
    );

    // Undirected direction.
    let undir_q = "MATCH (a:Entity {id: 'n2'})-[r:RELATES_TO|EVOLVES*1..1 {active: true} WHERE r.rel_start <= $t AND (r.rel_end IS NULL OR r.rel_end > $t)]-(b:Entity) RETURN DISTINCT b.id AS id";
    assert_eq!(
        sorted_ids(&db.query_with_params(undir_q, &t5).unwrap(), "id"),
        vec!["n1", "n3"]
    );
    // At t=2, only n1->n2 [1,10) and n2->n4 [1,4) match (n2->n3 starts at 3).
    assert_eq!(
        sorted_ids(
            &db.query_with_params(undir_q, &BTreeMap::from([("t".into(), Value::Int(2))]))
                .unwrap(),
            "id"
        ),
        vec!["n1", "n4"]
    );
}

#[test]
fn inline_where_zero_hop_preserves_source_and_outer_bindings() {
    let mut db = temporal_graph();
    let impossible = BTreeMap::from([("t".into(), Value::Int(0))]);

    // Zero-hop preserved even when no incident edge matches hop_predicate.
    let zero_hop = db
        .query_with_params(
            "MATCH (a:Entity {id: 'n1'})-[r:RELATES_TO*0..3 WHERE r.rel_start <= $t]->(b:Entity) RETURN b.id AS id, size(r) AS len",
            &impossible,
        )
        .unwrap();
    assert_eq!(zero_hop.rows.len(), 1);
    assert_eq!(zero_hop.rows[0]["id"], Value::String("n1".into()));
    assert_eq!(zero_hop.rows[0]["len"], Value::Int(0));

    // Outer WITH binding and source node property referenced inside inline WHERE.
    let with_cutoff = db
        .query_with_params(
            "MATCH (a:Entity {id: 'n1'}) WITH a, $t AS cutoff MATCH (a)-[r:RELATES_TO|EVOLVES*1..2 WHERE r.rel_start <= cutoff AND (r.rel_end IS NULL OR r.rel_end > cutoff)]->(b:Entity) RETURN DISTINCT b.id AS id",
            &BTreeMap::from([("t".into(), Value::Int(5))]),
        )
        .unwrap();
    assert_eq!(sorted_ids(&with_cutoff, "id"), vec!["n2", "n3"]);

    let node_cutoff = db
        .query(
            "MATCH (a:Entity {id: 'n1'})-[r:RELATES_TO|EVOLVES*1..2 WHERE r.rel_start <= a.cutoff AND (r.rel_end IS NULL OR r.rel_end > a.cutoff)]->(b:Entity) RETURN DISTINCT b.id AS id",
        )
        .unwrap();
    assert_eq!(sorted_ids(&node_cutoff, "id"), vec!["n2", "n3"]);
}

fn endpoint_graph(config: DatabaseConfig) -> Database {
    let mut db = Database::new_with_config(config);
    for (id, space) in [
        ("a", "public"),
        ("b", "public"),
        ("c", "public"),
        ("hidden", "private"),
    ] {
        db.query_with_params(
            "CREATE (:Entity {id: $id, space_id: $space})",
            &BTreeMap::from([
                ("id".into(), Value::String(id.into())),
                ("space".into(), Value::String(space.into())),
            ]),
        )
        .unwrap();
    }
    for (src, dst) in [("a", "b"), ("b", "c"), ("a", "hidden"), ("hidden", "c")] {
        db.query_with_params(
            "MATCH (s:Entity {id: $s}), (d:Entity {id: $d}) CREATE (s)-[:LINK]->(d)",
            &BTreeMap::from([
                ("s".into(), Value::String(src.into())),
                ("d".into(), Value::String(dst.into())),
            ]),
        )
        .unwrap();
    }
    db
}

#[test]
fn inline_where_start_and_end_node_are_canonical() {
    let mut db = endpoint_graph(DatabaseConfig::default());

    // Outgoing traversal sees canonical stored source and target.
    let outgoing = db
        .query(
            "MATCH (src:Entity {id: 'a'})-[r:LINK*1..2 WHERE startNode(r).id = 'a' AND endNode(r).id = 'b']->(dst:Entity) RETURN dst.id AS id",
        )
        .unwrap();
    assert_eq!(sorted_ids(&outgoing, "id"), vec!["b"]);

    // Incoming traversal: startNode(r) is still stored source, endNode(r) is stored target.
    let incoming = db
        .query(
            "MATCH (dst:Entity {id: 'c'})<-[r:LINK*1..2 WHERE startNode(r).id = 'b' AND endNode(r).id = 'c']-(src:Entity) RETURN src.id AS id",
        )
        .unwrap();
    assert_eq!(sorted_ids(&incoming, "id"), vec!["b"]);

    // Undirected traversal checks canonical stored orientation.
    let undirected = db
        .query(
            "MATCH (mid:Entity {id: 'b'})-[r:LINK*1..1 WHERE startNode(r).id = 'a' AND endNode(r).id = 'b']-(other:Entity) RETURN other.id AS id",
        )
        .unwrap();
    assert_eq!(sorted_ids(&undirected, "id"), vec!["a"]);
}

#[cfg(feature = "acl")]
mod access_control {
    use super::*;
    use crate::{QueryAccessControlContext, RuntimeCapabilities, RuntimeCapability};

    #[test]
    fn inline_where_start_and_end_node_respect_visibility() {
        let mut db = endpoint_graph(DatabaseConfig {
            runtime_capabilities: RuntimeCapabilities::default()
                .with(RuntimeCapability::AccessControl, true),
            ..DatabaseConfig::default()
        });
        let access = QueryAccessControlContext::visibility_scope(7, "space_id", "public");

        // Incoming traversal: visible canonical endpoints still match.
        let incoming = db
            .query_with_params_access_control(
                "MATCH (dst:Entity {id: 'c'})<-[r:LINK*1..2 WHERE startNode(r).id = 'b' AND endNode(r).id = 'c']-(src:Entity) RETURN src.id AS id",
                &BTreeMap::new(),
                access.clone(),
            )
            .unwrap();
        assert_eq!(sorted_ids(&incoming, "id"), vec!["b"]);

        // Hidden endpoint nodes must not pass visibility even when referenced via startNode(r).
        let hidden = db
            .query_with_params_access_control(
                "MATCH (dst:Entity {id: 'c'})<-[r:LINK*1..1 WHERE startNode(r).id = 'hidden']-(src:Entity) RETURN src.id AS id",
                &BTreeMap::new(),
                access,
            )
            .unwrap();
        assert!(hidden.rows.is_empty());
    }
}

#[test]
fn inline_where_dead_slot_pruning_and_plan_cache_reuse() {
    let mut db = temporal_graph();
    let query_dead = "MATCH (a:Entity {id: 'n1'})-[r:RELATES_TO|EVOLVES*1..2 {active: true} WHERE r.rel_start <= $t AND (r.rel_end IS NULL OR r.rel_end > $t)]->(b:Entity) RETURN b.id AS id";
    let query_live = "MATCH (a:Entity {id: 'n1'})-[r:RELATES_TO|EVOLVES*1..2 {active: true} WHERE r.rel_start <= $t AND (r.rel_end IS NULL OR r.rel_end > $t)]->(b:Entity) RETURN b.id AS id, size(r) AS hops";

    let explain_dead = db
        .explain_query_with_params(query_dead, &BTreeMap::from([("t".into(), Value::Int(5))]))
        .unwrap();
    let dead_plan = format!("{:?}", explain_dead.physical_plan);
    assert!(
        !dead_plan.contains("materialize_relationships: true"),
        "{dead_plan}"
    );
    assert!(dead_plan.contains("hop_predicate:"), "{dead_plan}");

    let explain_live = db
        .explain_query_with_params(query_live, &BTreeMap::from([("t".into(), Value::Int(5))]))
        .unwrap();
    let live_plan = format!("{:?}", explain_live.physical_plan);
    assert!(
        live_plan.contains("materialize_relationships: true"),
        "{live_plan}"
    );

    // Range parameters (`<= $t`) are cached per exact parameter value, returning
    // distinct exact results across values.
    let first = db
        .query_with_params(query_dead, &BTreeMap::from([("t".into(), Value::Int(5))]))
        .unwrap();
    assert_eq!(sorted_ids(&first, "id"), vec!["n2", "n3"]);

    let second = db
        .query_with_params(query_dead, &BTreeMap::from([("t".into(), Value::Int(25))]))
        .unwrap();
    assert_eq!(sorted_ids(&second, "id"), vec!["n2", "n3"]);

    let at_two = db
        .query_with_params(query_dead, &BTreeMap::from([("t".into(), Value::Int(2))]))
        .unwrap();
    // At t=2, n1->n2 [1,10) and n2->n4 [1,4) are both valid.
    assert_eq!(sorted_ids(&at_two, "id"), vec!["n2", "n4"]);

    // Equality parameters inside inline WHERE reuse the cached plan template.
    let query_eq_template = "MATCH (a:Entity {id: $id})-[r:RELATES_TO|EVOLVES*1..2 WHERE r.active = $active AND r.rel_start <= 5 AND (r.rel_end IS NULL OR r.rel_end > 5)]->(b:Entity) RETURN b.id AS id";
    let params_active = BTreeMap::from([
        ("id".into(), Value::String("n1".into())),
        ("active".into(), Value::Bool(true)),
    ]);
    let params_inactive = BTreeMap::from([
        ("id".into(), Value::String("n3".into())),
        ("active".into(), Value::Bool(false)),
    ]);
    // GraphMatch pipelines cache exact parameter variants: a new parameter
    // combination misses, a repeated one hits, and both return exact rows.
    let active_rows = db
        .query_with_params(query_eq_template, &params_active)
        .unwrap();
    assert_eq!(sorted_ids(&active_rows, "id"), vec!["n2", "n3"]);
    let miss_explain = db
        .explain_query_with_params(query_eq_template, &params_inactive)
        .unwrap();
    assert_eq!(miss_explain.plan_cache_lookup, PlanCacheLookup::Miss);
    let hit_explain = db
        .explain_query_with_params(query_eq_template, &params_inactive)
        .unwrap();
    assert_eq!(hit_explain.plan_cache_lookup, PlanCacheLookup::Hit);
    let inactive_rows = db
        .query_with_params(query_eq_template, &params_inactive)
        .unwrap();
    assert_eq!(sorted_ids(&inactive_rows, "id"), vec!["n5"]);

    // Verify trail count and sizes on live `r`.
    let live = db
        .query_with_params(query_live, &BTreeMap::from([("t".into(), Value::Int(5))]))
        .unwrap();
    let mut pairs: Vec<(String, i64)> = live
        .rows
        .iter()
        .map(|row| {
            let Value::String(id) = &row["id"] else {
                panic!("expected string id");
            };
            let Value::Int(hops) = row["hops"] else {
                panic!("expected int hops");
            };
            (id.clone(), hops)
        })
        .collect();
    pairs.sort();
    assert_eq!(pairs, vec![("n2".into(), 1), ("n3".into(), 2)]);
}

#[test]
fn list_quantifier_truth_tables_short_circuit_and_errors() {
    let mut db = Database::new();
    let eval = |db: &mut Database, expr: &str| -> Value {
        let out = db
            .query(&format!("UNWIND [1] AS _ RETURN {expr} AS v"))
            .unwrap();
        out.rows[0]["v"].clone()
    };

    // Empty lists and NULL list input.
    assert_eq!(eval(&mut db, "all(x IN [] WHERE x > 0)"), Value::Bool(true));
    assert_eq!(
        eval(&mut db, "any(x IN [] WHERE x > 0)"),
        Value::Bool(false)
    );
    assert_eq!(
        eval(&mut db, "none(x IN [] WHERE x > 0)"),
        Value::Bool(true)
    );
    assert_eq!(
        eval(&mut db, "single(x IN [] WHERE x > 0)"),
        Value::Bool(false)
    );
    for q in ["all", "any", "none", "single"] {
        assert_eq!(
            eval(&mut db, &format!("{q}(x IN null WHERE x)")),
            Value::Null
        );
    }

    // 3-valued NULL combinations.
    assert_eq!(eval(&mut db, "all(x IN [true, null] WHERE x)"), Value::Null);
    assert_eq!(
        eval(&mut db, "all(x IN [true, null, false] WHERE x)"),
        Value::Bool(false)
    );
    assert_eq!(
        eval(&mut db, "any(x IN [false, null] WHERE x)"),
        Value::Null
    );
    assert_eq!(
        eval(&mut db, "any(x IN [false, null, true] WHERE x)"),
        Value::Bool(true)
    );
    assert_eq!(
        eval(&mut db, "none(x IN [false, null] WHERE x)"),
        Value::Null
    );
    assert_eq!(
        eval(&mut db, "none(x IN [false, null, true] WHERE x)"),
        Value::Bool(false)
    );
    assert_eq!(
        eval(&mut db, "single(x IN [true, null] WHERE x)"),
        Value::Null
    );
    assert_eq!(
        eval(&mut db, "single(x IN [true, null, true] WHERE x)"),
        Value::Bool(false)
    );
    assert_eq!(
        eval(&mut db, "single(x IN [false, true, false] WHERE x)"),
        Value::Bool(true)
    );
    assert_eq!(
        eval(&mut db, "single(x IN [true, true, false] WHERE x)"),
        Value::Bool(false)
    );

    // Sound short-circuiting skips non-boolean tail elements once decided.
    assert_eq!(
        eval(&mut db, "all(x IN [false, 'not-bool'] WHERE x)"),
        Value::Bool(false)
    );
    assert_eq!(
        eval(&mut db, "any(x IN [true, 'not-bool'] WHERE x)"),
        Value::Bool(true)
    );
    assert_eq!(
        eval(&mut db, "none(x IN [true, 'not-bool'] WHERE x)"),
        Value::Bool(false)
    );
    assert_eq!(
        eval(&mut db, "single(x IN [true, true, 'not-bool'] WHERE x)"),
        Value::Bool(false)
    );

    // Non-list and non-boolean errors.
    assert!(db
        .query("UNWIND [1] AS _ RETURN all(x IN 42 WHERE x = 1) AS v")
        .is_err());
    assert!(db
        .query("UNWIND [1] AS _ RETURN any(x IN [1, 2] WHERE x) AS v")
        .is_err());
    assert!(db
        .query("UNWIND [1] AS _ RETURN none(x IN ['a'] WHERE x) AS v")
        .is_err());
    assert!(db
        .query("UNWIND [1] AS _ RETURN single(x IN [1] WHERE x) AS v")
        .is_err());
}

#[test]
fn materialized_bounded_path_functions_and_zero_hop() {
    let mut db = temporal_graph();
    let t5 = BTreeMap::from([("t".into(), Value::Int(5))]);

    let out = db
        .query_with_params(
            "MATCH p = (a:Entity {id: 'n1'})-[r:RELATES_TO|EVOLVES*0..2 {active: true} WHERE r.rel_start <= $t AND (r.rel_end IS NULL OR r.rel_end > $t)]->(b:Entity) RETURN b.id AS id, length(p) AS len, size(nodes(p)) AS node_count, size(relationships(p)) AS rel_count, properties(nodes(p), 'id') AS node_ids",
            &t5,
        )
        .unwrap();

    let mut rows: Vec<(String, i64, i64, i64, Vec<String>)> = out
        .rows
        .iter()
        .map(|row| {
            let Value::String(id) = &row["id"] else {
                panic!("expected string id");
            };
            let Value::Int(len) = row["len"] else {
                panic!("expected int len");
            };
            let Value::Int(node_count) = row["node_count"] else {
                panic!("expected int node_count");
            };
            let Value::Int(rel_count) = row["rel_count"] else {
                panic!("expected int rel_count");
            };
            let Value::List(list) = &row["node_ids"] else {
                panic!("expected list node_ids");
            };
            let node_ids = list
                .iter()
                .map(|v| match v {
                    Value::String(s) => s.clone(),
                    other => panic!("expected string node id, got {other:?}"),
                })
                .collect();
            (id.clone(), len, node_count, rel_count, node_ids)
        })
        .collect();
    rows.sort();
    assert_eq!(
        rows,
        vec![
            ("n1".into(), 0, 1, 0, vec!["n1".into()]),
            ("n2".into(), 1, 2, 1, vec!["n1".into(), "n2".into()]),
            (
                "n3".into(),
                2,
                3,
                2,
                vec!["n1".into(), "n2".into(), "n3".into()]
            ),
        ]
    );
}

#[test]
fn path_quantifier_pushdown_and_demotion_explain() {
    let mut db = temporal_graph();
    let params = BTreeMap::from([("t".into(), Value::Int(5))]);
    let base_q = "MATCH p = (a:Entity {id: 'n1'})-[:RELATES_TO|EVOLVES*1..3]->(b:Entity) WHERE all(r IN relationships(p) WHERE r.active = true AND r.rel_start <= $t AND (r.rel_end IS NULL OR r.rel_end > $t)) RETURN b.id AS id";

    let default_explain = db.explain_query_with_params(base_q, &params).unwrap();
    let default_plan = format!("{:?}", default_explain.physical_plan);
    assert!(default_plan.contains("hop_predicate:"), "{default_plan}");
    assert!(!default_plan.contains("path_variable:"), "{default_plan}");

    let fallback_q = format!("CYPHER system.optimizer_search = 'direct_fallback' {base_q}");
    let fallback_explain = db.explain_query_with_params(&fallback_q, &params).unwrap();
    let fallback_plan = format!("{:?}", fallback_explain.physical_plan);
    assert!(!fallback_plan.contains("hop_predicate:"), "{fallback_plan}");
    assert!(
        fallback_plan.contains("path_variable: \"p\"")
            || fallback_plan.contains("path_variable: Some(\"p\")"),
        "{fallback_plan}"
    );

    assert_eq!(
        sorted_ids(&db.query_with_params(base_q, &params).unwrap(), "id"),
        sorted_ids(&db.query_with_params(&fallback_q, &params).unwrap(), "id")
    );

    // When `p` is still projected, pushdown applies while `path_variable` remains live.
    let live_p_q = "MATCH p = (a:Entity {id: 'n1'})-[:RELATES_TO|EVOLVES*1..3]->(b:Entity) WHERE all(r IN relationships(p) WHERE r.active = true AND r.rel_start <= $t AND (r.rel_end IS NULL OR r.rel_end > $t)) RETURN b.id AS id, length(p) AS len";
    let live_explain = db.explain_query_with_params(live_p_q, &params).unwrap();
    let live_plan = format!("{:?}", live_explain.physical_plan);
    assert!(live_plan.contains("hop_predicate:"), "{live_plan}");
    assert!(
        live_plan.contains("path_variable: \"p\"")
            || live_plan.contains("path_variable: Some(\"p\")"),
        "{live_plan}"
    );
}

#[test]
fn differential_oracle_matches_reference_dfs_trails() {
    #[derive(Clone)]
    struct Edge {
        id: usize,
        src: &'static str,
        dst: &'static str,
        rel_type: &'static str,
        rel_start: Option<i64>,
        rel_end: Option<i64>,
        active: bool,
    }

    let nodes = ["a", "b", "c", "d"];
    let edges = vec![
        // Parallel multi-edges a -> b
        Edge {
            id: 0,
            src: "a",
            dst: "b",
            rel_type: "RELATES_TO",
            rel_start: Some(1),
            rel_end: Some(6),
            active: true,
        },
        Edge {
            id: 1,
            src: "a",
            dst: "b",
            rel_type: "EVOLVES",
            rel_start: Some(3),
            rel_end: None,
            active: true,
        },
        // Self-loop b -> b
        Edge {
            id: 2,
            src: "b",
            dst: "b",
            rel_type: "RELATES_TO",
            rel_start: Some(2),
            rel_end: Some(8),
            active: true,
        },
        // b -> c with missing rel_start (NULL)
        Edge {
            id: 3,
            src: "b",
            dst: "c",
            rel_type: "EVOLVES",
            rel_start: None,
            rel_end: None,
            active: true,
        },
        // b -> c active
        Edge {
            id: 4,
            src: "b",
            dst: "c",
            rel_type: "RELATES_TO",
            rel_start: Some(1),
            rel_end: Some(5),
            active: true,
        },
        // c -> a cycle back to start
        Edge {
            id: 5,
            src: "c",
            dst: "a",
            rel_type: "EVOLVES",
            rel_start: Some(1),
            rel_end: None,
            active: true,
        },
        // c -> d inactive
        Edge {
            id: 6,
            src: "c",
            dst: "d",
            rel_type: "RELATES_TO",
            rel_start: Some(1),
            rel_end: None,
            active: false,
        },
        // a -> d open-end
        Edge {
            id: 7,
            src: "a",
            dst: "d",
            rel_type: "RELATES_TO",
            rel_start: Some(5),
            rel_end: None,
            active: true,
        },
        // d -> c closed early
        Edge {
            id: 8,
            src: "d",
            dst: "c",
            rel_type: "EVOLVES",
            rel_start: Some(1),
            rel_end: Some(3),
            active: true,
        },
    ];

    let mut db = Database::new();
    for id in nodes {
        db.query_with_params(
            "CREATE (:Entity {id: $id})",
            &BTreeMap::from([("id".into(), Value::String(id.into()))]),
        )
        .unwrap();
    }
    for e in &edges {
        let stmt = match (e.rel_start, e.rel_end) {
            (Some(s), Some(end)) => format!(
                "MATCH (s:Entity {{id: '{}'}}), (d:Entity {{id: '{}'}}) CREATE (s)-[:{} {{rel_start: {s}, rel_end: {end}, active: {}}}]->(d)",
                e.src, e.dst, e.rel_type, e.active
            ),
            (Some(s), None) => format!(
                "MATCH (s:Entity {{id: '{}'}}), (d:Entity {{id: '{}'}}) CREATE (s)-[:{} {{rel_start: {s}, active: {}}}]->(d)",
                e.src, e.dst, e.rel_type, e.active
            ),
            (None, Some(end)) => format!(
                "MATCH (s:Entity {{id: '{}'}}), (d:Entity {{id: '{}'}}) CREATE (s)-[:{} {{rel_end: {end}, active: {}}}]->(d)",
                e.src, e.dst, e.rel_type, e.active
            ),
            (None, None) => format!(
                "MATCH (s:Entity {{id: '{}'}}), (d:Entity {{id: '{}'}}) CREATE (s)-[:{} {{active: {}}}]->(d)",
                e.src, e.dst, e.rel_type, e.active
            ),
        };
        db.query(&stmt).unwrap();
    }

    fn edge_valid(e: &Edge, cutoff: i64) -> bool {
        if !e.active {
            return false;
        }
        let Some(start) = e.rel_start else {
            return false;
        };
        if start > cutoff {
            return false;
        }
        match e.rel_end {
            None => true,
            Some(end) => end > cutoff,
        }
    }

    #[derive(Clone, Copy)]
    enum Dir {
        Out,
        In,
        Undir,
    }

    #[derive(Clone, Copy)]
    struct TrailQuery {
        dir: Dir,
        min_hops: usize,
        max_hops: usize,
        cutoff: i64,
    }

    fn dfs_trails(
        edges: &[Edge],
        query: TrailQuery,
        used: &mut Vec<usize>,
        path_nodes: &mut Vec<&'static str>,
        out: &mut Vec<(String, i64, Vec<String>)>,
    ) {
        let depth = used.len();
        let current = *path_nodes.last().unwrap();
        if depth >= query.min_hops {
            out.push((
                current.to_string(),
                depth as i64,
                path_nodes.iter().map(|s| (*s).to_string()).collect(),
            ));
        }
        if depth == query.max_hops {
            return;
        }
        for e in edges {
            if used.contains(&e.id) || !edge_valid(e, query.cutoff) {
                continue;
            }
            let next = match query.dir {
                Dir::Out if e.src == current => Some(e.dst),
                Dir::In if e.dst == current => Some(e.src),
                Dir::Undir if e.src == current => Some(e.dst),
                Dir::Undir if e.dst == current => Some(e.src),
                _ => None,
            };
            let Some(next) = next else {
                continue;
            };
            used.push(e.id);
            path_nodes.push(next);
            dfs_trails(edges, query, used, path_nodes, out);
            path_nodes.pop();
            used.pop();
        }
    }

    fn collect_target_ids(out: &QueryOutput) -> Vec<String> {
        let mut ids: Vec<String> = out
            .rows
            .iter()
            .map(|r| match &r["id"] {
                Value::String(s) => s.clone(),
                other => panic!("expected string id, got {other:?}"),
            })
            .collect();
        ids.sort();
        ids
    }

    fn collect_paths(out: &QueryOutput) -> Vec<(String, i64, Vec<String>)> {
        let mut paths: Vec<(String, i64, Vec<String>)> = out
            .rows
            .iter()
            .map(|r| {
                let Value::String(id) = &r["id"] else {
                    panic!("expected string id");
                };
                let Value::Int(len) = r["len"] else {
                    panic!("expected int len");
                };
                let Value::List(list) = &r["node_ids"] else {
                    panic!("expected list node_ids");
                };
                let node_ids = list
                    .iter()
                    .map(|v| match v {
                        Value::String(s) => s.clone(),
                        other => panic!("expected string node id, got {other:?}"),
                    })
                    .collect();
                (id.clone(), len, node_ids)
            })
            .collect();
        paths.sort();
        paths
    }

    for dir in [Dir::Out, Dir::In, Dir::Undir] {
        let (left, right) = match dir {
            Dir::Out => ("-", "->"),
            Dir::In => ("<-", "-"),
            Dir::Undir => ("-", "-"),
        };
        for min_hops in [0usize, 1] {
            for max_hops in [1usize, 2, 3] {
                if min_hops == 1 && max_hops == 1 {
                    // `*1..1` shares the single-hop representation, not bounded variable-length.
                    continue;
                }
                for cutoff in [0i64, 2, 4, 6, 10] {
                    let params = BTreeMap::from([("t".into(), Value::Int(cutoff))]);
                    let mut expected_paths = Vec::new();
                    dfs_trails(
                        &edges,
                        TrailQuery {
                            dir,
                            min_hops,
                            max_hops,
                            cutoff,
                        },
                        &mut Vec::new(),
                        &mut vec!["a"],
                        &mut expected_paths,
                    );
                    expected_paths.sort();
                    let mut expected_ids: Vec<String> =
                        expected_paths.iter().map(|(id, _, _)| id.clone()).collect();
                    expected_ids.sort();

                    let inline_q = format!(
                        "MATCH (a:Entity {{id: 'a'}}){left}[r:RELATES_TO|EVOLVES*{min_hops}..{max_hops} WHERE r.active = true AND r.rel_start <= $t AND (r.rel_end IS NULL OR r.rel_end > $t)]{right}(b:Entity) RETURN b.id AS id"
                    );
                    let push_on_q = format!(
                        "MATCH p = (a:Entity {{id: 'a'}}){left}[:RELATES_TO|EVOLVES*{min_hops}..{max_hops}]{right}(b:Entity) WHERE all(r IN relationships(p) WHERE r.active = true AND r.rel_start <= $t AND (r.rel_end IS NULL OR r.rel_end > $t)) RETURN b.id AS id"
                    );
                    let push_off_q =
                        format!("CYPHER system.optimizer_search = 'direct_fallback' {push_on_q}");
                    let path_inline_q = format!(
                        "MATCH p = (a:Entity {{id: 'a'}}){left}[r:RELATES_TO|EVOLVES*{min_hops}..{max_hops} WHERE r.active = true AND r.rel_start <= $t AND (r.rel_end IS NULL OR r.rel_end > $t)]{right}(b:Entity) RETURN b.id AS id, length(p) AS len, properties(nodes(p), 'id') AS node_ids"
                    );
                    let path_push_on_q = format!(
                        "MATCH p = (a:Entity {{id: 'a'}}){left}[:RELATES_TO|EVOLVES*{min_hops}..{max_hops}]{right}(b:Entity) WHERE all(r IN relationships(p) WHERE r.active = true AND r.rel_start <= $t AND (r.rel_end IS NULL OR r.rel_end > $t)) RETURN b.id AS id, length(p) AS len, properties(nodes(p), 'id') AS node_ids"
                    );
                    let path_push_off_q = format!(
                        "CYPHER system.optimizer_search = 'direct_fallback' {path_push_on_q}"
                    );

                    assert_eq!(
                        collect_target_ids(&db.query_with_params(&inline_q, &params).unwrap()),
                        expected_ids,
                        "inline {min_hops}..{max_hops} t={cutoff}"
                    );
                    assert_eq!(
                        collect_target_ids(&db.query_with_params(&push_on_q, &params).unwrap()),
                        expected_ids,
                        "push_on {min_hops}..{max_hops} t={cutoff}"
                    );
                    assert_eq!(
                        collect_target_ids(&db.query_with_params(&push_off_q, &params).unwrap()),
                        expected_ids,
                        "push_off {min_hops}..{max_hops} t={cutoff}"
                    );
                    assert_eq!(
                        collect_paths(&db.query_with_params(&path_inline_q, &params).unwrap()),
                        expected_paths,
                        "path_inline {min_hops}..{max_hops} t={cutoff}"
                    );
                    assert_eq!(
                        collect_paths(&db.query_with_params(&path_push_on_q, &params).unwrap()),
                        expected_paths,
                        "path_push_on {min_hops}..{max_hops} t={cutoff}"
                    );
                    assert_eq!(
                        collect_paths(&db.query_with_params(&path_push_off_q, &params).unwrap()),
                        expected_paths,
                        "path_push_off {min_hops}..{max_hops} t={cutoff}"
                    );
                }
            }
        }
    }
}
