// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

use super::*;

#[test]
fn relationship_merge_batch_preserves_scope_and_refuses_unrepresented_clauses() {
    let parameters = BTreeMap::from([("ids".into(), Value::List(vec![Value::Int(1)]))]);
    let prefix = "MATCH (s:Skill {id: 1}) UNWIND $ids AS key MATCH (m:Memory {id: key}) MERGE (s)-[r:EVIDENCE]->(m)";
    let plan = plan_pipeline_query(
        &format!("{prefix} ON CREATE SET r.weight = 1.0 RETURN m.id"),
        &parameters,
    )
    .unwrap();
    assert!(matches!(
        plan,
        LogicalPlan::UnwindMutation {
            operation: BatchMutationOperation::MergeRelationship(_),
            ..
        }
    ));
    for query in [
        format!("{prefix} RETURN r.weight"),
        format!("{prefix} ON MATCH SET r.weight = 2 RETURN m.id"),
        format!("{prefix} SET s.used = true RETURN m.id"),
        "MATCH (s:Skill), (m:Memory) MERGE (s)-[s:EVIDENCE]->(m) RETURN m.id".into(),
        "MATCH (s:Skill {id: key}) UNWIND $ids AS key MATCH (m:Memory {id: key}) MERGE (s)-[:EVIDENCE]->(m) RETURN m.id".into(),
        "MATCH (s:Skill) WHERE s.id = key UNWIND $ids AS key MATCH (m:Memory {id: key}) MERGE (s)-[:EVIDENCE]->(m) RETURN m.id".into(),
        "MATCH (s:Skill) WHERE m.id = 1 UNWIND $ids AS key MATCH (m:Memory {id: key}) MERGE (s)-[:EVIDENCE]->(m) RETURN m.id".into(),
        "MATCH (s:Skill) UNWIND $ids AS s MATCH (m:Memory) MERGE (s)-[:EVIDENCE]->(m) RETURN m.id".into(),
    ] { assert!(plan_pipeline_query(&query, &parameters).is_err(), "{query}"); }
    // The batch command declines these; they are bound over the read rows (#1790).
    for query in [
        format!("{prefix} RETURN DISTINCT m.id"),
        format!("{prefix} RETURN m.id LIMIT 1"),
        "MATCH (s:Skill) UNWIND $ids AS key UNWIND $ids AS other MATCH (m:Memory) MERGE (s)-[:EVIDENCE]->(m) RETURN m.id".into(),
        "MATCH (s:Skill) OPTIONAL MATCH (m:Memory) MERGE (s)-[:EVIDENCE]->(m) RETURN m.id".into(),
    ] {
        assert!(
            matches!(plan_pipeline_query(&query, &parameters).unwrap(), LogicalPlan::MatchSet(_)),
            "{query}"
        );
    }
}

#[test]
fn atomic_mutations_reject_conditions_the_storage_command_cannot_represent() {
    for query in [
        "CREATE (n {id: 1})",
        "MERGE (n {id: 1})",
        "CREATE p = (n:Node {id: 1})",
        "MERGE p = (n:Node {id: 1})",
        "MATCH (a:Node), (b:Node) CREATE (a)-[:LINK* ALL SHORTEST 1..1]->(b)",
        "UNWIND row.id AS value CREATE (n:Node)",
        "MATCH (row:Node) UNWIND row.ids AS value CREATE (n:Node {id: value})",
        "MATCH (a:Node), (b:Node) MERGE (a {id: 1})-[:LINK]->(b)",
    ] {
        assert!(
            plan_pipeline_query(query, &BTreeMap::new()).is_err(),
            "{query}"
        );
    }
}

#[test]
fn procedure_yields_enforce_scopes_and_vector_hop_limits() {
    let parameters = BTreeMap::from([(
        "embedding".to_string(),
        Value::List(vec![Value::Float(1.0)]),
    )]);
    let prefix = "CALL vector_search($embedding) YIELD id AS hit, score AS rank";
    let accepted =
        format!("{prefix} MATCH (n:Node)-[:LINK*1..2]->(target:Node) RETURN hit, rank, target.id");
    plan_pipeline_query(&accepted, &parameters).unwrap();
    plan_pipeline_query(
        "CALL vector_search($embedding) RETURN ID, SCORE",
        &parameters,
    )
    .unwrap();
    plan_pipeline_query(
        "CALL vector_search($embedding) YIELD ID, SCORE MATCH (n:Node) RETURN id, score",
        &parameters,
    )
    .unwrap();
    for tail in [
        "MATCH (n:Node) RETURN score",
        "MATCH (hit:Node) RETURN hit",
        "MATCH (n:Node)-[:LINK*1..3]->(target:Node) RETURN target.id",
        "MATCH (n:Node)-[:LINK]->(a:Node) MATCH (a)-[:LINK*1..2]->(b:Node) RETURN b.id",
    ] {
        let query = format!("{prefix} {tail}");
        assert!(plan_pipeline_query(&query, &parameters).is_err(), "{query}");
    }
    for query in [
        "CALL vector_search($embedding) YIELD id AS duplicate, score AS duplicate MATCH (n:Node) RETURN n",
        "CALL vector_search($embedding) YIELD id AS external_id MATCH (n:Node) RETURN n",
        "CALL vector_search($embedding) YIELD unknown MATCH (n:Node) RETURN n",
        "CALL project_graph('g', ['Node'], ['LINK']) RETURN node",
        "CALL vector_search($embedding) MATCH (n:Node) RETURN n",
    ] {
        assert!(plan_pipeline_query(query, &parameters).is_err(), "{query}");
    }
}

#[test]
fn shortest_paths_do_not_discard_additional_predicates_or_projection_modifiers() {
    let matched = "MATCH p = (a:Node)-[:LINK* ALL SHORTEST 1..3]->(b:Node)";
    // Shapes the endpoint-id operator cannot represent use the general
    // shortest-path step, which keeps every predicate and modifier.
    for (tail, needle) in [
        (
            "WHERE a.id = 1 AND b.id = 2 AND a.active = true RETURN length(p) AS hops",
            "active",
        ),
        (
            "WHERE a.id = 1 AND a.id = 3 AND b.id = 2 RETURN length(p) AS hops",
            "Int(3)",
        ),
        (
            "WHERE a.id = 1 AND b.id = 2 RETURN length(p) AS hops LIMIT 1",
            "Limit",
        ),
    ] {
        let query = format!("{matched} {tail}");
        let plan = plan_pipeline_query(&query, &BTreeMap::new()).unwrap();
        let text = format!("{plan:?}");
        assert!(!matches!(plan, LogicalPlan::ShortestPath { .. }), "{query}");
        assert!(
            text.contains("ShortestPath(GraphMatchShortestPath"),
            "{query}"
        );
        assert!(text.contains(needle), "{query}: {text}");
    }
    let query = format!("{matched} WHERE a.id = 1 AND b.id = 2 RETURN length(other) AS hops");
    assert!(plan_pipeline_query(&query, &BTreeMap::new()).is_err());
}

fn shortest_steps(plan: &LogicalPlan, steps: &mut Vec<GraphMatchShortestPath>) {
    if let LogicalPlan::GraphMatch { program, input } = plan {
        for step in &program.steps {
            if let GraphMatchStep::ShortestPath(step) = step {
                steps.push((**step).clone());
            }
        }
        if let Some(input) = input {
            shortest_steps(input, steps);
        }
        return;
    }
    let text = format!("{plan:?}");
    if !text.contains("GraphMatch") {
        return;
    }
    match plan {
        LogicalPlan::Project { input, .. }
        | LogicalPlan::Filter { input, .. }
        | LogicalPlan::Sort { input, .. }
        | LogicalPlan::Limit { input, .. }
        | LogicalPlan::Distinct { input }
        | LogicalPlan::Aggregate { input, .. } => shortest_steps(input, steps),
        _ => {}
    }
}

#[test]
fn shortest_path_functions_bind_correlated_steps() {
    let parameters = BTreeMap::from([
        ("a".to_string(), Value::Int(1)),
        ("b".to_string(), Value::Int(2)),
    ]);
    let plan = plan_normalized_pipeline_query(
        "MATCH (p1:Person {id: $a}), (p2:Person {id: $b}) OPTIONAL MATCH path = shortestPath((p1)-[:KNOWS*]-(p2)) RETURN CASE path IS NULL WHEN true THEN -1 ELSE length(path) END AS len",
        &parameters,
    )
    .unwrap();
    let mut steps = Vec::new();
    shortest_steps(&plan, &mut steps);
    assert_eq!(
        steps,
        vec![GraphMatchShortestPath {
            path: "path".into(),
            source: "p1".into(),
            target: "p2".into(),
            rel_type: "KNOWS".into(),
            direction: RelationshipDirection::Undirected,
            min_hops: 1,
            max_hops: MAX_SHORTEST_PATH_HOPS,
            bounded: false,
            selection: ShortestPathSelection::Any,
            projection: ShortestPathProjectionMode::default(),
        }]
    );
    let text = format!("{plan:?}");
    assert!(text.contains("optional: true"), "{text}");
    assert!(
        text.contains("Path { function: Length, column: \"path\" }"),
        "{text}"
    );

    let plan = plan_pipeline_query(
        "MATCH (a:Item), (b:Item) WHERE a.id = 1 AND b.id = 2 MATCH p = allShortestPaths((a)<-[:LINK*0..4]-(b)) RETURN properties(nodes(p), 'id') AS ids, relationships(p) AS rels",
        &BTreeMap::new(),
    )
    .unwrap();
    let mut steps = Vec::new();
    shortest_steps(&plan, &mut steps);
    assert_eq!(steps.len(), 1);
    assert_eq!(steps[0].selection, ShortestPathSelection::All);
    assert_eq!(steps[0].direction, RelationshipDirection::Incoming);
    assert_eq!((steps[0].min_hops, steps[0].max_hops), (0, 4));
    assert!(steps[0].bounded);
}

#[test]
fn required_shortest_path_clauses_bind_endpoints_before_searching() {
    let plan = plan_pipeline_query(
        "MATCH p = shortestPath((a:Item)-[:LINK*]->(b:Item)) WHERE a.id = 1 AND b.id = 2 RETURN length(p) AS hops",
        &BTreeMap::new(),
    )
    .unwrap();
    let LogicalPlan::Project { input, .. } = &plan else {
        panic!("expected projection: {plan:?}");
    };
    let LogicalPlan::GraphMatch {
        program,
        input: Some(endpoints),
    } = input.as_ref()
    else {
        panic!("expected path program: {input:?}");
    };
    // Endpoint conjuncts filter before the search; the search has no predicate.
    assert_eq!(program.introduced, vec!["p".to_string()]);
    assert!(program.predicate.is_none(), "{:?}", program.predicate);
    let LogicalPlan::GraphMatch { program, .. } = endpoints.as_ref() else {
        panic!("expected endpoint program: {endpoints:?}");
    };
    assert_eq!(program.introduced, vec!["a".to_string(), "b".to_string()]);
    let endpoint_predicate = format!("{:?}", program.predicate);
    assert!(
        !endpoint_predicate.contains("Length"),
        "{endpoint_predicate}"
    );
}

#[test]
fn shortest_path_endpoints_named_in_the_same_clause_bind_once() {
    let parameters = BTreeMap::from([
        ("a".to_string(), Value::Int(1)),
        ("b".to_string(), Value::Int(2)),
    ]);
    for query in [
        "MATCH (p1:Person {id: $a}), (p2:Person {id: $b}), path = shortestPath((p1)-[:KNOWS*]-(p2)) RETURN length(path) AS len",
        "MATCH (p1:Person {id: $a}), (p2:Person {id: $b}), path = allShortestPaths((p1)-[:KNOWS*]-(p2)) RETURN length(path) AS len",
    ] {
        let plan = plan_pipeline_query(query, &parameters).unwrap();
        let LogicalPlan::Project { input, .. } = &plan else {
            panic!("expected projection: {plan:?}");
        };
        let LogicalPlan::GraphMatch {
            input: Some(endpoints),
            ..
        } = input.as_ref()
        else {
            panic!("expected path program: {input:?}");
        };
        let LogicalPlan::GraphMatch { program, .. } = endpoints.as_ref() else {
            panic!("expected endpoint program: {endpoints:?}");
        };
        // One constrained step per endpoint, not a bare re-check per endpoint.
        let nodes = program
            .steps
            .iter()
            .map(|step| match step {
                GraphMatchStep::Node(node) => node.clone(),
                step => panic!("unexpected endpoint step {step:?}"),
            })
            .collect::<Vec<_>>();
        assert_eq!(
            nodes,
            vec![
                GraphMatchNode {
                    variable: "p1".into(),
                    label: "Person".into(),
                    properties: BTreeMap::from([("id".into(), Value::Int(1))]),
                },
                GraphMatchNode {
                    variable: "p2".into(),
                    label: "Person".into(),
                    properties: BTreeMap::from([("id".into(), Value::Int(2))]),
                },
            ],
            "{query}"
        );
        // Independent endpoints normalize to node access, not a generic match.
        let plan = plan_normalized_pipeline_query(query, &parameters).unwrap();
        let LogicalPlan::Project { input, .. } = &plan else {
            panic!("expected projection: {plan:?}");
        };
        let LogicalPlan::GraphMatch {
            input: Some(endpoints),
            ..
        } = input.as_ref()
        else {
            panic!("expected path program: {input:?}");
        };
        assert!(
            matches!(endpoints.as_ref(), LogicalPlan::NodeCartesianProduct { .. }),
            "{query}: {endpoints:?}"
        );
    }
    // Constraints that do not fold without comparing values keep the re-check.
    let plan = plan_pipeline_query(
        "MATCH (a:Item {id: 1}), p = shortestPath((a {id: 2})-[:LINK*]->(b:Item {id: 3})) RETURN length(p) AS hops",
        &BTreeMap::new(),
    )
    .unwrap();
    let text = format!("{plan:?}");
    assert_eq!(text.matches("variable: \"a\"").count(), 3, "{text}");
}

#[test]
fn shortest_path_binding_rejects_unsupported_shapes() {
    for (query, message) in [
        (
            "MATCH p = shortestPath((a:Item)-[:LINK*]->(b:Item {id: 2})) RETURN length(p)",
            "endpoint 'a' must be bound",
        ),
        (
            "MATCH (a:Item {id: 1}), (b:Item {id: 2}) MATCH p = shortestPath((a)-[:LINK*2..3]->(b)) RETURN length(p)",
            "minimum of 0 or 1",
        ),
        (
            "MATCH (a:Item {id: 1}), (b:Item {id: 2}) MATCH p = shortestPath((a)-[:LINK*]->(b)) WHERE length(p) > 1 RETURN p",
            "filter after the search with `WITH p WHERE ...`",
        ),
        (
            "MATCH (a:Item {id: 1}), (b:Item {id: 2}) OPTIONAL MATCH p = allShortestPaths((a)-[:LINK*]-(b)) WHERE a.id = 1 AND length(p) > 1 RETURN p",
            "shortest-path variable 'p'",
        ),
        (
            "MATCH (a:Item {id: 1}), (b:Item {id: 2}) MATCH p = shortestPath((a)-[:LINK*1..257]->(b)) RETURN length(p)",
            "exceeds the limit of 256",
        ),
        (
            "MATCH (a:Item {id: 1}), (b:Item {id: 2}) MATCH p = shortestPath((a)-[:LINK* {w: 1}]->(b)) RETURN length(p)",
            "relationship property patterns",
        ),
        (
            "MATCH (a:Item {id: 1}), (b:Item {id: 2}) MATCH a = shortestPath((a)-[:LINK*]->(b)) RETURN 1",
            "already bound",
        ),
        (
            "MATCH (a:Item {id: 1})-[:LINK*1..2]->(b:Item) RETURN length(a)",
            "path function requires a path",
        ),
    ] {
        let error = plan_pipeline_query(query, &BTreeMap::new())
            .unwrap_err()
            .to_string();
        assert!(error.contains(message), "{query}: {error}");
    }
}

#[test]
fn unused_bounded_path_aliases_remain_distinct_from_node_bindings() {
    plan_pipeline_query(
        "MATCH p = (a:Node)-[:LINK*1..2]->(b:Node) RETURN b.id",
        &BTreeMap::new(),
    )
    .unwrap();
    for query in [
        "MATCH p = (p:Node)-[:LINK]->(b:Node) RETURN b.id",
        "MATCH p = (a:Node)-[:LINK]->(b:Node) MATCH (p:Node) RETURN p.id",
        "MATCH p = (a:Node)-[:LINK]->(b:Node) RETURN p",
    ] {
        assert!(
            plan_pipeline_query(query, &BTreeMap::new()).is_err(),
            "{query}"
        );
    }
}

#[test]
fn normalization_retains_match_boundaries_and_group_output_order() {
    for query in [
        "MATCH (n:Node)-[:LINK]->(n) RETURN n.id",
        "MATCH (a:Node)-[:LINK]->(b:Node)-[:LINK]->(c:Node) RETURN c.id",
        "OPTIONAL MATCH (a:Node)-[:LINK]->(b:Node) WHERE b.id = 1 RETURN b.id",
    ] {
        let plan = plan_normalized_pipeline_query(query, &BTreeMap::new()).unwrap();
        assert!(format!("{plan:?}").contains("GraphMatch {"), "{query}");
    }
    let plan = plan_normalized_pipeline_query(
        "MATCH (n:Node) RETURN COUNT(n) AS count, n.id AS id",
        &BTreeMap::new(),
    )
    .unwrap();
    assert!(matches!(plan, LogicalPlan::Project { .. }));
    let plan = plan_normalized_pipeline_query(
        "MATCH (n:Node) RETURN n.id AS id, COUNT(n) AS count",
        &BTreeMap::new(),
    )
    .unwrap();
    assert!(matches!(plan, LogicalPlan::Aggregate { .. }));
}

#[test]
fn projected_entities_only_restore_native_bindings_when_required() {
    for query in [
        "MATCH (n:Node) WITH n AS item RETURN item.id",
        "MATCH (n:Node) WITH n AS item, n.id AS key WHERE key > 0 RETURN item.id ORDER BY key",
        "MATCH (n:Node) WITH n AS item, COUNT(n) AS count RETURN item.id, count",
        "MATCH (n:Node) RETURN n ORDER BY n.id",
    ] {
        let plan = plan_normalized_pipeline_query(query, &BTreeMap::new()).unwrap();
        assert!(
            !format!("{plan:?}").contains("GraphMatch {"),
            "{query}: {plan:?}"
        );
    }
    for query in [
        "MATCH (n:Node) WITH n AS item RETURN id(item)",
        "MATCH (n:Node) WITH n AS item RETURN item._id",
        "MATCH (n:Node) WITH n AS item WHERE item.id > 0 RETURN item.id",
        "MATCH (n:Node) WITH n AS item MATCH (item)-[:LINK]->(next:Node) RETURN next.id",
    ] {
        let plan = plan_normalized_pipeline_query(query, &BTreeMap::new()).unwrap();
        assert!(format!("{plan:?}").contains("GraphMatch {"), "{query}");
    }
}

#[test]
fn independent_node_products_do_not_capture_reused_or_dropped_names() {
    for query in [
        "MATCH (a:Node), (b:Node) RETURN a.id, b.id",
        "MATCH (a:Node) MATCH (b:Node) RETURN a.id, b.id",
    ] {
        let plan = plan_normalized_pipeline_query(query, &BTreeMap::new()).unwrap();
        assert!(format!("{plan:?}").contains("NodeCartesianProduct {"));
        assert!(!format!("{plan:?}").contains("GraphMatch {"));
    }
    for query in [
        "MATCH (n:Node {id: 1}), (n:Node {id: 2}) RETURN n.id",
        "MATCH (n:Node) WITH n.id AS previous MATCH (n:Node) RETURN n.id",
    ] {
        let plan = plan_normalized_pipeline_query(query, &BTreeMap::new()).unwrap();
        assert!(format!("{plan:?}").contains("GraphMatch {"));
    }
}

#[test]
fn aggregate_projection_movement_requires_infallible_typed_selectors() {
    let query = "MATCH (n:Node) WITH n.group AS bucket, COUNT(n) AS count RETURN bucket, count ORDER BY bucket LIMIT 1";
    let plan = plan_normalized_pipeline_query(query, &BTreeMap::new()).unwrap();
    let LogicalPlan::Limit { input, .. } = plan else {
        panic!("expected LIMIT")
    };
    let LogicalPlan::Project { input, .. } = *input else {
        panic!("expected selector projection")
    };
    assert!(matches!(*input, LogicalPlan::Sort { .. }));
    let query = "MATCH (n:Node) WITH n.group AS bucket, COUNT(n) AS count RETURN bucket, 10 / (1 - bucket) AS risky ORDER BY bucket LIMIT 1";
    let plan = plan_normalized_pipeline_query(query, &BTreeMap::new()).unwrap();
    let LogicalPlan::Limit { input, .. } = plan else {
        panic!("expected LIMIT")
    };
    let LogicalPlan::Sort { input, .. } = *input else {
        panic!("risky projection must remain before SORT")
    };
    assert!(matches!(*input, LogicalPlan::Project { .. }));
}

#[test]
fn normalizes_native_expression_order_keys_without_inlining_column_order_keys() {
    let plan = plan_normalized_pipeline_query(
        "MATCH (m:Memory) \
         RETURN m.id AS id \
         ORDER BY COALESCE(m.pagerank_score, m.importance, 0.5) DESC",
        &BTreeMap::new(),
    )
    .unwrap();
    let text = format!("{plan:?}");
    assert!(
        text.contains("SortKey::Expression") || text.contains("key: Expression"),
        "{text}"
    );
    assert!(!text.contains("\\0order."), "{text}");

    let plan = plan_normalized_pipeline_query(
        "MATCH (m:Memory) WITH m AS item, m.id AS id RETURN id ORDER BY COALESCE(item.score, 0)",
        &BTreeMap::new(),
    )
    .unwrap();
    assert!(format!("{plan:?}").contains("\\0order."));
}

#[test]
fn plans_composed_and_aggregate_order_keys() {
    // Arithmetic over native bindings sorts directly, without a hidden column.
    let plan = plan_normalized_pipeline_query(
        "MATCH (m:Memory) RETURN m.id AS id ORDER BY m.importance * -1, size(m.tags) DESC",
        &BTreeMap::new(),
    )
    .unwrap();
    let text = format!("{plan:?}");
    assert!(text.contains("key: Expression(Binary {"), "{text}");
    assert!(text.contains("key: Expression(ListFunction {"), "{text}");
    assert!(!text.contains("\\0order."), "{text}");

    // Aggregate keys resolve to the projected aggregate, aliased or not.
    for query in [
        "MATCH (m:Memory) RETURN m.kind AS kind, sum(m.importance) AS total \
         ORDER BY sum(m.importance) DESC",
        "MATCH (m:Memory) RETURN m.kind AS kind, sum(m.importance) \
         ORDER BY sum(m.importance) DESC",
    ] {
        let text = format!(
            "{:?}",
            plan_normalized_pipeline_query(query, &BTreeMap::new()).unwrap()
        );
        assert!(
            text.contains("key: Column(\"total\")")
                || text.contains("key: Column(\"sum(m.importance)\")"),
            "{text}"
        );
    }
    let error = plan_normalized_pipeline_query(
        "MATCH (m:Memory) RETURN m.kind AS kind ORDER BY count(*)",
        &BTreeMap::new(),
    )
    .unwrap_err()
    .to_string();
    assert!(error.contains("must also be projected"), "{error}");
}

#[test]
fn aggregating_projections_reject_order_keys_outside_their_groups() {
    // A hidden key over an unprojected value would become a grouping key and
    // split the groups, whatever the key's form (#1408).
    for (query, key) in [
        (
            "MATCH (m:Memory) RETURN m.kind AS kind, count(*) AS c ORDER BY m.importance",
            "'m.importance'",
        ),
        (
            "MATCH (m:Memory) RETURN m.kind AS kind, count(*) AS c ORDER BY id(m)",
            "'id(m)'",
        ),
        (
            "MATCH (m:Memory) RETURN count(*) AS c ORDER BY m.kind DESC",
            "'m.kind'",
        ),
        (
            "MATCH (m:Memory) WITH m, m.importance AS importance \
             WITH m.kind AS kind, count(*) AS c ORDER BY importance RETURN kind, c",
            "'importance'",
        ),
        (
            "MATCH (m:Memory) RETURN m.kind AS kind, count(*) AS c ORDER BY m.importance + 1",
            "expression",
        ),
    ] {
        let error = plan_normalized_pipeline_query(query, &BTreeMap::new()).unwrap_err();
        let HawDBError::Semantic(message) = &error else {
            panic!("{query}: {error:?}");
        };
        assert!(
            message.starts_with(&format!(
                "ORDER BY key {key} is not in scope after an aggregating RETURN or WITH"
            )),
            "{query}: {message}"
        );
    }
    // Projected names, aggregates and keys equal to a projected grouping
    // expression order the existing groups.
    for query in [
        "MATCH (m:Memory) RETURN m.kind AS kind, count(*) AS c ORDER BY kind, c DESC",
        "MATCH (m:Memory) RETURN m.kind AS kind, count(*) AS c ORDER BY m.kind",
        "MATCH (m:Memory) RETURN m.kind, count(*) AS c ORDER BY m.kind",
        "MATCH (m:Memory) WITH m.kind AS kind, count(*) AS c ORDER BY m.kind LIMIT 1 \
         RETURN kind, c",
    ] {
        if let Err(error) = plan_normalized_pipeline_query(query, &BTreeMap::new()) {
            panic!("{query}: {error}");
        }
    }
    // A non-aggregating projection still sorts by an unprojected value.
    plan_normalized_pipeline_query(
        "MATCH (m:Memory) RETURN m.kind AS kind ORDER BY m.importance, id(m)",
        &BTreeMap::new(),
    )
    .unwrap();
}

#[test]
fn normalizes_native_graph_columns_in_hidden_order_expressions() {
    let plan = plan_normalized_pipeline_query(
        "MATCH (s:Source) \
         WITH s, CASE WHEN s.name IS NOT NULL THEN lower(s.name) ELSE '' END AS search_name \
         RETURN s.id, search_name \
         ORDER BY COALESCE(s.memory_count, 0) DESC",
        &BTreeMap::new(),
    )
    .unwrap();
    let text = format!("{plan:?}");
    assert!(
        text.contains(
            "Expression(Coalesce([Property { variable: \"s\", property: \"memory_count\" }"
        ),
        "{text}"
    );
    assert!(!text.contains("\\0order."), "{text}");
}

#[test]
fn normalizes_a_later_bound_source_match_to_an_expand() {
    let plan = plan_normalized_pipeline_query(
        "MATCH (c:Memory {is_crystal: true})-[:SYNTHESIZED_FROM]->(src:Memory) \
         MATCH (src)-[:EVOLVES]-(newer:Memory) \
         WHERE newer.created_at > c.created_at \
         RETURN newer.id",
        &BTreeMap::new(),
    )
    .unwrap();
    let text = format!("{plan:?}");
    assert_eq!(text.matches("Expand {").count(), 2, "{text}");
    assert!(!text.contains("GraphMatch {"), "{text}");
    assert!(text.contains("source_variable: \"src\""), "{text}");
}

#[test]
fn normalizes_column_constrained_node_matches_to_node_column_lookups() {
    for query in [
        "MATCH (a:Source) WITH a.id AS source_id \
         MATCH (b:Memory) WHERE b.source_id = source_id RETURN b.id",
        "MATCH (a:Source) WITH a.id AS source_id \
         OPTIONAL MATCH (b:Memory) WHERE b.source_id = source_id RETURN b.id",
    ] {
        let plan = plan_normalized_pipeline_query(query, &BTreeMap::new()).unwrap();
        assert!(
            format!("{plan:?}").contains("NodeColumnLookup {"),
            "{query}"
        );
    }
    let plan = plan_normalized_pipeline_query(
        "MATCH (b:Memory) WHERE b.source_id = 'source' RETURN b.id",
        &BTreeMap::new(),
    )
    .unwrap();
    assert!(!format!("{plan:?}").contains("NodeColumnLookup {"));
}

#[test]
fn conjunctive_column_constraints_lookup_one_key_with_a_node_predicate() {
    // The key need not be the first conjunct, and nested conjunctions flatten.
    for query in [
        "MATCH (a:Source) WITH a.id AS source_id, a.space AS space \
         MATCH (b:Memory) WHERE b.source_id = source_id AND b.space <> space AND b.kind =~ 'x.*' \
         RETURN b.id",
        "MATCH (a:Source) WITH a.id AS source_id \
         MATCH (b:Memory) WHERE b.kind =~ 'x.*' AND (b.source_id = source_id AND b.live IS NOT NULL) \
         RETURN b.id",
    ] {
        let plan = plan_normalized_pipeline_query(query, &BTreeMap::new()).unwrap();
        let LogicalPlan::Project { input, .. } = plan else {
            panic!("expected projection: {query}")
        };
        assert!(
            matches!(
                &*input,
                LogicalPlan::NodeColumnLookup {
                    property,
                    column,
                    optional: false,
                    node_visibility_predicate: Some(_),
                    ..
                } if property == "source_id" && column == "source_id"
            ),
            "{query}: {input:?}"
        );
    }
    // A filter above an optional lookup would drop its NULL row.
    let plan = plan_normalized_pipeline_query(
        "MATCH (a:Source) WITH a.id AS source_id \
         OPTIONAL MATCH (b:Memory) WHERE b.source_id = source_id AND b.live = true RETURN b.id",
        &BTreeMap::new(),
    )
    .unwrap();
    assert!(
        !format!("{plan:?}").contains("NodeColumnLookup {"),
        "{plan:?}"
    );
    // Another equality on the node may be the indexed one the scan would seek.
    for other in [
        "b.live = true",
        "b.space = source_id",
        "source_id = b.space",
        "b.live IN [true]",
    ] {
        let plan = plan_normalized_pipeline_query(
            &format!(
                "MATCH (a:Source) WITH a.id AS source_id \
                 MATCH (b:Memory) WHERE b.source_id = source_id AND {other} RETURN b.id"
            ),
            &BTreeMap::new(),
        )
        .unwrap();
        assert!(
            !format!("{plan:?}").contains("NodeColumnLookup {"),
            "{other}: {plan:?}"
        );
    }
    // A residual that can fail keeps the scan, which evaluates it on every node.
    let plan = plan_normalized_pipeline_query(
        "MATCH (a:Source) WITH a.id AS source_id \
         MATCH (b:Memory) WHERE b.source_id = source_id AND head(b.tags) = 1 RETURN b.id",
        &BTreeMap::new(),
    )
    .unwrap();
    assert!(
        !format!("{plan:?}").contains("NodeColumnLookup {"),
        "{plan:?}"
    );
    // Without a `property = column` conjunct there is nothing to look up.
    let plan = plan_normalized_pipeline_query(
        "MATCH (a:Source) WITH a.id AS source_id \
         MATCH (b:Memory) WHERE source_id = b.source_id AND b.live = true RETURN b.id",
        &BTreeMap::new(),
    )
    .unwrap();
    assert!(
        !format!("{plan:?}").contains("NodeColumnLookup {"),
        "{plan:?}"
    );
}

#[test]
fn normalizes_predicate_free_optional_matches_to_optional_expands() {
    let plan = plan_normalized_pipeline_query(
        "MATCH (m:Memory) OPTIONAL MATCH (m)-[:HAS_LABEL]->(l:Label) \
         RETURN m.id, COLLECT(DISTINCT l.name) AS labels",
        &BTreeMap::new(),
    )
    .unwrap();
    let text = format!("{plan:?}");
    assert!(text.contains("Expand {"), "{text}");
    assert!(text.contains("optional: true"), "{text}");
    assert!(!text.contains("GraphMatch {"), "{text}");
}

#[test]
fn normalizes_distinct_fixed_type_multi_hop_matches_to_expands() {
    let plan = plan_normalized_pipeline_query(
        "MATCH (m:Memory)-[:SYNTHESIZED_FROM]->(src:Memory)-[:MENTIONS]->(e:Entity) \
         WHERE m.is_crystal = true AND e.community_id IS NOT NULL \
         RETURN m.id, e.community_id",
        &BTreeMap::new(),
    )
    .unwrap();
    let text = format!("{plan:?}");
    assert_eq!(text.matches("Expand {").count(), 2, "{text}");
    assert!(!text.contains("GraphMatch {"), "{text}");
}

#[test]
fn chained_match_does_not_move_expression_filters() {
    let plan = plan_normalized_pipeline_query(
        "MATCH (a:Node) WHERE lower(a.name) = 'alpha' \
         MATCH (a)-[:LINK]->(b:Node) \
         RETURN b.id",
        &BTreeMap::new(),
    )
    .unwrap();
    let text = format!("{plan:?}");
    assert!(text.contains("ExpressionEq"), "{text}");
    assert!(
        text.find("Expand {").unwrap() < text.find("Filter {").unwrap(),
        "{text}"
    );
}

#[test]
fn lowers_a_single_optional_relationship_count_to_optional_degree() {
    let plan = plan_pipeline_query(
        "MATCH (e:Entity {id: 1}) \
         OPTIONAL MATCH (e)-[r:RELATES_TO]->(other:Entity) \
         WITH e, COUNT(r) AS degree \
         RETURN e.id, degree",
        &BTreeMap::new(),
    )
    .unwrap();
    let text = format!("{plan:?}");
    assert!(text.contains("OptionalDegree {"), "{text}");
    assert!(!text.contains("GraphMatch {"), "{text}");

    let target_count = plan_pipeline_query(
        "MATCH (e:Entity {id: 1}) \
         OPTIONAL MATCH (e)-[:RELATES_TO]->(other:Entity) \
         WITH e, COUNT(other) AS degree \
         RETURN e.id, degree",
        &BTreeMap::new(),
    )
    .unwrap();
    assert!(format!("{target_count:?}").contains("OptionalDegree {"));

    let reversed_direct_count = plan_pipeline_query(
        "MATCH (e:Entity) \
         OPTIONAL MATCH (m:Memory)-[:MENTIONS]->(e) \
         RETURN e.id, COUNT(m) AS memory_count",
        &BTreeMap::new(),
    )
    .unwrap();
    let text = format!("{reversed_direct_count:?}");
    assert!(text.contains("OptionalDegree {"), "{text}");
    assert!(!text.contains("Aggregate {"), "{text}");

    let reversed_with_filter = plan_pipeline_query(
        "MATCH (e:Entity) \
         OPTIONAL MATCH (:Memory)-[r:MENTIONS]->(e) \
         WITH e, COUNT(r) AS mention_count WHERE mention_count < $after \
         RETURN e.id, mention_count",
        &BTreeMap::from([("after".to_string(), Value::Int(2))]),
    )
    .unwrap();
    let text = format!("{reversed_with_filter:?}");
    assert!(text.contains("OptionalDegree {"), "{text}");
    assert!(text.contains("Filter {"), "{text}");

    let searched_entities = plan_pipeline_query(
        "MATCH (e:Entity) \
         WHERE lower(e.name) CONTAINS $query \
         OPTIONAL MATCH (m:Memory)-[:MENTIONS]->(e) \
         RETURN e.id, COUNT(m) AS memory_count \
         ORDER BY CASE WHEN lower(e.name) = $query THEN 0 ELSE 1 END ASC, memory_count DESC \
         LIMIT $limit",
        &BTreeMap::from([
            ("query".to_string(), Value::String("entity".to_string())),
            ("limit".to_string(), Value::Int(2)),
        ]),
    )
    .unwrap();
    let text = format!("{searched_entities:?}");
    assert!(text.contains("OptionalDegree {"), "{text}");

    let searched_entities = plan_normalized_pipeline_query(
        "MATCH (e:Entity) \
         WHERE lower(e.name) CONTAINS $query \
         OPTIONAL MATCH (m:Memory)-[:MENTIONS]->(e) \
         RETURN e.id, COUNT(m) AS memory_count \
         ORDER BY CASE WHEN lower(e.name) = $query THEN 0 ELSE 1 END ASC, memory_count DESC \
         LIMIT $limit",
        &BTreeMap::from([
            ("query".to_string(), Value::String("entity".to_string())),
            ("limit".to_string(), Value::Int(2)),
        ]),
    )
    .unwrap();
    let text = format!("{searched_entities:?}");
    assert!(text.contains("key: Expression"), "{text}");
    assert!(!text.contains("\\0order."), "{text}");
}

#[test]
fn normalizes_global_optional_counts_to_expands() {
    for query in [
        "MATCH (t:Thread {id: 1}) OPTIONAL MATCH (t)-[:CONTAINS]->(m:Message) RETURN COUNT(m)",
        "MATCH (t:Thread)-[:CONTAINS]->(m:Message) OPTIONAL MATCH (:Memory)-[r:EXTRACTED_FROM]->(m) RETURN COUNT(r)",
    ] {
        let plan = plan_normalized_pipeline_query(query, &BTreeMap::new()).unwrap();
        let text = format!("{plan:?}");
        assert!(text.contains("Aggregate {"), "{text}");
        assert!(text.contains("Expand {"), "{text}");
        assert!(!text.contains("GraphMatch {"), "{text}");
        assert!(!text.contains("optional: true"), "{text}");
    }
}

#[test]
fn lowers_two_optional_relationship_counts_to_a_count_sum() {
    let plan = plan_pipeline_query(
        "MATCH (e:Entity {id: 1}) \
         OPTIONAL MATCH (e)-[r1:RELATES_TO]-() \
         OPTIONAL MATCH ()-[r2:RELATES_TO]->(e) \
         RETURN (COUNT(DISTINCT r1) + COUNT(DISTINCT r2))",
        &BTreeMap::new(),
    )
    .unwrap();
    let text = format!("{plan:?}");
    assert!(text.contains("OptionalRelationshipCountSum {"), "{text}");
    assert!(text.contains("distinct: true"), "{text}");

    let filtered = plan_pipeline_query(
        "MATCH (e:Entity {id: $eid}) \
         OPTIONAL MATCH (e)-[r1:RELATES_TO]-() \
         WHERE r1.source_reference <> $mid OR r1.source_reference IS NULL OR r1.source_reference = '' \
         OPTIONAL MATCH ()-[r2:RELATES_TO]->(e) \
         WHERE r2.source_reference <> $mid OR r2.source_reference IS NULL OR r2.source_reference = '' \
         RETURN (COUNT(r1) + COUNT(r2))",
        &BTreeMap::from([
            ("eid".to_string(), Value::String("entity".to_string())),
            ("mid".to_string(), Value::String("memory".to_string())),
        ]),
    )
    .unwrap();
    let text = format!("{filtered:?}");
    assert!(text.contains("PropertyNotEqOrEmpty"), "{text}");
}

#[test]
fn derives_thread_repair_stats_only_for_the_complete_fixed_schema_pipeline() {
    let query = "MATCH (t:Thread) \
        OPTIONAL MATCH (ti:ThreadIdentity) WHERE ti.thread_node_id = t.id \
        WITH t, COUNT(ti) AS identity_refs \
        OPTIONAL MATCH (t)-[:CONTAINS]->(msg:Message) \
        WITH t, identity_refs, COUNT(msg) AS legacy_messages \
        OPTIONAL MATCH (t)-[:COMPACTS_TO]->(m:Memory) \
        RETURN t.id, t.thread_id, \
            CASE WHEN t.space_id IS NULL OR t.space_id = '' THEN 'default' ELSE t.space_id END, \
            COALESCE(t.message_count, 0), identity_refs, legacy_messages, COUNT(m) \
        ORDER BY t.id ASC";
    let plan = plan_pipeline_query(query, &BTreeMap::new()).unwrap();
    assert!(matches!(plan, LogicalPlan::ThreadRepairStats { .. }));

    let limited = format!("{query} SKIP 2 LIMIT 5");
    let plan = plan_pipeline_query(&limited, &BTreeMap::new()).unwrap();
    assert!(matches!(
        plan,
        LogicalPlan::Limit {
            offset: 2,
            limit: Some(5),
            input,
        } if matches!(*input, LogicalPlan::ThreadRepairStats { .. })
    ));

    let non_schema_query = query.replace("t.thread_id", "t.id");
    let plan = plan_pipeline_query(&non_schema_query, &BTreeMap::new()).unwrap();
    assert!(!matches!(plan, LogicalPlan::ThreadRepairStats { .. }));
}

#[test]
fn bounded_match_rejects_unrepresentable_relationship_shapes_before_normalization() {
    for range in ["0..1", "1..2", "2..2"] {
        for pattern in [format!("(a:Node)-[*{range}]->(b:Node)")] {
            for prefix in ["MATCH", "OPTIONAL MATCH"] {
                let query = format!("{prefix} {pattern} RETURN b.id");
                hawdb_cypher::parse_pipeline(&query).unwrap();
                for plan in [
                    plan_pipeline_query(&query, &BTreeMap::new()),
                    plan_normalized_pipeline_query(&query, &BTreeMap::new()),
                ] {
                    assert!(
                        matches!(plan, Err(HawDBError::Semantic(ref message))
                        if message.contains("supported only for one-hop patterns")),
                        "{query}: {plan:?}"
                    );
                }
            }
        }
        // Finite bounded patterns with variables or property maps now plan.
        for pattern in [
            format!("(a:Node)-[r:LINK*{range}]->(b:Node)"),
            format!("(a:Node)-[:LINK*{range} {{weight: 1}}]->(b:Node)"),
        ] {
            for prefix in ["MATCH", "OPTIONAL MATCH"] {
                let query = format!("{prefix} {pattern} RETURN b.id");
                hawdb_cypher::parse_pipeline(&query).unwrap();
                plan_pipeline_query(&query, &BTreeMap::new()).unwrap();
                plan_normalized_pipeline_query(&query, &BTreeMap::new()).unwrap();
            }
        }
    }
    for pattern in [
        "(a:Node)-[r:LINK]->(b:Node)",
        "(a:Node)-[:LINK {weight: 1}]->(b:Node)",
        "(a:Node)-[]->(b:Node)",
        "(a:Node)<-[:LINK]-(b:Node)",
        "(a:Node)-[:LINK]-(b:Node)",
        "(a:Node)-[:LINK*0..1]->(b:Node)",
        "(a:Node)-[:LINK*1..2]->(b:Node {id: 2})",
        "(a:Node)<-[:LINK*1..2]-(b:Node)",
        "(a:Node)-[:LINK*2..2]-(b:Node)",
        "(a:Node)<-[:LINK*0..1]-(b:Node)",
    ] {
        let query = format!("MATCH {pattern} RETURN b.id");
        plan_pipeline_query(&query, &BTreeMap::new()).unwrap();
        plan_normalized_pipeline_query(&query, &BTreeMap::new()).unwrap();
    }
}

#[test]
fn ranked_evidence_and_multi_with_plans_normalize_their_match_input() {
    let query = "MATCH (n:Node) WHERE n.visible = true WITH n.group_id AS g, n.id AS doc, n.score AS score WITH g, collect_top(doc, score, 2) AS evidence RETURN g, evidence";
    let parsed = hawdb_cypher::parse_pipeline(query).unwrap();
    let plan = plan_parsed_pipeline_query(&parsed, &BTreeMap::new()).unwrap();
    let debug = format!("{plan:?}");
    assert!(!debug.contains("GraphMatch {"), "{debug}");
    assert!(debug.contains("Ranked {"));
    // Ordinary multi-WITH statements normalize their MATCH as well (#1425).
    let ordinary = query.replace("collect_top(doc, score, 2)", "collect(doc)");
    let parsed = hawdb_cypher::parse_pipeline(&ordinary).unwrap();
    let debug = format!(
        "{:?}",
        plan_parsed_pipeline_query(&parsed, &BTreeMap::new()).unwrap()
    );
    assert!(!debug.contains("GraphMatch {"), "{debug}");
    assert!(debug.contains("NodeScan {"), "{debug}");
}

#[test]
fn multi_with_statements_normalize_every_match() {
    // LDBC IC4 and IC3-style chains: a second WITH must not keep the leading
    // MATCH as a generic GraphMatch (#1425).
    let parameters = BTreeMap::from([
        ("personId".to_string(), Value::Int(1)),
        ("startDate".to_string(), Value::Int(100)),
        ("endDate".to_string(), Value::Int(250)),
    ]);
    for query in [
        "MATCH (person:Person {id: $personId})-[:KNOWS]-(friend:Person), (friend)<-[:HAS_CREATOR]-(post:Post)-[:HAS_TAG]->(tag) WITH DISTINCT tag, post WITH tag, CASE WHEN $endDate > post.creationDate >= $startDate THEN 1 ELSE 0 END AS valid, CASE WHEN $startDate > post.creationDate THEN 1 ELSE 0 END AS inValid WITH tag, sum(valid) AS postCount, sum(inValid) AS inValidPostCount WHERE postCount > 0 AND inValidPostCount = 0 RETURN tag.name AS tagName, postCount ORDER BY postCount DESC, tagName ASC LIMIT 10",
        "MATCH (person:Person {id: $personId})-[:KNOWS]-(friend:Person) WITH DISTINCT friend WITH friend MATCH (friend)<-[:HAS_CREATOR]-(post:Post) RETURN count(post) AS posts",
    ] {
        let parsed = hawdb_cypher::parse_pipeline(query).unwrap();
        let debug = format!(
            "{:?}",
            plan_parsed_pipeline_query(&parsed, &parameters).unwrap()
        );
        assert!(
            debug.contains(
                "Expand { source_variable: \"person\", source_label: \"Person\", rel_variable: None, rel_type: \"KNOWS\""
            ),
            "{query}\n{debug}"
        );
        assert!(
            debug.contains("NodeScan { variable: \"person\", label: \"Person\" }"),
            "{query}\n{debug}"
        );
    }
    // The IC4 comma pattern is one native chain with no generic matcher left.
    let parsed = hawdb_cypher::parse_pipeline(
        "MATCH (person:Person {id: $personId})-[:KNOWS]-(friend:Person), (friend)<-[:HAS_CREATOR]-(post:Post)-[:HAS_TAG]->(tag) WITH DISTINCT tag, post WITH tag, post.creationDate AS date WITH tag, count(date) AS posts RETURN tag.name AS name, posts",
    )
    .unwrap();
    let debug = format!(
        "{:?}",
        plan_parsed_pipeline_query(&parsed, &parameters).unwrap()
    );
    assert!(!debug.contains("GraphMatch {"), "{debug}");
}

#[test]
fn comma_patterns_continue_native_chains_only_from_compatible_bindings() {
    let plan = |query: &str| {
        format!(
            "{:?}",
            plan_normalized_pipeline_query(query, &BTreeMap::new()).unwrap()
        )
    };
    for query in [
        "MATCH (a:A {id: 1})-[:R]->(b:B), (b)-[:S]->(c) RETURN c",
        "MATCH (a:A {id: 1})-[:R]->(b:B), (b:B {x: 2})-[:S]->(c) RETURN c",
        "MATCH (a:A {id: 1})-[:R]->(b:B), (a)-[:S]->(c) RETURN b, c",
    ] {
        let debug = plan(query);
        assert!(!debug.contains("GraphMatch {"), "{query}\n{debug}");
    }
    let debug = plan("MATCH (a:A {id: 1})-[:R]->(b:B), (b:B {x: 2})-[:S]->(c) RETURN c");
    assert!(debug.contains("property: \"x\""), "{debug}");
    for query in [
        // A narrower label on the repeated node is a check Expand cannot carry.
        "MATCH (a:A)-[:R]->(b), (b:B)-[:S]->(c) RETURN c",
        // Relationship isomorphism across comma patterns needs GraphMatch.
        "MATCH (a:A)-[:R]->(b), (b)-[:R]->(c) RETURN c",
        // Disconnected comma patterns are not one chain.
        "MATCH (a:A)-[:R]->(b), (c)-[:S]->(d) RETURN d",
    ] {
        let debug = plan(query);
        assert!(debug.contains("GraphMatch {"), "{query}\n{debug}");
    }
}

fn planned_aggregations(plan: &LogicalPlan) -> &[Aggregation] {
    match plan {
        LogicalPlan::Aggregate { items, .. } => items,
        LogicalPlan::Project { input, .. }
        | LogicalPlan::Sort { input, .. }
        | LogicalPlan::Limit { input, .. }
        | LogicalPlan::Filter { input, .. }
        | LogicalPlan::Distinct { input } => planned_aggregations(input),
        other => panic!("expected an aggregate plan, got {other:?}"),
    }
}

#[test]
fn simple_aggregate_arguments_keep_direct_targets() {
    let plan = plan_pipeline_query(
        "MATCH (n:Item) RETURN count(n.x) AS c, min(n.x) AS lo, avg(n.x) AS mean, sum(n.x) AS total, count(DISTINCT n.x) AS d",
        &BTreeMap::new(),
    )
    .unwrap();
    let property = || AggregateTarget::Property {
        variable: "n".into(),
        property: "x".into(),
    };
    let planned = planned_aggregations(&plan)
        .iter()
        .map(|item| (item.function, item.target.clone(), item.distinct))
        .collect::<Vec<_>>();
    assert_eq!(
        planned,
        [
            (AggregateFunction::Count, property(), false),
            (AggregateFunction::Min, property(), false),
            (AggregateFunction::Avg, property(), false),
            (AggregateFunction::Sum, property(), false),
            (AggregateFunction::Count, property(), true),
        ]
    );
}

#[test]
fn expression_aggregate_arguments_evaluate_per_row() {
    let plan = plan_pipeline_query(
        "MATCH (n:Item) RETURN n.g AS g, sum(n.x * 2) AS doubled, count(DISTINCT n.x % 2), max(-n.x) AS neg",
        &BTreeMap::new(),
    )
    .unwrap();
    let items = planned_aggregations(&plan);
    let property = || {
        Box::new(ProjectionExpression::Property {
            variable: "n".into(),
            property: "x".into(),
        })
    };
    assert_eq!(items.len(), 3);
    assert_eq!(items[0].function, AggregateFunction::Sum);
    assert_eq!(
        items[0].target,
        AggregateTarget::Expression(ProjectionExpression::Binary {
            left: property(),
            op: ScalarBinaryOp::Multiply,
            right: Box::new(ProjectionExpression::Literal(Value::Int(2))),
        })
    );
    assert_eq!(items[1].function, AggregateFunction::Count);
    assert!(items[1].distinct);
    assert_eq!(
        items[2].target,
        AggregateTarget::Expression(ProjectionExpression::Binary {
            left: Box::new(ProjectionExpression::Literal(Value::Int(-1))),
            op: ScalarBinaryOp::Multiply,
            right: property(),
        })
    );

    let plan = plan_pipeline_query(
        "MATCH (n:Item) WITH n.g AS g, n.x AS x RETURN g, sum(x * 2) AS s, min(x) AS lo",
        &BTreeMap::new(),
    )
    .unwrap();
    let items = planned_aggregations(&plan);
    assert_eq!(
        items[0].target,
        AggregateTarget::Expression(ProjectionExpression::Binary {
            left: Box::new(ProjectionExpression::Column("x".into())),
            op: ScalarBinaryOp::Multiply,
            right: Box::new(ProjectionExpression::Literal(Value::Int(2))),
        })
    );
    assert_eq!(items[1].target, AggregateTarget::Column("x".into()));
}

#[test]
fn nested_aggregate_arguments_are_rejected() {
    let error = plan_pipeline_query(
        "MATCH (n:Item) RETURN sum(count(n) + 1) AS s",
        &BTreeMap::new(),
    )
    .unwrap_err();
    assert!(
        error.to_string().contains("cannot contain aggregate"),
        "{error}"
    );
}

#[test]
fn relationship_merge_batch_keeps_unrelated_mutation_errors_specific() {
    for (query, expected) in [
        (
            "MERGE (n:A {id: 1}) WITH n RETURN n",
            "mutation has unsupported following clauses",
        ),
        (
            "UNWIND [1] AS row CREATE (:A {id: row})",
            "row-bound value 'row' is not supported in this position",
        ),
        (
            "UNWIND [1] AS row MERGE (:A {id: row})",
            "row-bound value 'row' is not supported in this position",
        ),
    ] {
        let error = plan_pipeline_query(query, &BTreeMap::new()).unwrap_err();
        assert!(error.to_string().contains(expected), "{error:?}");
    }
}

#[test]
fn relationship_merge_batch_retains_box_payload_and_projection_capacity() {
    use hawdb_core::RetainedHeapBytes;
    let parameters = BTreeMap::from([("ids".into(), Value::List(vec![Value::Int(1)]))]);
    let plan = plan_pipeline_query("MATCH (s:Skill {id: 1}) UNWIND $ids AS key MATCH (m:Memory {id: key}) MERGE (s)-[r:EVIDENCE]->(m) RETURN m.id", &parameters).unwrap();
    let LogicalPlan::UnwindMutation { mut operation, .. } = plan else {
        panic!("expected row mutation")
    };
    assert_eq!(BatchMutationValue::Row.retained_heap_bytes(), Some(0));
    let baseline = operation.retained_heap_bytes().unwrap();
    let payload_bytes = 64 * 1024;
    {
        let BatchMutationOperation::MergeRelationship(merge) = &mut operation else {
            panic!("expected relationship mutation")
        };
        assert!(baseline >= std::mem::size_of_val(merge.as_ref()));
        merge.on_create_properties.insert(
            "payload".into(),
            BatchMutationValue::Static(Value::String("x".repeat(payload_bytes))),
        );
    }
    let with_payload = operation.retained_heap_bytes().unwrap();
    assert!(with_payload >= baseline + payload_bytes);
    {
        let BatchMutationOperation::MergeRelationship(merge) = &mut operation else {
            panic!("expected relationship mutation")
        };
        let projection = &mut merge.returns.as_mut().unwrap()[0];
        projection
            .name
            .reserve_exact(payload_bytes + projection.name.capacity());
    }
    assert!(operation.retained_heap_bytes().unwrap() >= with_payload + payload_bytes);
}

#[test]
fn row_bound_pattern_properties_reuse_lookup_and_optional_predicates() {
    let parameters = BTreeMap::from([("ids".into(), Value::List(vec![Value::Int(1)]))]);
    for optional in [false, true] {
        let prefix = if optional { "OPTIONAL MATCH" } else { "MATCH" };
        let query = format!("UNWIND $ids AS candidate_id WITH candidate_id {prefix} (n:Item {{id: candidate_id}}) RETURN n.id");
        let plan = plan_normalized_pipeline_query(&query, &parameters).unwrap();
        let LogicalPlan::Project { input, .. } = plan else {
            panic!("expected projection")
        };
        assert!(
            matches!(*input, LogicalPlan::NodeColumnLookup { optional: actual, .. } if actual == optional)
        );
    }
    let plan = plan_normalized_pipeline_query(
        "UNWIND $ids AS candidate_id OPTIONAL MATCH (n:Item {id: candidate_id, active: true}) WHERE n.other = 1 RETURN n.id",
        &parameters,
    ).unwrap();
    let LogicalPlan::Project { input, .. } = plan else {
        panic!("expected projection")
    };
    let LogicalPlan::GraphMatch { program, .. } = *input else {
        panic!("expected correlated MATCH")
    };
    assert!(program.optional);
    assert!(matches!(program.predicate, Some(Predicate::And(_))));
    let GraphMatchStep::Node(node) = &program.steps[0] else {
        panic!("expected node step")
    };
    assert_eq!(
        node.properties,
        BTreeMap::from([("active".into(), Value::Bool(true))])
    );
}

fn graph_match_steps(plan: &LogicalPlan, steps: &mut Vec<GraphMatchStep>) {
    match plan {
        LogicalPlan::GraphMatch { program, input } => {
            steps.extend(program.steps.iter().cloned());
            if let Some(input) = input {
                graph_match_steps(input, steps);
            }
        }
        LogicalPlan::Project { input, .. }
        | LogicalPlan::Filter { input, .. }
        | LogicalPlan::Aggregate { input, .. }
        | LogicalPlan::Distinct { input }
        | LogicalPlan::Sort { input, .. }
        | LogicalPlan::Limit { input, .. } => graph_match_steps(input, steps),
        _ => {}
    }
}

#[test]
fn relationship_type_disjunctions_stay_generic_graph_matches() {
    let text = |plan: &LogicalPlan| format!("{plan:?}");
    for query in [
        "MATCH (a:N)-[:A|B]->(b) RETURN b.id",
        "MATCH (a:N)-[r:A|:B]-(b) RETURN r",
        "MATCH (a:N)-[:A|B*0..]->(b) RETURN b.id",
        "MATCH (a:N) MATCH (a)-[:A|B]->(b) RETURN b.id",
        "MATCH (a:N) OPTIONAL MATCH (a)-[:A|B]->(b) RETURN a.id, b.id",
        "MATCH (a:N) OPTIONAL MATCH (a)-[r:A|B]->() RETURN a.id, count(r) AS n",
        "MATCH (a:N) OPTIONAL MATCH (a)-[r:A|B]->(b) RETURN count(b) AS n",
    ] {
        let plan = plan_normalized_pipeline_query(query, &BTreeMap::new()).unwrap();
        let rendered = text(&plan);
        // No single-type operator may stand in for the disjunction.
        for single in [
            "Expand { source_variable",
            "OptionalDegree",
            "RelationshipCount",
        ] {
            assert!(!rendered.contains(single), "{query}: {rendered}");
        }
        let mut steps = Vec::new();
        graph_match_steps(&plan, &mut steps);
        let disjunctions = steps
            .iter()
            .filter_map(GraphMatchStep::rel_type_disjunction)
            .collect::<Vec<_>>();
        assert_eq!(
            disjunctions,
            vec![&["A".to_string(), "B".to_string()][..]],
            "{query}"
        );
        assert!(rendered.contains("rel_types: A|B"), "{query}: {rendered}");
    }
    // A single type keeps its earlier plan text and normalization.
    let single = plan_normalized_pipeline_query(
        "MATCH (a:N) MATCH (a)-[:A]->(b) RETURN b.id",
        &BTreeMap::new(),
    )
    .unwrap();
    let rendered = text(&single);
    assert!(rendered.contains("Expand { source_variable"), "{rendered}");
    assert!(!rendered.contains("rel_types"), "{rendered}");
}

#[test]
fn relationship_type_disjunctions_are_rejected_outside_match_reads() {
    for query in [
        "MATCH (a:N {id: 1}), (b:N {id: 2}) CREATE (a)-[:A|B]->(b)",
        "MATCH (a:N {id: 1}), (b:N {id: 2}) MERGE (a)-[:A|B]->(b)",
        "MATCH ()-[r:A|B]->() DELETE r",
        "MATCH (a:N)-[r:A|B]->() SET r.w = 1",
        "MATCH (a:N)-[:A|B]->(b) SET b.w = 1",
        "MATCH (a:N {id: 1}), (b:N {id: 2}) MATCH p = shortestPath((a)-[:A|B*]->(b)) RETURN p",
        "MATCH p = (a:N)-[:A|B* ALL SHORTEST 1..3]->(b:N) WHERE id(a) = 1 AND id(b) = 2 RETURN length(p) AS hops",
    ] {
        let error = plan_pipeline_query(query, &BTreeMap::new())
            .err()
            .unwrap_or_else(|| panic!("{query} planned"));
        assert!(
            error
                .to_string()
                .contains("relationship type disjunction :A|B is not supported"),
            "{query}: {error}"
        );
    }
}

fn graph_match_imports(plan: &LogicalPlan, imports: &mut Vec<GraphBindingImport>) {
    match plan {
        LogicalPlan::GraphMatch { program, input } => {
            imports.extend(program.imports.iter().cloned());
            if let Some(input) = input {
                graph_match_imports(input, imports);
            }
        }
        LogicalPlan::Project { input, .. }
        | LogicalPlan::Filter { input, .. }
        | LogicalPlan::Aggregate { input, .. }
        | LogicalPlan::Distinct { input }
        | LogicalPlan::Sort { input, .. }
        | LogicalPlan::Limit { input, .. }
        | LogicalPlan::UnwindRows { input, .. } => graph_match_imports(input, imports),
        _ => {}
    }
}

#[test]
fn unwound_variables_import_as_nodes_in_later_matches() {
    for query in [
        "MATCH (p:Person)-[:KNOWS]-(friend) WITH collect(friend) AS friends \
         UNWIND friends AS f MATCH (f)<-[:HAS_CREATOR]-(m:Message) RETURN f.id, count(m)",
        "MATCH (p:Person)-[:KNOWS]-(friend) WITH collect(friend) AS friends \
         UNWIND friends AS f WITH DISTINCT f MATCH (f:Person)<-[:HAS_CREATOR]-(m) RETURN m",
        "UNWIND $nodes AS f MATCH (m)-[:HAS_CREATOR]->(f) RETURN m",
        "UNWIND [1, 2] AS f OPTIONAL MATCH (f)-[:R]->(g) RETURN g",
    ] {
        let parameters = BTreeMap::from([("nodes".into(), Value::List(Vec::new()))]);
        for plan in [
            plan_pipeline_query(query, &parameters),
            plan_normalized_pipeline_query(query, &parameters),
        ] {
            let plan = plan.unwrap_or_else(|error| panic!("{query}: {error}"));
            let mut imports = Vec::new();
            graph_match_imports(&plan, &mut imports);
            assert!(
                imports.contains(&GraphBindingImport {
                    variable: "f".into(),
                    column: "f".into(),
                    kind: GraphEntityKind::Node,
                }),
                "{query}: {plan:?}"
            );
        }
    }
    // Other scalar bindings, and unwound relationships, keep the refusal.
    for query in [
        "WITH 1 AS f MATCH (f)-[:R]->() RETURN f",
        "UNWIND [1] AS r MATCH ()-[r:R]->() RETURN r",
    ] {
        let error = plan_pipeline_query(query, &BTreeMap::new())
            .err()
            .unwrap_or_else(|| panic!("{query} planned"));
        assert!(
            error.to_string().contains("incompatible MATCH type"),
            "{query}: {error}"
        );
    }
}

#[test]
fn general_set_values_bind_row_evaluation_and_fixed_forms_keep_their_commands() {
    let parameters = BTreeMap::from([
        ("id".to_string(), Value::String("a".into())),
        ("d".to_string(), Value::Float(0.5)),
        ("s".to_string(), Value::String("x".into())),
    ]);
    let plan = |query: &str| plan_pipeline_query(query, &parameters);

    let LogicalPlan::MatchSet(set) = plan(
        "MATCH (e:E {id: $id})-[:R]->(:F) SET e.score = e.score * 0.5 + $d, \
         e.count = e.count + 1 RETURN e.score AS score",
    )
    .unwrap() else {
        panic!("expected row evaluation");
    };
    // The anonymous endpoint is not read; `e` is read by id.
    assert_eq!(
        set.bindings,
        vec![MatchSetBinding {
            variable: "e".into(),
            column: "\0set.e".into(),
            entity: Some(GraphEntityKind::Node),
        }]
    );
    assert!(matches!(
        set.assignments[0].value,
        MatchSetValue::Expression(_)
    ));
    // A fixed form keeps its storage semantics inside row evaluation.
    assert_eq!(
        set.assignments[1].value,
        MatchSetValue::Local(SetValue::AddInt {
            property: "count".into(),
            amount: 1
        })
    );
    assert_eq!(set.returns.as_ref().unwrap().items[0].name, "score");

    // A string increment or another variable's property is row-evaluated.
    for query in [
        "MATCH (e:E) SET e.name = e.name + $s",
        "MATCH (e:E) SET e.copy = e.name",
        "MATCH (a:E)-[r:R]->(b:E) SET r.w = r.w + a.weight",
        "MATCH (a:E)-[r:R]->(b:E) WHERE a.id = $id OR b.id = $id \
         SET r.space = CASE WHEN a.space <> 'x' THEN a.space ELSE b.space END",
    ] {
        assert!(
            matches!(plan(query).unwrap(), LogicalPlan::MatchSet(_)),
            "{query}"
        );
    }
    // Shapes the single-pattern commands evaluate keep their plans.
    assert!(matches!(
        plan("MATCH (e:E {id: $id}) SET e.name = $s, e.count = e.count + 1").unwrap(),
        LogicalPlan::SetNodeProperties { .. }
    ));
    for (query, message) in [
        (
            "MATCH (e:E) SET x.name = e.name + $s",
            "unknown variable 'x'",
        ),
        (
            "MATCH (e:E) SET e.name = e.name + $s RETURN count(e)",
            "does not support aggregation",
        ),
        (
            "MERGE (e:E {id: $id}) ON MATCH SET e.name = e.name + $s + '!'",
            "general SET expressions require MATCH ... SET",
        ),
    ] {
        let error = plan(query).unwrap_err().to_string();
        assert!(error.contains(message), "{query}: {error}");
    }
}

#[test]
fn read_pipelines_and_return_modifiers_feed_row_evaluated_set() {
    let parameters = BTreeMap::from([("id".to_string(), Value::String("a".into()))]);
    let plan = |query: &str| plan_pipeline_query(query, &parameters);
    for query in [
        "MATCH (n:N) WITH n, n.a + 1 AS x SET n.y = x",
        "MATCH (t:T {id: $id}) WITH t MATCH (m:M) WHERE m.t = t.id SET m.s = 'x' RETURN m.id",
        "OPTIONAL MATCH (n:N) SET n.id = 1",
        "MATCH (n:N) WITH n SET n.id = 1",
        "UNWIND [1, 2] AS v MATCH (n:N {id: v}) SET n.seen = true",
    ] {
        assert!(
            matches!(plan(query).unwrap(), LogicalPlan::MatchSet(_)),
            "{query}"
        );
    }
    let LogicalPlan::MatchSet(set) = plan(
        "MATCH (n:N) SET n.v = 1 RETURN n.id AS id, n ORDER BY id DESC, n.rank SKIP 1 LIMIT 2",
    )
    .unwrap() else {
        panic!("RETURN modifiers need row evaluation");
    };
    let returns = set.returns.unwrap();
    assert_eq!((returns.offset, returns.limit), (1, Some(2)));
    // A returned alias is read as a column; a returned entity keeps its
    // variable, so its property is read from the updated row.
    assert_eq!(
        returns.order_by,
        vec![
            SortItem {
                key: SortKey::Column("id".into()),
                direction: SortDirection::Desc,
            },
            SortItem {
                key: SortKey::Property {
                    variable: "n".into(),
                    property: "rank".into(),
                },
                direction: SortDirection::Asc,
            },
        ]
    );
    // An unmodified RETURN keeps the single-pattern command.
    assert!(matches!(
        plan("MATCH (n:N {id: $id}) SET n.v = 1 RETURN n.id").unwrap(),
        LogicalPlan::SetNodePropertiesReturn { .. }
    ));
    for (query, message) in [
        (
            "MATCH (n:N) SET n.v = 1 RETURN DISTINCT n.id ORDER BY n.rank",
            "must name returned columns",
        ),
        (
            "MATCH (n:N) WITH n SET n.v = 1 CREATE (:M)",
            "unsupported following clauses",
        ),
        ("MATCH (n:N) WITH n SET x.v = 1", "unknown variable 'x'"),
    ] {
        let error = plan(query).unwrap_err().to_string();
        assert!(error.contains(message), "{query}: {error}");
    }
}

#[test]
fn create_return_binds_created_variables_to_summary_columns() {
    let bindings = |query: &str| {
        let plan = plan_pipeline_query(query, &BTreeMap::new()).unwrap();
        let LogicalPlan::MutationReturn { mutation, returns } = plan else {
            panic!("{query}: expected a mutation RETURN, got {plan:?}");
        };
        (
            *mutation,
            returns
                .bindings
                .into_iter()
                .map(|binding| (binding.variable, binding.entity, binding.column))
                .collect::<Vec<_>>(),
            returns.mode,
        )
    };
    let (mutation, variables, mode) = bindings("CREATE (o:Item {id: 1}) RETURN o.id, o");
    assert!(matches!(mutation, LogicalPlan::CreateNode { .. }));
    assert_eq!(
        variables,
        vec![("o".into(), MutationReturnEntity::Node, "node_id".into())]
    );
    let SetNodePropertiesReturnMode::Project(items) = mode else {
        panic!("expected projections");
    };
    assert_eq!(
        items
            .iter()
            .map(|item| item.name.as_str())
            .collect::<Vec<_>>(),
        ["o.id", "o"]
    );
    let (mutation, variables, _) = bindings(
        "MATCH (a:Memory {id: 1}), (b:Label {id: 2}) CREATE (a)-[r:HAS_LABEL]->(b) RETURN r",
    );
    assert!(matches!(
        mutation,
        LogicalPlan::CreateMatchedRelationship { .. }
    ));
    assert_eq!(
        variables,
        vec![
            (
                "a".into(),
                MutationReturnEntity::Node,
                "source_node_id".into()
            ),
            (
                "r".into(),
                MutationReturnEntity::Relationship,
                "rel_id".into()
            ),
            (
                "b".into(),
                MutationReturnEntity::Node,
                "target_node_id".into()
            ),
        ]
    );
    let (mutation, variables, mode) =
        bindings("CREATE (:Item)-[:LINK]->(b:Item) RETURN count(*) AS total");
    assert!(matches!(mutation, LogicalPlan::CreateRelationship { .. }));
    assert_eq!(
        variables,
        vec![(
            "b".into(),
            MutationReturnEntity::Node,
            "target_node_id".into()
        )]
    );
    assert_eq!(
        mode,
        SetNodePropertiesReturnMode::Count {
            name: "total".into()
        }
    );
    for query in [
        "CREATE (o:Item) RETURN x",
        "CREATE (o:Item) RETURN o ORDER BY o.id",
        "CREATE (o:Item) RETURN o, count(*)",
        "CREATE (o:Item) WITH o RETURN o",
    ] {
        assert!(
            plan_pipeline_query(query, &BTreeMap::new()).is_err(),
            "{query}"
        );
    }
    // CREATE followed by SET is now supported (#2151).
    assert!(plan_pipeline_query("CREATE (o:Item) SET o.id = 1 RETURN o", &BTreeMap::new()).is_ok());
}

#[test]
fn delete_return_binds_deleted_entities_from_the_pre_statement_state() {
    let plan = |query: &str| plan_pipeline_query(query, &BTreeMap::new());
    let LogicalPlan::MutationReturn { mutation, returns } =
        plan("MATCH (e:Entity {id: 1}) WHERE NOT (e)-[:R]-() DETACH DELETE e RETURN count(*)")
            .unwrap()
    else {
        panic!("expected a mutation RETURN");
    };
    assert!(matches!(
        *mutation,
        LogicalPlan::DeleteNode { detach: true, .. }
    ));
    assert_eq!(returns.state, MutationReturnState::Deleted);
    assert_eq!(
        returns.mode,
        SetNodePropertiesReturnMode::Count {
            name: "count(*)".into()
        }
    );
    assert_eq!(
        returns
            .bindings
            .iter()
            .map(|binding| (
                binding.variable.as_str(),
                binding.entity,
                binding.column.as_str()
            ))
            .collect::<Vec<_>>(),
        [("e", MutationReturnEntity::Node, "node_id")]
    );
    let LogicalPlan::MutationReturn { mutation, returns } =
        plan("MATCH (a:A)-[r:R]->(b:B) DELETE r RETURN a.id, r, b.id").unwrap()
    else {
        panic!("expected a mutation RETURN");
    };
    assert!(matches!(*mutation, LogicalPlan::DeleteRelationship { .. }));
    assert_eq!(
        returns
            .bindings
            .iter()
            .map(|binding| (binding.variable.as_str(), binding.entity))
            .collect::<Vec<_>>(),
        [
            ("a", MutationReturnEntity::RelationshipSource),
            ("r", MutationReturnEntity::Relationship),
            ("b", MutationReturnEntity::RelationshipTarget),
        ]
    );
    for query in [
        "MATCH (e:Entity) DELETE e RETURN e ORDER BY e.id",
        "MATCH (e:Entity) DELETE e RETURN DISTINCT e.id",
        "MATCH (e:Entity) DELETE e RETURN x",
        "MATCH (e:Entity) DELETE e SET e.id = 1",
        "MATCH (t:Thread)-[:CONTAINS]->(m:Message) DETACH DELETE m RETURN count(*)",
    ] {
        assert!(plan(query).is_err(), "{query}");
    }
}

#[test]
fn merge_return_and_relationship_on_match_bind_to_the_merge_command() {
    let plan = |query: &str| plan_pipeline_query(query, &BTreeMap::new());
    let LogicalPlan::MutationReturn { mutation, returns } =
        plan("MERGE (l:Label {id: 1}) ON CREATE SET l.n = 'c' ON MATCH SET l.n = 'm' SET l.t = 2 RETURN l.n").unwrap()
    else {
        panic!("expected a mutation RETURN");
    };
    let LogicalPlan::MergeNode {
        on_match_assignments,
        post_merge_assignments,
        ..
    } = *mutation
    else {
        panic!("expected a node MERGE");
    };
    assert_eq!(on_match_assignments.len(), 1);
    assert_eq!(post_merge_assignments.len(), 1);
    assert_eq!(returns.state, MutationReturnState::Written);
    assert_eq!(returns.bindings[0].column, "node_id");

    let LogicalPlan::MutationReturn { mutation, returns } = plan(
        "MATCH (a:A {id: 1}), (b:B {id: 2}) MERGE (a)-[r:R {k: 1}]->(b) ON CREATE SET r.c = 1 ON MATCH SET r.c = r.c + 1 RETURN r.c SKIP 1 LIMIT 2",
    )
    .unwrap()
    else {
        panic!("expected a mutation RETURN");
    };
    let LogicalPlan::MergeMatchedRelationship {
        on_create_properties,
        on_match_assignments,
        ..
    } = *mutation
    else {
        panic!("expected a matched relationship MERGE");
    };
    assert_eq!(on_create_properties.len(), 1);
    assert_eq!(
        on_match_assignments,
        vec![SetAssignment {
            property: "c".into(),
            value: SetValue::AddInt {
                property: "c".into(),
                amount: 1
            },
        }]
    );
    assert_eq!((returns.offset, returns.limit), (1, Some(2)));
    assert_eq!(
        returns
            .bindings
            .iter()
            .map(|binding| binding.column.as_str())
            .collect::<Vec<_>>(),
        ["source_node_id", "rel_id", "target_node_id"]
    );
    // Without RETURN, ON MATCH SET reaches the same command.
    let LogicalPlan::MergeMatchedRelationship {
        on_match_assignments,
        ..
    } = plan("MATCH (a:A), (b:B) MERGE (a)-[r:R]->(b) ON MATCH SET r.seen = true").unwrap()
    else {
        panic!("expected a matched relationship MERGE");
    };
    assert_eq!(on_match_assignments.len(), 1);
    for query in [
        "MATCH (a:A), (b:B) MERGE (a)-[:R]->(b) ON MATCH SET a.seen = true",
        "MATCH (a:A), (b:B) MERGE (a)-[r:R]->(b) ON MATCH SET a.seen = true",
        "MATCH (a:A), (b:B) MERGE (a)-[r:R]->(b) ON MATCH SET r.w = r.w + 1.5",
        "MATCH (a:A), (b:B) MERGE (a)-[a:R]->(b) RETURN a",
        "MERGE (a:A {id: 1})-[r:R]->(b:B {id: 2}) ON MATCH SET r.seen = true",
        "MATCH (a:A)-[o:OLD]->(b:B) MERGE (a)-[r:NEW]->(b) ON MATCH SET r.seen = true",
        "MATCH (a:A), (b:B) MERGE (a)-[r:R]->(b) SET r.w = 1",
        "MERGE (n:A {id: 1}) RETURN n ORDER BY n.id",
        "UNWIND [1] AS x MATCH (a:A), (b:B {id: x}) MERGE (a)-[r:R]->(b) ON MATCH SET r.w = 1 RETURN b",
    ] {
        assert!(plan(query).is_err(), "{query}");
    }
}

#[test]
fn relationship_writes_the_endpoint_commands_decline_bind_over_read_rows() {
    let parameters = BTreeMap::from([
        ("ids".to_string(), Value::List(vec![Value::Int(1)])),
        ("id".to_string(), Value::Int(1)),
    ]);
    let plan = |query: &str| plan_pipeline_query(query, &parameters);
    for (query, merge) in [
        (
            "MATCH (s:S {id: $id}), (m:M) WHERE m.id IN $ids MERGE (s)-[r:R]->(m) ON CREATE SET r.w = 1.0",
            true,
        ),
        (
            "MATCH (s:S {id: $id}) UNWIND $ids AS x MATCH (m:M {id: x}) CREATE (s)-[:R {k: x}]->(m) RETURN m.id",
            false,
        ),
        (
            "MATCH (t:T {id: $id}), (m:M {id: $id}) WHERE NOT EXISTS { MATCH (t)-[:R]->(m) } CREATE (t)-[:R]->(m)",
            false,
        ),
        ("MATCH (a:M {id: $id}) CREATE (a)-[:R]->(a)", false),
        ("MATCH (a:M {id: $id}), (b:M) CREATE (a)<-[:R]-(b)", false),
    ] {
        let LogicalPlan::MatchSet(set) = plan(query).unwrap() else {
            panic!("expected row evaluation: {query}");
        };
        let relationship = set.relationship.as_ref().unwrap();
        assert_eq!(relationship.merge, merge, "{query}");
        assert!(set.assignments.is_empty());
        if query.contains("<-[:R]-") {
            assert_eq!((relationship.source.as_str(), relationship.target.as_str()), ("b", "a"));
        }
    }
    // The two-endpoint commands keep the shapes they plan.
    assert!(matches!(
        plan("MATCH (a:M {id: $id}), (b:M {id: 2}) CREATE (a)-[:R]->(b)").unwrap(),
        LogicalPlan::CreateMatchedRelationship { .. }
    ));
    for query in [
        "MATCH (a:M) WHERE a.id IN $ids CREATE (a)-[:R]->(:M {id: 3})",
        "MATCH (a:M) WHERE a.id IN $ids MERGE (a)-[r:R]->(a) ON MATCH SET r.n = 1",
        "MATCH (a:M) WHERE a.id IN $ids CREATE (a)-[r:R]->(a) RETURN r",
        "MATCH (a:M) WHERE a.id IN $ids CREATE (a)-[:R]-(a)",
    ] {
        assert!(plan(query).is_err(), "{query}");
    }
}

#[test]
fn relationship_set_filters_storage_cannot_evaluate_bind_over_rows() {
    let parameters = BTreeMap::from([
        ("old".to_string(), Value::Null),
        ("id".to_string(), Value::String("a".into())),
    ]);
    let plan = |query: &str| plan_pipeline_query(query, &parameters).unwrap();
    for query in [
        "MATCH (:E {id: $id})-[r:R]->(:E {id: 'b'}) WHERE r.s = $old OR (r.s IS NULL AND $old IS NULL) SET r.s = 'd'",
        "MATCH (a:E {id: $id})-[r:R]->(b:E) WHERE r.s = 'x' AND ((r.t IS NULL AND $old IS NULL) OR r.t = $old) SET r.s = 'd', r.n = 1",
        // Only single-node SET commands return rows.
        "MATCH (a:E {id: $id})-[r:R]->(b:E) SET r.s = 'd' RETURN r.s",
    ] {
        assert!(matches!(plan(query), LogicalPlan::MatchSet(_)), "{query}");
    }
    assert!(matches!(
        plan("MATCH (:E {id: $id})-[r:R]->(:E {id: 'b'}) WHERE r.s = 'x' OR r.s IS NULL SET r.s = 'd'"),
        LogicalPlan::SetRelationshipProperty { .. }
    ));
}

/// The residual filter above a node product and each product leaf's own
/// filter, keyed by the leaf's node variable.
fn node_product_filters(
    plan: &LogicalPlan,
) -> (Option<Predicate>, BTreeMap<String, Option<Predicate>>) {
    fn leaves(plan: &LogicalPlan, out: &mut BTreeMap<String, Option<Predicate>>) {
        match plan {
            LogicalPlan::NodeCartesianProduct { left, right } => {
                leaves(left, out);
                leaves(right, out);
            }
            LogicalPlan::NodeScan { variable, .. } => {
                out.insert(variable.clone(), None);
            }
            LogicalPlan::Filter { predicate, input } => {
                let LogicalPlan::NodeScan { variable, .. } = input.as_ref() else {
                    panic!("product leaf is not a filtered scan: {plan:?}");
                };
                out.insert(variable.clone(), Some(predicate.clone()));
            }
            plan => panic!("unexpected product leaf: {plan:?}"),
        }
    }
    let mut plan = plan;
    loop {
        match plan {
            LogicalPlan::Project { input, .. }
            | LogicalPlan::Sort { input, .. }
            | LogicalPlan::Limit { input, .. }
            | LogicalPlan::Distinct { input } => plan = input,
            LogicalPlan::Filter { predicate, input }
                if matches!(input.as_ref(), LogicalPlan::NodeCartesianProduct { .. }) =>
            {
                let mut out = BTreeMap::new();
                leaves(input, &mut out);
                return (Some(predicate.clone()), out);
            }
            LogicalPlan::NodeCartesianProduct { .. } => {
                let mut out = BTreeMap::new();
                leaves(plan, &mut out);
                return (None, out);
            }
            plan => panic!("no node product in {plan:?}"),
        }
    }
}

fn filter_variables(predicate: &Option<Predicate>) -> BTreeSet<String> {
    predicate
        .as_ref()
        .map(predicate_variables)
        .unwrap_or_default()
}

#[test]
fn node_product_applies_single_node_conjuncts_on_each_scan() {
    let plan = |query: &str| {
        let parameters = BTreeMap::from([("limit".to_string(), Value::Int(3))]);
        node_product_filters(&plan_normalized_pipeline_query(query, &parameters).unwrap())
    };
    let sides = |names: &[&str]| -> BTreeMap<String, BTreeSet<String>> {
        names
            .iter()
            .map(|name| (name.to_string(), BTreeSet::from([name.to_string()])))
            .collect()
    };
    let leaf_variables = |leaves: &BTreeMap<String, Option<Predicate>>| {
        leaves
            .iter()
            .map(|(name, predicate)| (name.clone(), filter_variables(predicate)))
            .collect::<BTreeMap<_, _>>()
    };

    // #2125: both bounds filter their own scan; nothing remains above.
    let (residual, leaves) =
        plan("MATCH (a:L), (b:L) WHERE a.id < 32 AND b.id < 32 RETURN a.id, b.id");
    assert_eq!(residual, None);
    assert_eq!(leaf_variables(&leaves), sides(&["a", "b"]));

    // Cross-side equality stays above the product for hash-join lowering.
    let (residual, leaves) =
        plan("MATCH (a:L), (b:L) WHERE a.id < 3 AND b.id < 3 AND a.x = b.x RETURN a.id, b.id");
    assert_eq!(
        filter_variables(&residual),
        BTreeSet::from(["a".to_string(), "b".to_string()])
    );
    assert!(!matches!(residual, Some(Predicate::And(_))), "{residual:?}");
    assert_eq!(leaf_variables(&leaves), sides(&["a", "b"]));

    // Inline property maps and WHERE conjuncts share the leaf filter;
    // nested ANDs, NOT, IS NULL and parameters move too.
    let (residual, leaves) = plan(
        "MATCH (a:L {kind: 'x'}), (b:L) WHERE (a.id < $limit AND NOT b.id = 1) AND b.name IS NULL RETURN a.id, b.id",
    );
    assert_eq!(residual, None);
    assert!(matches!(&leaves["a"], Some(Predicate::And(c)) if c.len() == 2));
    assert!(matches!(&leaves["b"], Some(Predicate::And(c)) if c.len() == 2));

    // Single-node relationship existence moves with the node.
    let (residual, leaves) =
        plan("MATCH (a:L), (b:L) WHERE (a)-[:R]->() AND b.id < 3 RETURN a.id, b.id");
    assert_eq!(residual, None);
    assert!(matches!(
        &leaves["a"],
        Some(Predicate::RelationshipExists { variable, .. }) if variable == "a"
    ));

    // A disjunction across sides cannot be split.
    let (residual, leaves) =
        plan("MATCH (a:L), (b:L) WHERE a.id < 3 OR b.id < 3 RETURN a.id, b.id");
    assert!(matches!(residual, Some(Predicate::Or(_))));
    assert!(leaves.values().all(Option::is_none), "{leaves:?}");

    // Three inputs: each conjunct lands on its own scan; the cross conjunct
    // stays above.
    let (residual, leaves) = plan(
        "MATCH (a:L), (b:L), (c:L) WHERE a.id < 2 AND b.id < 2 AND c.id < 2 AND a.x = c.x RETURN a.id, b.id, c.id",
    );
    assert_eq!(
        filter_variables(&residual),
        BTreeSet::from(["a".to_string(), "c".to_string()])
    );
    assert_eq!(leaf_variables(&leaves), sides(&["a", "b", "c"]));

    // A conjunct over a variable bound by an earlier MATCH stays above.
    let (residual, leaves) =
        plan("MATCH (a:L) MATCH (b:L) WHERE a.id < 3 AND b.id < 3 RETURN a.id, b.id");
    assert_eq!(
        filter_variables(&residual),
        BTreeSet::from(["a".to_string()])
    );
    assert_eq!(
        leaf_variables(&leaves)["b"],
        BTreeSet::from(["b".to_string()])
    );
}

#[test]
fn node_product_keeps_whole_predicate_above_when_a_conjunct_can_fail() {
    // Pushing `b.id < 3` below would drop rows before `a.id + 1 > 2` could
    // raise an error on them, and a pushed conjunct runs even when the other
    // side is empty, so a fallible conjunct anywhere keeps the original plan.
    for query in [
        "MATCH (a:L), (b:L) WHERE a.id + 1 > 2 AND b.id < 3 RETURN a.id, b.id",
        "MATCH (a:L), (b:L) WHERE b.id < 3 AND toInteger(a.name) > 2 RETURN a.id, b.id",
        "MATCH (a:L), (b:L) WHERE a.id < 3 AND a.x < b.x RETURN a.id, b.id",
    ] {
        let (residual, leaves) =
            node_product_filters(&plan_normalized_pipeline_query(query, &BTreeMap::new()).unwrap());
        assert!(matches!(residual, Some(Predicate::And(_))), "{query}");
        assert!(leaves.values().all(Option::is_none), "{query}");
    }
}

#[test]
fn create_node_lists_bind_every_node_and_return_variable() {
    let parameters = BTreeMap::from([("id".into(), Value::Int(7))]);
    let statement =
        hawdb_cypher::parse("CREATE (a:A {id: $id}), (:B), (c:C {id: 9}) RETURN a.id, c.id")
            .unwrap();
    let plan = crate::plan_with_params(&statement, &parameters).unwrap();
    let LogicalPlan::MutationReturn { mutation, returns } = plan else {
        panic!("expected RETURN")
    };
    let LogicalPlan::CreateNodes { nodes } = *mutation else {
        panic!("expected node batch")
    };
    assert_eq!(
        nodes
            .iter()
            .map(|node| node.label.as_str())
            .collect::<Vec<_>>(),
        ["A", "B", "C"]
    );
    assert_eq!(nodes[0].properties["id"], Value::Int(7));
    assert_eq!(
        returns
            .bindings
            .iter()
            .map(|binding| (binding.variable.as_str(), binding.column.as_str()))
            .collect::<Vec<_>>(),
        [("a", "node_0_id"), ("c", "node_2_id")]
    );
    for query in [
        "CREATE (a:A), (a:B)",
        "CREATE (:A), (b)",
        "CREATE (:A), (:B:C)",
        "CREATE (:A), (b:B {id: $missing})",
        "CREATE p = (:A), (:B)",
        "CREATE (:A), (:B)-[:R]->(:C)",
        "MATCH (m:M) CREATE (:A), (:B)",
        "CREATE (a:A), (:B) RETURN unknown.id",
    ] {
        assert!(
            plan_pipeline_query(query, &BTreeMap::new()).is_err(),
            "{query}"
        );
    }
}

#[test]
fn inline_relationship_where_bounds_scoping_and_rejections() {
    let params = BTreeMap::from([("t".into(), Value::Int(5))]);
    // Finite bounds <= 256 plan; plain anonymous unbounded `*` still plans (#1489).
    plan_pipeline_query(
        "MATCH (a:N)-[r:RELATES_TO|EVOLVES*1..256 WHERE r.rel_start <= $t AND (r.rel_end IS NULL OR r.rel_end > $t)]->(b:N) RETURN b.id",
        &params,
    )
    .unwrap();
    plan_pipeline_query("MATCH (a:N)-[:T*]->(b:N) RETURN b.id", &BTreeMap::new()).unwrap();

    // Unbounded or > 256 with var / props / inline WHERE are rejected.
    for query in [
        "MATCH (a:N)-[r:T*]->(b:N) RETURN b.id",
        "MATCH (a:N)-[:T* {active: true}]->(b:N) RETURN b.id",
        "MATCH (a:N)-[:T* WHERE true]->(b:N) RETURN b.id",
        "MATCH (a:N)-[r:T*1..257 WHERE r.w > 0]->(b:N) RETURN b.id",
        "MATCH (a:N)-[r:T*1..257]->(b:N) RETURN b.id",
    ] {
        let err = plan_pipeline_query(query, &params).unwrap_err();
        assert!(matches!(err, HawDBError::Semantic(_)), "{query}: {err}");
    }

    // Shadowing/rebinding `r` is rejected.
    for query in [
        "WITH 1 AS r MATCH (a:N)-[r:T*1..2]->(b:N) RETURN b.id",
        "MATCH (a:N)-[r:T]->(b:N)-[r:T*1..2]->(c:N) RETURN c.id",
        "MATCH (a:N)-[r:T*1..2]->(r:N) RETURN r.id",
    ] {
        let err = plan_pipeline_query(query, &params).unwrap_err();
        assert!(matches!(err, HawDBError::Semantic(_)), "{query}: {err}");
    }

    // `r.prop` and `startNode(r)` outside bracket on a RelationshipList are rejected.
    for query in [
        "MATCH (a:N)-[r:T*1..2]->(b:N) RETURN r.w",
        "MATCH (a:N)-[r:T*1..2]->(b:N) RETURN startNode(r) AS s",
        "MATCH (a:N)-[r:T*1..2]->(b:N) RETURN endNode(r) AS e",
        "MATCH (a:N)-[r:T*1..2]->(b:N) WHERE r.w > 0 RETURN b.id",
        "MATCH (a:N)-[r:T*1..2]->(b:N) WHERE startNode(r).id = 1 RETURN b.id",
        "MATCH (a:N)-[r:T*1..2]->(b:N) RETURN b.id ORDER BY r.w",
        "MATCH (a:N)-[r:T*1..2]->(b:N) WITH r RETURN r.w",
        "MATCH (a:N)-[r:T*1..2]->(b:N) WITH r RETURN startNode(r) AS s",
    ] {
        let err = plan_pipeline_query(query, &params).unwrap_err();
        assert!(matches!(err, HawDBError::Semantic(_)), "{query}: {err}");
    }

    // Inline WHERE rejected in shortestPath, ALL SHORTEST, mutations, and pattern comprehensions.
    for query in [
        "MATCH (a:N {id: 1}), (b:N {id: 2}) MATCH p = shortestPath((a)-[r:T*1..2 WHERE r.w > 0]->(b)) RETURN p",
        "MATCH p = (a:N)-[:T* ALL SHORTEST 1..2 WHERE true]->(b:N) WHERE id(a) = 1 AND id(b) = 2 RETURN length(p) AS hops",
        "MATCH (a:N)-[r:T*1..2 WHERE r.w > 0]->(b:N) SET b.flag = true",
        "MATCH (a:N) RETURN [(a)-[r:T*1..2 WHERE r.w > 0]->(b) | b] AS x",
    ] {
        let err = plan_pipeline_query(query, &params).unwrap_err();
        assert!(matches!(err, HawDBError::Semantic(_)), "{query}: {err}");
    }

    // Normalized plan keeps inline WHERE inside GraphMatch.
    let dead = plan_normalized_pipeline_query(
        "MATCH (a:N)-[r:T*1..3 WHERE r.x > 0]->(b:N) RETURN b.id",
        &params,
    )
    .unwrap();
    let rendered = format!("{dead:?}");
    assert!(rendered.contains("GraphMatch"), "{rendered}");
    assert!(rendered.contains("hop_predicate"), "{rendered}");

    // Specialized optional-count and thread-repair fast paths must not drop inline WHERE.
    let opt_count = plan_pipeline_query(
        "MATCH (e:Entity) OPTIONAL MATCH (e)-[r:REL WHERE r.active = true]->() RETURN e.id, COUNT(r) AS c",
        &params,
    )
    .unwrap();
    let opt_count_rendered = format!("{opt_count:?}");
    assert!(
        !opt_count_rendered.contains("OptionalRelationshipCountSum")
            && !opt_count_rendered.contains("OptionalDegree")
            && opt_count_rendered.contains("hop_predicate"),
        "{opt_count_rendered}"
    );
    let thread_repair = plan_pipeline_query(
        "MATCH (s:Source) OPTIONAL MATCH (s)-[r:MENTIONS WHERE r.active = true]->(m:Memory) WITH s, COUNT(m) AS memory_count RETURN s.id, memory_count",
        &params,
    )
    .unwrap();
    let thread_repair_rendered = format!("{thread_repair:?}");
    assert!(
        !thread_repair_rendered.contains("ThreadRepairStats")
            && thread_repair_rendered.contains("hop_predicate"),
        "{thread_repair_rendered}"
    );
}

#[test]
fn list_quantifiers_and_opt_in_bounded_paths() {
    let params = BTreeMap::from([("t".into(), Value::Int(5))]);

    // Referenced bounded path binds path_variable and introduces `p`.
    for query in [
        "MATCH p = (a:N)-[:T*1..3]->(b:N) RETURN b.id, length(p) AS len",
        "MATCH p = (a:N)-[:T*1..3]->(b:N) WHERE all(r IN relationships(p) WHERE r.rel_start <= $t) RETURN b.id",
    ] {
        let plan = plan_pipeline_query(query, &params).unwrap();
        let rendered = format!("{plan:?}");
        assert!(rendered.contains("path_variable: \"p\""), "{query}: {rendered}");
    }

    // Unreferenced bounded path stays unmaterialized (preserves probe-0024 lowering).
    let unref =
        plan_pipeline_query("MATCH p = (a:N)-[:T*1..3]->(b:N) RETURN b.id", &params).unwrap();
    let unref_rendered = format!("{unref:?}");
    assert!(
        !unref_rendered.contains("path_variable"),
        "{unref_rendered}"
    );

    // Non-shadowing rejections: outer variables, columns, enclosing quantifiers/comprehensions.
    for query in [
        "UNWIND [1] AS x RETURN all(x IN [1, 2] WHERE x > 0) AS ok",
        "MATCH (x:N) RETURN any(x IN [1, 2] WHERE x > 0) AS ok",
        "MATCH (a:N)-[r:T]->(b:N) RETURN none(r IN [1, 2] WHERE r > 0) AS ok",
        "UNWIND [1] AS _ RETURN all(x IN [[1, 2]] WHERE any(x IN x WHERE x > 0)) AS ok",
        "UNWIND [1] AS _ RETURN [x IN [1, 2] | single(x IN [1, 2] WHERE x > 0)] AS ok",
        "MATCH (r:N), p = (a:N)-[:T*1..2]->(b:N) WHERE all(r IN relationships(p) WHERE r.w > 0) RETURN b.id",
    ] {
        let err = plan_pipeline_query(query, &params).unwrap_err();
        assert!(matches!(err, HawDBError::Semantic(_)), "{query}: {err}");
    }
}

#[test]
fn bind_projection_preserves_imports_slots_duplicate_names_and_errors() {
    let params = BTreeMap::new();

    // 1. Multi-clause WITH + OPTIONAL MATCH + aggregation + ORDER BY + composed return.
    let plan = plan_pipeline_query(
        "MATCH (a:Person) WHERE a.active = true WITH a, a.name AS nm OPTIONAL MATCH (a)-[r:LIKES]->(p:Post) WHERE p.score > 5 RETURN nm, count(p) AS posts, count(p) + 1 AS posts_plus, collect(p.title) AS titles ORDER BY posts DESC",
        &params,
    )
    .unwrap();
    let rendered = format!("{plan:?}");
    assert!(rendered.contains("posts_plus"), "{rendered}");
    assert!(rendered.contains("titles"), "{rendered}");
    assert!(rendered.contains("Sort"), "{rendered}");

    // 2. Duplicate projected names disable slot folding via `names_eq` returning false.
    let dup =
        plan_pipeline_query("MATCH (a:Person) WITH DISTINCT a, a AS a RETURN a", &params).unwrap();
    let dup_rendered = format!("{dup:?}");
    assert!(dup_rendered.contains("Distinct {"), "{dup_rendered}");
    assert!(!dup_rendered.contains("DistinctSlots"), "{dup_rendered}");

    // 3. `imports::for_returns` still rewrites metadata properties on imported graph columns.
    let meta = plan_pipeline_query(
        "UNWIND [] AS n MATCH (n) WITH n RETURN n._id AS id",
        &params,
    )
    .unwrap();
    let meta_rendered = format!("{meta:?}");
    assert!(meta_rendered.contains("Property"), "{meta_rendered}");

    // 4. `try_for_each_expression` preserves relationship-list rejection on every return shape.
    let err = plan_pipeline_query(
        "MATCH (a:N)-[rs:T*1..2]->(b:N) RETURN rs.weight AS w",
        &params,
    )
    .unwrap_err();
    assert!(
        err.to_string().contains("relationship list 'rs'"),
        "unexpected error: {err}"
    );
}
