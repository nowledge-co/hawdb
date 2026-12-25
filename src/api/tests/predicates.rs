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
use crate::HawDBError;

#[test]
fn case_expression_in_parameter_list_uses_row_values_and_three_valued_logic() {
    let mut db = Database::new();
    for query in [
        "CREATE (:Entity {id: 'legacy'})",
        "CREATE (:Entity {id: 'blank', space_id: ''})",
        "CREATE (:Entity {id: 'team', space_id: 'team'})",
        "CREATE (:Entity {id: 'other', space_id: 'other'})",
    ] {
        db.query(query).unwrap();
    }

    let query = "MATCH (e:Entity) WHERE (CASE WHEN e.space_id IS NULL OR e.space_id = '' THEN $default_space ELSE e.space_id END) IN $space_ids RETURN e.id AS id ORDER BY id";
    for (spaces, expected) in [
        (
            vec![Value::String("default".into())],
            vec!["blank", "legacy"],
        ),
        (vec![Value::String("team".into())], vec!["team"]),
        (
            vec![Value::String("team".into()), Value::Null],
            vec!["team"],
        ),
        (vec![], vec![]),
    ] {
        let params = BTreeMap::from([
            ("default_space".into(), Value::String("default".into())),
            ("space_ids".into(), Value::List(spaces)),
        ]);
        let result = db.query_with_params(query, &params).unwrap();
        let ids = result
            .rows
            .iter()
            .map(|row| match row.get("id").unwrap() {
                Value::String(id) => id.as_str(),
                value => panic!("unexpected id: {value:?}"),
            })
            .collect::<Vec<_>>();
        assert_eq!(ids, expected);
    }

    let nullable_params = BTreeMap::from([
        ("default_space".into(), Value::String("default".into())),
        (
            "space_ids".into(),
            Value::List(vec![Value::String("team".into()), Value::Null]),
        ),
    ]);
    let negated = "MATCH (e:Entity) WHERE NOT ((CASE WHEN e.space_id IS NULL OR e.space_id = '' THEN $default_space ELSE e.space_id END) IN $space_ids) RETURN e.id AS id";
    assert!(db
        .query_with_params(negated, &nullable_params)
        .unwrap()
        .rows
        .is_empty());

    let params = BTreeMap::from([
        ("default_space".into(), Value::String("default".into())),
        ("space_ids".into(), Value::String("team".into())),
    ]);
    assert!(matches!(
        db.query_with_params(query, &params),
        Err(HawDBError::Semantic(message)) if message.contains("IN predicate requires a list value")
    ));
}

#[test]
fn filters_with_null_predicates() {
    let mut db = Database::new();
    db.query("CREATE (:Memory {id: 1, title: 'Missing deleted'})")
        .unwrap();
    db.query("CREATE (:Memory {id: 2, title: 'Explicit null', deleted_at: null})")
        .unwrap();
    db.query("CREATE (:Memory {id: 3, title: 'Deleted', deleted_at: 'now'})")
        .unwrap();

    let output = db
        .query(
            "MATCH (m:Memory) WHERE m.deleted_at IS NULL RETURN m.title AS title ORDER BY title ASC",
        )
        .unwrap();
    assert_eq!(output.rows.len(), 2);
    assert_eq!(
        output.rows[0].get("title"),
        Some(&Value::String("Explicit null".to_string()))
    );
    assert_eq!(
        output.rows[1].get("title"),
        Some(&Value::String("Missing deleted".to_string()))
    );

    let output = db
        .query("MATCH (m:Memory) WHERE m.deleted_at IS NOT NULL RETURN m.title AS title")
        .unwrap();
    assert_eq!(output.rows.len(), 1);
    assert_eq!(
        output.rows[0].get("title"),
        Some(&Value::String("Deleted".to_string()))
    );
}

#[test]
fn nullable_predicates_preserve_three_valued_logic() {
    let mut db = Database::new();
    db.query("CREATE (:Memory {id: 1, optional_note: 'present'})")
        .unwrap();
    db.query("CREATE (:Memory {id: 2, optional_note: 'other'})")
        .unwrap();
    db.query("CREATE (:Memory {id: 3, optional_note: null})")
        .unwrap();
    db.query("CREATE (:Memory {id: 4})").unwrap();

    let matching = db
        .query("MATCH (m:Memory) WHERE m.optional_note = 'present' RETURN m.id AS id")
        .unwrap();
    let negated = db
        .query("MATCH (m:Memory) WHERE NOT (m.optional_note = 'present') RETURN m.id AS id")
        .unwrap();
    let nulls = db
        .query("MATCH (m:Memory) WHERE m.optional_note IS NULL RETURN m.id AS id")
        .unwrap();

    assert_eq!(matching.rows.len(), 1);
    assert_eq!(negated.rows.len(), 1);
    assert_eq!(nulls.rows.len(), 2);
    assert_eq!(matching.rows[0].get("id"), Some(&Value::Int(1)));
    assert_eq!(negated.rows[0].get("id"), Some(&Value::Int(2)));
}

#[test]
fn filters_with_literal_and_parameterized_in_predicates() {
    let mut db = Database::new();
    db.query("CREATE (:Memory {id: 1, title: 'One'})").unwrap();
    db.query("CREATE (:Memory {id: 2, title: 'Two'})").unwrap();
    db.query("CREATE (:Memory {id: 3, title: 'Three'})")
        .unwrap();

    let output = db
        .query("MATCH (m:Memory) WHERE m.id IN [1, 3] RETURN m.title AS title ORDER BY title ASC")
        .unwrap();
    assert_eq!(output.rows.len(), 2);
    assert_eq!(
        output.rows[0].get("title"),
        Some(&Value::String("One".to_string()))
    );
    assert_eq!(
        output.rows[1].get("title"),
        Some(&Value::String("Three".to_string()))
    );

    let output = db
        .query_with_params(
            "MATCH (m:Memory) WHERE m.id IN $ids RETURN m.title AS title ORDER BY m.id DESC",
            &BTreeMap::from([(
                "ids".to_string(),
                Value::List(vec![Value::Int(1), Value::Int(2)]),
            )]),
        )
        .unwrap();
    assert_eq!(output.rows.len(), 2);
    assert_eq!(
        output.rows[0].get("title"),
        Some(&Value::String("Two".to_string()))
    );
    assert_eq!(
        output.rows[1].get("title"),
        Some(&Value::String("One".to_string()))
    );

    let output = db
        .query_with_params(
            "MATCH (m:Memory) WHERE m.id IN [1, $id] RETURN m.title AS title ORDER BY m.id ASC",
            &BTreeMap::from([("id".to_string(), Value::Int(3))]),
        )
        .unwrap();
    assert_eq!(output.rows.len(), 2);
    assert_eq!(
        output.rows[0].get("title"),
        Some(&Value::String("One".to_string()))
    );
    assert_eq!(
        output.rows[1].get("title"),
        Some(&Value::String("Three".to_string()))
    );

    let error = db
        .query("MATCH (m:Memory) WHERE m.id IN [1, $id] RETURN m.title AS title")
        .unwrap_err();
    assert!(error.to_string().contains("missing parameter '$id'"));

    db.query("CREATE (:Entity {id: 'e1', name: 'Rust', aliases: ['Ferris', 'Rustacean']})")
        .unwrap();
    db.query("CREATE (:Entity {id: 'e2', name: 'Kuzu', aliases: ['Graph']})")
        .unwrap();
    db.query("CREATE (:Entity {id: 'e3', name: 'Plain', aliases: 'Ferris'})")
        .unwrap();
    let output = db
        .query_with_params(
            "MATCH (e:Entity) WHERE list_contains(e.aliases, $name) RETURN e.id AS id",
            &BTreeMap::from([("name".to_string(), Value::String("Ferris".to_string()))]),
        )
        .unwrap();
    assert_eq!(output.rows.len(), 1);
    assert_eq!(
        output.rows[0].get("id"),
        Some(&Value::String("e1".to_string()))
    );

    let output = db
        .query_with_params(
            "MATCH (e:Entity) WHERE list_contains_lower(e.aliases, $query) RETURN e.id AS id",
            &BTreeMap::from([("query".to_string(), Value::String("RIS".to_string()))]),
        )
        .unwrap();
    assert_eq!(output.rows.len(), 1);
    assert_eq!(
        output.rows[0].get("id"),
        Some(&Value::String("e1".to_string()))
    );
}

#[test]
fn filters_with_string_prefix_and_suffix_predicates() {
    let mut db = Database::new();
    db.query("CREATE (:Memory {id: 1, title: 'Graph foundations'})")
        .unwrap();
    db.query("CREATE (:Memory {id: 2, title: 'Runtime graph'})")
        .unwrap();
    db.query("CREATE (:Memory {id: 3, title: 'Graph runtime'})")
        .unwrap();

    let output = db
        .query(
            "MATCH (m:Memory) WHERE m.title STARTS WITH 'Graph' RETURN m.title AS title ORDER BY title ASC",
        )
        .unwrap();
    assert_eq!(output.rows.len(), 2);
    assert_eq!(
        output.rows[0].get("title"),
        Some(&Value::String("Graph foundations".to_string()))
    );
    assert_eq!(
        output.rows[1].get("title"),
        Some(&Value::String("Graph runtime".to_string()))
    );

    let output = db
        .query_with_params(
            "MATCH (m:Memory) WHERE m.title ENDS WITH $suffix RETURN m.title AS title",
            &BTreeMap::from([("suffix".to_string(), Value::String("graph".to_string()))]),
        )
        .unwrap();
    assert_eq!(output.rows.len(), 1);
    assert_eq!(
        output.rows[0].get("title"),
        Some(&Value::String("Runtime graph".to_string()))
    );

    let updated = db
        .query("MATCH (m:Memory) WHERE m.title STARTS WITH 'Graph' SET m.kind = 'prefix'")
        .unwrap();
    assert_eq!(updated.rows.len(), 2);

    let output = db
        .query("MATCH (m:Memory) WHERE m.kind = 'prefix' RETURN count(*) AS total")
        .unwrap();
    assert_eq!(output.rows[0].get("total"), Some(&Value::Int(2)));
}

#[test]
fn filters_with_not_equal_predicates() {
    let mut db = Database::new();
    db.query("CREATE (:Memory {id: 1, kind: 'note', title: 'Note'})")
        .unwrap();
    db.query("CREATE (:Memory {id: 2, kind: 'task', title: 'Task'})")
        .unwrap();
    db.query("CREATE (:Memory {id: 3, kind: 'thread', title: 'Thread'})")
        .unwrap();

    let output = db
        .query("MATCH (m:Memory) WHERE m.kind <> 'task' RETURN m.title AS title ORDER BY title ASC")
        .unwrap();
    assert_eq!(output.rows.len(), 2);
    assert_eq!(
        output.rows[0].get("title"),
        Some(&Value::String("Note".to_string()))
    );
    assert_eq!(
        output.rows[1].get("title"),
        Some(&Value::String("Thread".to_string()))
    );

    let updated = db
        .query_with_params(
            "MATCH (m:Memory) WHERE id(m) <> $id SET m.visible = true",
            &BTreeMap::from([("id".to_string(), Value::Int(1))]),
        )
        .unwrap();
    assert_eq!(updated.rows.len(), 2);

    let output = db
        .query("MATCH (m:Memory) WHERE m.visible = true RETURN m.title AS title ORDER BY title ASC")
        .unwrap();
    assert_eq!(output.rows.len(), 2);
    assert_eq!(
        output.rows[0].get("title"),
        Some(&Value::String("Note".to_string()))
    );
    assert_eq!(
        output.rows[1].get("title"),
        Some(&Value::String("Thread".to_string()))
    );
}

#[test]
fn filters_with_not_predicates() {
    let mut db = Database::new();
    db.query("CREATE (:Memory {id: 1, kind: 'note', score: 3, title: 'Note'})")
        .unwrap();
    db.query("CREATE (:Memory {id: 2, kind: 'task', score: 15, title: 'Task'})")
        .unwrap();
    db.query("CREATE (:Memory {id: 3, kind: 'task', score: 25, title: 'Skip'})")
        .unwrap();
    db.query("CREATE (:Memory {id: 4, kind: 'thread', score: 30, title: 'Thread'})")
        .unwrap();

    let output = db
        .query(
            "MATCH (m:Memory) WHERE NOT (m.kind = 'task' OR m.score < 10) RETURN m.title AS title ORDER BY title ASC",
        )
        .unwrap();
    assert_eq!(output.rows.len(), 1);
    assert_eq!(
        output.rows[0].get("title"),
        Some(&Value::String("Thread".to_string()))
    );

    let updated = db
        .query("MATCH (m:Memory) WHERE NOT m.kind = 'task' SET m.visible = true")
        .unwrap();
    assert_eq!(updated.rows.len(), 2);

    let output = db
        .query("MATCH (m:Memory) WHERE m.visible = true RETURN m.title AS title ORDER BY title ASC")
        .unwrap();
    assert_eq!(output.rows.len(), 2);
    assert_eq!(
        output.rows[0].get("title"),
        Some(&Value::String("Note".to_string()))
    );
    assert_eq!(
        output.rows[1].get("title"),
        Some(&Value::String("Thread".to_string()))
    );
}

#[test]
fn relationship_existence_predicates_cover_nowledge_orphan_entities() {
    let mut db = Database::new();
    db.query("CREATE (:Entity {id: 'orphan', name: 'Orphan', entity_type: 'Concept'})")
        .unwrap();
    db.query(
            "CREATE (:Memory {id: 'm1'})-[:MENTIONS]->(:Entity {id: 'mentioned', name: 'Mentioned', entity_type: 'Concept'})",
        )
        .unwrap();
    db.query(
            "CREATE (:Entity {id: 'related-a', name: 'Related A', entity_type: 'Concept'})-[:RELATES_TO]->(:Entity {id: 'related-b', name: 'Related B', entity_type: 'Concept'})",
        )
        .unwrap();
    db.query("CREATE (:Entity {id: 'labeled', name: 'Labeled', entity_type: 'Concept'})")
        .unwrap();
    db.query("CREATE (:Label {id: 'label-1'})").unwrap();
    db.query(
        "MATCH (e:Entity {id: 'labeled'}), (l:Label {id: 'label-1'}) CREATE (e)-[:HAS_LABEL]->(l)",
    )
    .unwrap();

    let output = db
        .query(
            "MATCH (e:Entity)
                 WHERE NOT (e)<-[:MENTIONS]-(:Memory)
                   AND NOT (e)-[:RELATES_TO]-()
                   AND NOT (e)-[:HAS_LABEL]-()
                 RETURN e.id AS id, e.name AS name, e.entity_type AS entity_type",
        )
        .unwrap();
    assert_eq!(output.rows.len(), 1);
    assert_eq!(
        output.rows[0].get("id"),
        Some(&Value::String("orphan".to_string()))
    );
}

#[test]
fn relationship_existence_stops_before_hydrating_later_large_targets() {
    let execution_memory = crate::executor::ExecutionMemoryConfig {
        blocking_operator_bytes: NonZeroUsize::new(4 * 1024).unwrap(),
        ..crate::executor::ExecutionMemoryConfig::default()
    };
    let mut db = Database::new_with_config(DatabaseConfig {
        execution_memory,
        ..DatabaseConfig::default()
    });
    db.query("CREATE (:Probe {id: 'probe'})-[:LINK]->(:Payload {id: 'first'})")
        .unwrap();
    db.query_with_params(
        "CREATE (:Payload {id: 'later', content: $content})",
        &BTreeMap::from([("content".to_string(), Value::String("x".repeat(64 * 1024)))]),
    )
    .unwrap();
    db.query(
        "MATCH (p:Probe {id: 'probe'}), (later:Payload {id: 'later'}) \
         CREATE (p)-[:LINK]->(later)",
    )
    .unwrap();

    let cypher = "MATCH (p:Probe) WHERE (p)-[:LINK]->(:Payload) RETURN p.id AS id";
    let explain = db.explain_query(cypher).unwrap();
    let physical_plan = explain.physical_plan.explain(0);
    assert!(physical_plan.contains("RelationshipExists"));

    let output = db.query(cypher).unwrap();
    assert_eq!(output.rows.len(), 1);
    assert_eq!(
        output.rows[0].get("id"),
        Some(&Value::String("probe".to_string()))
    );
}

#[test]
fn deletes_only_nodes_matching_relationship_existence_predicates() {
    let mut db = Database::new();
    db.query("CREATE (:Memory {id: 'memory-1'})").unwrap();
    db.query("CREATE (:Entity {id: 'orphan'})").unwrap();
    db.query("CREATE (:Entity {id: 'mentioned'})").unwrap();
    db.query(
        "MATCH (m:Memory {id: 'memory-1'}), (e:Entity {id: 'mentioned'})
         CREATE (m)-[:MENTIONS]->(e)",
    )
    .unwrap();

    db.query(
        "MATCH (e:Entity)
         WHERE e.id IN ['orphan', 'mentioned']
           AND NOT (e)<-[:MENTIONS]-(:Memory)
         DETACH DELETE e",
    )
    .unwrap();

    let output = db
        .query("MATCH (e:Entity) RETURN e.id AS id ORDER BY id")
        .unwrap();
    assert_eq!(output.rows.len(), 1);
    assert_eq!(
        output.rows[0].get("id"),
        Some(&Value::String("mentioned".to_string()))
    );
}

#[test]
fn filters_with_or_predicates() {
    let mut db = Database::new();
    db.query("CREATE (:Memory {id: 1, kind: 'note', score: 3, title: 'Note'})")
        .unwrap();
    db.query("CREATE (:Memory {id: 2, kind: 'task', score: 15, title: 'Task'})")
        .unwrap();
    db.query("CREATE (:Memory {id: 3, kind: 'task', score: 25, title: 'Skip'})")
        .unwrap();

    let output = db
        .query(
            "MATCH (m:Memory) WHERE m.kind = 'note' OR m.score >= 10 AND m.score < 20 RETURN m.title AS title ORDER BY title ASC",
        )
        .unwrap();
    assert_eq!(output.rows.len(), 2);
    assert_eq!(
        output.rows[0].get("title"),
        Some(&Value::String("Note".to_string()))
    );
    assert_eq!(
        output.rows[1].get("title"),
        Some(&Value::String("Task".to_string()))
    );

    let explain = db
        .explain_query(
            "MATCH (m:Memory) WHERE m.kind = 'note' OR m.score >= 10 RETURN m.title AS title",
        )
        .unwrap();
    let physical_plan = explain.physical_plan.explain(0);
    assert!(physical_plan.contains("NodeProjectionScanExec"));
    assert!(!physical_plan.contains("FilterExec"));
    assert!(!physical_plan.contains("IndexNodeSeek"));
    assert!(!physical_plan.contains("IndexNodeRangeSeek"));
}

#[test]
fn filters_with_parenthesized_predicates() {
    let mut db = Database::new();
    db.query("CREATE (:Memory {id: 1, kind: 'note', score: 3, title: 'Low note'})")
        .unwrap();
    db.query("CREATE (:Memory {id: 2, kind: 'note', score: 30, title: 'High note'})")
        .unwrap();
    db.query("CREATE (:Memory {id: 3, kind: 'thread', score: 20, title: 'Thread'})")
        .unwrap();
    db.query("CREATE (:Memory {id: 4, kind: 'task', score: 25, title: 'Task'})")
        .unwrap();

    let output = db
        .query(
            "MATCH (m:Memory) WHERE (m.kind = 'note' OR m.kind = 'thread') AND m.score >= 10 RETURN m.title AS title ORDER BY title ASC",
        )
        .unwrap();
    assert_eq!(output.rows.len(), 2);
    assert_eq!(
        output.rows[0].get("title"),
        Some(&Value::String("High note".to_string()))
    );
    assert_eq!(
        output.rows[1].get("title"),
        Some(&Value::String("Thread".to_string()))
    );
}

#[test]
fn match_node_property_patterns_filter_reads_and_bind_parameters() {
    let mut db = Database::new();
    db.query("CREATE INDEX ON :Memory(id)").unwrap();
    db.query("CREATE (:Memory {id: 1, title: 'Crystal', is_crystal: true})")
        .unwrap();
    db.query("CREATE (:Memory {id: 2, title: 'Raw', is_crystal: false})")
        .unwrap();
    for id in 3..=16 {
        db.query(&format!(
            "CREATE (:Memory {{id: {id}, title: 'Extra {id}', is_crystal: false}})"
        ))
        .unwrap();
    }

    let output = db
        .query_with_params(
            "MATCH (m:Memory {id: $id, is_crystal: true}) RETURN m.title AS title",
            &BTreeMap::from([("id".to_string(), Value::Int(1))]),
        )
        .unwrap();
    assert_eq!(output.rows.len(), 1);
    assert_eq!(
        output.rows[0].get("title"),
        Some(&Value::String("Crystal".to_string()))
    );

    let explain = db
        .explain_query("MATCH (m:Memory {id: 1}) RETURN m.title AS title")
        .unwrap();
    assert!(explain.physical_plan.explain(0).contains("IndexNodeSeek"));
}

#[test]
fn match_node_property_patterns_filter_relationship_endpoints() {
    let mut db = Database::new();
    db.query(
            "CREATE (:Memory {id: 1, is_crystal: true})-[:SYNTHESIZED_FROM]->(:Memory {id: 2, kind: 'note'})",
        )
        .unwrap();
    db.query(
            "CREATE (:Memory {id: 3, is_crystal: true})-[:SYNTHESIZED_FROM]->(:Memory {id: 4, kind: 'thread'})",
        )
        .unwrap();

    let output = db
            .query(
                "MATCH (c:Memory {is_crystal: true})-[:SYNTHESIZED_FROM]->(s:Memory {kind: 'note'}) RETURN DISTINCT s.id AS id",
            )
            .unwrap();
    assert_eq!(output.rows.len(), 1);
    assert_eq!(output.rows[0].get("id"), Some(&Value::Int(2)));
}

#[test]
fn negative_limit_is_rejected_before_execution() {
    let mut db = Database::new();
    db.query("CREATE (:Memory {id: 1, title: 'Should remain'})")
        .unwrap();

    let error = db
        .query("MATCH (m:Memory) RETURN m.title AS title LIMIT -1")
        .unwrap_err();
    assert!(error
        .to_string()
        .contains("limit must be a non-negative integer"));
    let output = db
        .query("MATCH (m:Memory) RETURN m.title AS title")
        .unwrap();
    assert_eq!(output.rows.len(), 1);
}

#[test]
fn in_predicate_rejects_non_list_parameter() {
    let mut db = Database::new();
    db.query("CREATE (:Memory {id: 1, title: 'One'})").unwrap();

    let error = db
        .query_with_params(
            "MATCH (m:Memory) WHERE m.id IN $ids RETURN m.title AS title",
            &BTreeMap::from([("ids".to_string(), Value::Int(1))]),
        )
        .unwrap_err();
    assert!(error
        .to_string()
        .contains("IN predicate requires a list value"));
}

#[test]
fn in_null_parameter_follows_three_valued_logic_and_reuses_plan_cache() {
    let mut db = Database::new();
    db.query("CREATE (:Memory {id: 'a', title: 'Alpha'})")
        .unwrap();
    db.query("CREATE (:Memory {id: 'b', title: 'Beta'})")
        .unwrap();

    let null_params = BTreeMap::from([("p".to_string(), Value::Null)]);
    let list_a = BTreeMap::from([(
        "p".to_string(),
        Value::List(vec![Value::String("a".into())]),
    )]);
    let list_b = BTreeMap::from([(
        "p".to_string(),
        Value::List(vec![Value::String("b".into())]),
    )]);

    // Property, expression (label), pipeline, and node-id IN NULL all yield
    // Unknown: filtered out under WHERE and NOT, kept under OR true.
    for query in [
        "MATCH (m:Memory) WHERE m.id IN $p RETURN m.id AS id",
        "MATCH (m:Memory) WHERE NOT (m.id IN $p) RETURN m.id AS id",
        "MATCH (m:Memory) WHERE label(m) IN $p RETURN m.id AS id",
        "MATCH (m:Memory) WHERE NOT (label(m) IN $p) RETURN m.id AS id",
        "MATCH (m:Memory) WITH m.id AS k WHERE k IN $p RETURN k AS id",
        "MATCH (m:Memory) WITH m.id AS k WHERE NOT (k IN $p) RETURN k AS id",
        "MATCH (m:Memory) WHERE id(m) IN $p RETURN m.id AS id",
        "MATCH (m:Memory) WHERE NOT (id(m) IN $p) RETURN m.id AS id",
    ] {
        assert!(
            db.query_with_params(query, &null_params)
                .unwrap()
                .rows
                .is_empty(),
            "{query}"
        );
    }

    let kept = db
        .query_with_params(
            "MATCH (m:Memory) WHERE (m.id IN $p) OR true RETURN m.id AS id ORDER BY id",
            &null_params,
        )
        .unwrap()
        .rows;
    assert_eq!(kept.len(), 2);

    let returned = db
        .query_with_params(
            "MATCH (m:Memory) RETURN m.id AS id, m.id IN $p AS flag ORDER BY id",
            &null_params,
        )
        .unwrap()
        .rows;
    assert_eq!(returned.len(), 2);
    assert!(returned
        .iter()
        .all(|row| row.get("flag") == Some(&Value::Null)));

    // Plan cache reuse across list -> NULL -> list preserves exact results.
    let cached_query = "MATCH (m:Memory) WHERE m.id IN $p RETURN m.id AS id ORDER BY id";
    let first = db.query_with_params(cached_query, &list_a).unwrap().rows;
    assert_eq!(first.len(), 1);
    assert_eq!(first[0].get("id"), Some(&Value::String("a".into())));

    let second = db
        .query_with_params(cached_query, &null_params)
        .unwrap()
        .rows;
    assert!(second.is_empty());

    let third = db.query_with_params(cached_query, &list_b).unwrap().rows;
    assert_eq!(third.len(), 1);
    assert_eq!(third[0].get("id"), Some(&Value::String("b".into())));
}

#[test]
fn missing_parameter_fails_before_mutation() {
    let mut db = Database::new();
    let error = db
        .query("CREATE (:Memory {id: $id, title: 'missing'})")
        .unwrap_err();
    assert!(error.to_string().contains("missing parameter '$id'"));

    let output = db
        .query("MATCH (m:Memory) RETURN m.title AS title")
        .unwrap();
    assert!(output.rows.is_empty());
}

#[test]
fn normalized_space_case_predicates_cover_thread_move_selection() {
    let mut db = Database::new();
    db.query("CREATE (:Thread {id: 'storage-1', thread_id: 'logical-1'})")
        .unwrap();
    db.query("CREATE (:Thread {id: 'storage-2', thread_id: 'logical-2', space_id: ''})")
        .unwrap();
    db.query("CREATE (:Thread {id: 'storage-3', thread_id: 'logical-3', space_id: 'team'})")
        .unwrap();
    for id in 0..32 {
        db.query(&format!(
            "CREATE (:Thread {{id: 'extra-storage-{id}', thread_id: 'extra-logical-{id}', space_id: 'team'}})"
        ))
        .unwrap();
    }
    db.query("CREATE INDEX ON :Thread(thread_id)").unwrap();

    let source_parameters = BTreeMap::from([
        (
            "thread_ids".to_string(),
            Value::List(vec![
                Value::String("logical-1".into()),
                Value::String("logical-2".into()),
                Value::String("logical-3".into()),
            ]),
        ),
        (
            "source_space_id".to_string(),
            Value::String("default".into()),
        ),
    ]);
    let source_query = "MATCH (t:Thread)
                 WHERE t.thread_id IN $thread_ids
                   AND CASE WHEN t.space_id IS NULL OR t.space_id = '' THEN 'default' ELSE t.space_id END = $source_space_id
                 RETURN t.id, t.thread_id, t.space_id
                 ORDER BY t.id";
    let explain = db
        .explain_query_with_params(source_query, &source_parameters)
        .unwrap();
    let physical_plan = explain.physical_plan.explain(0);
    assert!(physical_plan.contains("IndexNodeMultiSeek"));
    assert!(physical_plan.contains("NodeProjectionScanExec"));
    assert!(physical_plan.contains("predicate=Some"));
    assert!(!physical_plan.contains("FilterExec"));
    assert!(explain
        .trace
        .decisions
        .iter()
        .any(|decision| decision.contains("choose IndexNodeMultiSeek")));
    let source_rows = db
        .query_with_params(source_query, &source_parameters)
        .unwrap();
    assert_eq!(source_rows.rows.len(), 2);
    assert_eq!(
        source_rows.rows[0].get("t.id"),
        Some(&Value::String("storage-1".into()))
    );
    assert_eq!(
        source_rows.rows[1].get("t.id"),
        Some(&Value::String("storage-2".into()))
    );

    let target_rows = db
        .query_with_params(
            "MATCH (t:Thread)
                 WHERE t.thread_id IN $candidate_ids
                   AND CASE WHEN t.space_id IS NULL OR t.space_id = '' THEN 'default' ELSE t.space_id END <> $target_space_id
                 RETURN t.thread_id
                 ORDER BY t.thread_id",
            &BTreeMap::from([
                (
                    "candidate_ids".to_string(),
                    Value::List(vec![
                        Value::String("logical-1".into()),
                        Value::String("logical-2".into()),
                        Value::String("logical-3".into()),
                    ]),
                ),
                (
                    "target_space_id".to_string(),
                    Value::String("default".into()),
                ),
            ]),
        )
        .unwrap();
    assert_eq!(target_rows.rows.len(), 1);
    assert_eq!(
        target_rows.rows[0].get("t.thread_id"),
        Some(&Value::String("logical-3".into()))
    );
}

#[test]
fn creates_and_filters_escaped_string_literals() {
    let mut db = Database::new();
    db.query(r#"CREATE (:Memory {id: 1, title: 'It\'s graph\\ready'})"#)
        .unwrap();

    let output = db
        .query(r#"MATCH (m:Memory) WHERE m.title = 'It\'s graph\\ready' RETURN m.title AS title"#)
        .unwrap();
    assert_eq!(output.rows.len(), 1);
    assert_eq!(
        output.rows[0].get("title"),
        Some(&Value::String("It's graph\\ready".to_string()))
    );
}

#[test]
fn bare_boolean_predicate_atoms_preserve_three_valued_logic_and_plan_cache() {
    let mut db = Database::new();
    for query in [
        "CREATE (:Entity {id: 'e1', space_id: 's1', rank: 1, active: true})",
        "CREATE (:Entity {id: 'e2', space_id: 's2', rank: 2, active: false})",
        "CREATE (:Entity {id: 'e3', space_id: 's3', rank: 3})",
    ] {
        db.query(query).unwrap();
    }

    let ids = |output: QueryOutput| -> Vec<String> {
        output
            .rows
            .iter()
            .map(|row| match row.get("id").unwrap() {
                Value::String(id) => id.clone(),
                value => panic!("unexpected id: {value:?}"),
            })
            .collect()
    };

    // Repeated execution exercises plan-cache reuse across true / false / NULL.
    let space_query = "MATCH (e:Entity) WHERE ($all_spaces OR e.space_id IN $space_ids) RETURN e.id AS id ORDER BY id";
    for (all_spaces, expected) in [
        (Value::Bool(true), vec!["e1", "e2", "e3"]),
        (Value::Bool(false), vec!["e1"]),
        (Value::Null, vec!["e1"]),
    ] {
        let params = BTreeMap::from([
            ("all_spaces".into(), all_spaces),
            (
                "space_ids".into(),
                Value::List(vec![Value::String("s1".into())]),
            ),
        ]);
        assert_eq!(
            ids(db.query_with_params(space_query, &params).unwrap()),
            expected
        );
    }

    let page_query =
        "MATCH (e:Entity) WHERE $first_page OR e.rank > 1 RETURN e.id AS id ORDER BY id";
    for (first_page, expected) in [
        (Value::Bool(true), vec!["e1", "e2", "e3"]),
        (Value::Bool(false), vec!["e2", "e3"]),
        (Value::Null, vec!["e2", "e3"]),
    ] {
        let params = BTreeMap::from([("first_page".into(), first_page)]);
        assert_eq!(
            ids(db.query_with_params(page_query, &params).unwrap()),
            expected
        );
    }

    let not_param_query = "MATCH (e:Entity) WHERE NOT $exact_only RETURN e.id AS id ORDER BY id";
    for (exact_only, expected) in [
        (Value::Bool(false), vec!["e1", "e2", "e3"]),
        (Value::Bool(true), vec![]),
        (Value::Null, vec![]),
    ] {
        let params = BTreeMap::from([("exact_only".into(), exact_only)]);
        assert_eq!(
            ids(db.query_with_params(not_param_query, &params).unwrap()),
            expected
        );
    }

    // Bare boolean property and NOT property: NULL is excluded by both.
    assert_eq!(
        ids(db
            .query("MATCH (e:Entity) WHERE e.active RETURN e.id AS id ORDER BY id")
            .unwrap()),
        vec!["e1"]
    );
    assert_eq!(
        ids(db
            .query("MATCH (e:Entity) WHERE NOT e.active RETURN e.id AS id ORDER BY id")
            .unwrap()),
        vec!["e2"]
    );

    // Bare function call toBoolean($flag) preserves 3VL.
    let conv_query = "MATCH (e:Entity) WHERE toBoolean($flag) RETURN e.id AS id ORDER BY id";
    for (flag, expected) in [
        (Value::String("true".into()), vec!["e1", "e2", "e3"]),
        (Value::String("false".into()), vec![]),
        (Value::Null, vec![]),
        (Value::String("invalid".into()), vec![]),
    ] {
        let params = BTreeMap::from([("flag".into(), flag)]);
        assert_eq!(
            ids(db.query_with_params(conv_query, &params).unwrap()),
            expected
        );
    }

    // Kleene 3VL combinations with NULL parameter.
    let null_params = BTreeMap::from([("flag".into(), Value::Null)]);
    assert_eq!(
        ids(db
            .query_with_params(
                "MATCH (e:Entity) WHERE $flag AND true RETURN e.id AS id ORDER BY id",
                &null_params,
            )
            .unwrap()),
        Vec::<String>::new()
    );
    assert_eq!(
        ids(db
            .query_with_params(
                "MATCH (e:Entity) WHERE $flag AND false RETURN e.id AS id ORDER BY id",
                &null_params,
            )
            .unwrap()),
        Vec::<String>::new()
    );
    assert_eq!(
        ids(db
            .query_with_params(
                "MATCH (e:Entity) WHERE $flag OR true RETURN e.id AS id ORDER BY id",
                &null_params,
            )
            .unwrap()),
        vec!["e1", "e2", "e3"]
    );
    assert_eq!(
        ids(db
            .query_with_params(
                "MATCH (e:Entity) WHERE $flag OR false RETURN e.id AS id ORDER BY id",
                &null_params,
            )
            .unwrap()),
        Vec::<String>::new()
    );
}

#[test]
fn comparison_and_membership_expressions_work_in_return_with_and_case() {
    let mut db = Database::new();
    for query in [
        "CREATE (:Entity {id: 'e1', space_id: 's1', active: true})",
        "CREATE (:Entity {id: 'e2', space_id: 's2', active: false})",
        "CREATE (:Entity {id: 'e3', active: true})",
    ] {
        db.query(query).unwrap();
    }

    let params = BTreeMap::from([
        ("target".into(), Value::String("e1".into())),
        (
            "expected".into(),
            Value::List(vec![Value::String("s1".into()), Value::String("s2".into())]),
        ),
    ]);

    let result = db
        .query_with_params(
            "MATCH (e:Entity) \
             RETURN e.id AS id, \
                    e.id = $target AS is_target, \
                    e.space_id IN $expected AS in_expected, \
                    e.id = $target AND e.space_id IN $expected AS both, \
                    e.id = $target OR e.space_id IN $expected AS either \
             ORDER BY id",
            &params,
        )
        .unwrap();
    assert_eq!(result.rows.len(), 3);
    assert_eq!(result.rows[0].get("is_target"), Some(&Value::Bool(true)));
    assert_eq!(result.rows[0].get("in_expected"), Some(&Value::Bool(true)));
    assert_eq!(result.rows[0].get("both"), Some(&Value::Bool(true)));
    assert_eq!(result.rows[0].get("either"), Some(&Value::Bool(true)));

    assert_eq!(result.rows[1].get("is_target"), Some(&Value::Bool(false)));
    assert_eq!(result.rows[1].get("in_expected"), Some(&Value::Bool(true)));
    assert_eq!(result.rows[1].get("both"), Some(&Value::Bool(false)));
    assert_eq!(result.rows[1].get("either"), Some(&Value::Bool(true)));

    // e3 has NULL space_id: NULL IN ['s1','s2'] is NULL, false AND NULL is false, false OR NULL is NULL.
    assert_eq!(result.rows[2].get("is_target"), Some(&Value::Bool(false)));
    assert_eq!(result.rows[2].get("in_expected"), Some(&Value::Null));
    assert_eq!(result.rows[2].get("both"), Some(&Value::Bool(false)));
    assert_eq!(result.rows[2].get("either"), Some(&Value::Null));

    // WITH alias + bare boolean WHERE + NOT alias (NULL excluded by both).
    let matched = db
        .query_with_params(
            "MATCH (e:Entity) WITH e, e.space_id IN $expected AS matched WHERE matched RETURN e.id AS id ORDER BY id",
            &params,
        )
        .unwrap();
    assert_eq!(
        matched
            .rows
            .iter()
            .map(|r| r.get("id").unwrap())
            .collect::<Vec<_>>(),
        vec![&Value::String("e1".into()), &Value::String("e2".into()),]
    );
    let not_matched = db
        .query_with_params(
            "MATCH (e:Entity) WITH e, e.space_id IN $expected AS matched WHERE NOT matched RETURN e.id AS id ORDER BY id",
            &params,
        )
        .unwrap();
    assert!(not_matched.rows.is_empty());

    // Searched CASE and simple CASE returning comparison / membership predicates.
    let searched_case = db
        .query_with_params(
            "MATCH (e:Entity) \
             RETURN e.id AS id, \
                    CASE WHEN e.active THEN e.id = $target ELSE e.space_id IN $expected END AS flag \
             ORDER BY id",
            &params,
        )
        .unwrap();
    assert_eq!(searched_case.rows[0].get("flag"), Some(&Value::Bool(true)));
    assert_eq!(searched_case.rows[1].get("flag"), Some(&Value::Bool(true)));
    assert_eq!(searched_case.rows[2].get("flag"), Some(&Value::Bool(false)));

    let simple_case = db
        .query_with_params(
            "MATCH (e:Entity) \
             RETURN e.id AS id, \
                    CASE e.space_id WHEN 's1' THEN e.id = $target ELSE e.space_id IN $expected END AS flag \
             ORDER BY id",
            &params,
        )
        .unwrap();
    assert_eq!(simple_case.rows[0].get("flag"), Some(&Value::Bool(true)));
    assert_eq!(simple_case.rows[1].get("flag"), Some(&Value::Bool(true)));
    assert_eq!(simple_case.rows[2].get("flag"), Some(&Value::Null));

    // Direct 3VL membership and equality projections.
    let three_vl = db
        .query(
            "MATCH (e:Entity {id: 'e1'}) \
             RETURN NULL = 'a' AS null_eq, \
                    'a' IN ['a', NULL] AS hit_with_null, \
                    'b' IN ['a', NULL] AS miss_with_null, \
                    NULL IN ['a', 'b'] AS null_in_list, \
                    NULL IN [] AS null_in_empty, \
                    CASE WHEN true THEN NULL = 'a' END AS case_null",
        )
        .unwrap();
    let row = &three_vl.rows[0];
    assert_eq!(row.get("null_eq"), Some(&Value::Null));
    assert_eq!(row.get("hit_with_null"), Some(&Value::Bool(true)));
    assert_eq!(row.get("miss_with_null"), Some(&Value::Null));
    assert_eq!(row.get("null_in_list"), Some(&Value::Null));
    assert_eq!(row.get("null_in_empty"), Some(&Value::Bool(false)));
    assert_eq!(row.get("case_null"), Some(&Value::Null));
}

#[test]
fn expression_string_predicates_enforce_three_valued_logic_and_preserve_property_fast_path() {
    let mut db = Database::new();
    db.query("CREATE (:Item {id: 'm1', title: 'GraphDB', prefix: 'Gr', tag: 'alpha-v1'})")
        .unwrap();
    db.query("CREATE (:Item {id: 'm2', title: 'VectorStore', prefix: 'No', tag: 'beta-v2'})")
        .unwrap();
    db.query("CREATE (:Item {id: 'm3', title: NULL, prefix: 'Gr', tag: NULL})")
        .unwrap();

    let params = BTreeMap::from([
        ("prefix".to_string(), Value::String("GRAPH".to_string())),
        ("suffix".to_string(), Value::String("DB".to_string())),
        ("null_param".to_string(), Value::Null),
    ]);

    // Function and concatenation expressions on both sides in WHERE.
    let starts = db
        .query_with_params(
            "MATCH (e:Item) WHERE lower(e.title) STARTS WITH lower($prefix) RETURN e.id AS id ORDER BY id",
            &params,
        )
        .unwrap();
    assert_eq!(
        starts
            .rows
            .iter()
            .map(|r| r.get("id").unwrap())
            .collect::<Vec<_>>(),
        vec![&Value::String("m1".into())]
    );

    let prop_vs_expr = db
        .query(
            "MATCH (e:Item) WHERE e.title STARTS WITH e.prefix + 'a' RETURN e.id AS id ORDER BY id",
        )
        .unwrap();
    assert_eq!(
        prop_vs_expr
            .rows
            .iter()
            .map(|r| r.get("id").unwrap())
            .collect::<Vec<_>>(),
        vec![&Value::String("m1".into())]
    );

    let ends = db
        .query_with_params(
            "MATCH (e:Item) WHERE lower(e.title) ENDS WITH lower($suffix) RETURN e.id AS id ORDER BY id",
            &params,
        )
        .unwrap();
    assert_eq!(
        ends.rows
            .iter()
            .map(|r| r.get("id").unwrap())
            .collect::<Vec<_>>(),
        vec![&Value::String("m1".into())]
    );

    // Concatenation on LHS and RHS with parameter LHS.
    let concat_and_param = db
        .query_with_params(
            "MATCH (e:Item) \
             WHERE e.title + '-' + e.tag ENDS WITH 'v1' AND $prefix STARTS WITH 'GR' \
             RETURN e.id AS id",
            &params,
        )
        .unwrap();
    assert_eq!(
        concat_and_param
            .rows
            .iter()
            .map(|r| r.get("id").unwrap())
            .collect::<Vec<_>>(),
        vec![&Value::String("m1".into())]
    );

    // Strict 3VL under WHERE, NOT, and OR true (NULL on LHS and NULL on RHS).
    let negated = db
        .query_with_params(
            "MATCH (e:Item) WHERE NOT lower(e.title) STARTS WITH 'graph' RETURN e.id AS id ORDER BY id",
            &params,
        )
        .unwrap();
    assert_eq!(
        negated
            .rows
            .iter()
            .map(|r| r.get("id").unwrap())
            .collect::<Vec<_>>(),
        vec![&Value::String("m2".into())]
    );

    let or_true = db
        .query("MATCH (e:Item) WHERE lower(e.title) STARTS WITH 'graph' OR true RETURN e.id AS id ORDER BY id")
        .unwrap();
    assert_eq!(or_true.rows.len(), 3);

    let null_rhs = db
        .query_with_params(
            "MATCH (e:Item) WHERE lower(e.title) STARTS WITH $null_param RETURN e.id AS id",
            &params,
        )
        .unwrap();
    assert!(null_rhs.rows.is_empty());

    let not_null_rhs = db
        .query_with_params(
            "MATCH (e:Item) WHERE NOT lower(e.title) ENDS WITH NULL RETURN e.id AS id",
            &params,
        )
        .unwrap();
    assert!(not_null_rhs.rows.is_empty());

    // RETURN and WITH projections return true / false / NULL strictly.
    let projected = db
        .query_with_params(
            "MATCH (e:Item) \
             WITH e, lower(e.title) STARTS WITH 'graph' AS sw, lower(e.title) ENDS WITH lower($suffix) AS ew, \
                  lower(e.title) STARTS WITH $null_param AS sw_null \
             RETURN e.id AS id, sw, ew, sw_null \
             ORDER BY id",
            &params,
        )
        .unwrap();
    assert_eq!(projected.rows[0].get("sw"), Some(&Value::Bool(true)));
    assert_eq!(projected.rows[0].get("ew"), Some(&Value::Bool(true)));
    assert_eq!(projected.rows[0].get("sw_null"), Some(&Value::Null));
    assert_eq!(projected.rows[1].get("sw"), Some(&Value::Bool(false)));
    assert_eq!(projected.rows[1].get("ew"), Some(&Value::Bool(false)));
    assert_eq!(projected.rows[1].get("sw_null"), Some(&Value::Null));
    assert_eq!(projected.rows[2].get("sw"), Some(&Value::Null));
    assert_eq!(projected.rows[2].get("ew"), Some(&Value::Null));
    assert_eq!(projected.rows[2].get("sw_null"), Some(&Value::Null));

    // Plain property STARTS WITH / ENDS WITH preserves its Property* fast path.
    let explain_sw = db
        .query("EXPLAIN MATCH (e:Item) WHERE e.title STARTS WITH 'Graph' RETURN e.id")
        .unwrap();
    let explain_sw_text = format!("{explain_sw:?}");
    assert!(
        explain_sw_text.contains("PropertyStartsWith"),
        "expected PropertyStartsWith fast path, got {explain_sw_text}"
    );
    let explain_ew = db
        .query("EXPLAIN MATCH (e:Item) WHERE e.title ENDS WITH 'DB' RETURN e.id")
        .unwrap();
    let explain_ew_text = format!("{explain_ew:?}");
    assert!(
        explain_ew_text.contains("PropertyEndsWith"),
        "expected PropertyEndsWith fast path, got {explain_ew_text}"
    );
}
