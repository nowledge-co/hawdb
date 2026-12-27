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
use hawdb_core::{RelationshipDirection, Value};
use hawdb_plan_cypher::{
    Aggregation, GraphBindingImport, GraphMatchNode, Projection, ScalarBinaryOp, SortDirection,
};

fn node(variable: &str, properties: &[&str]) -> GraphMatchNode {
    GraphMatchNode {
        variable: variable.to_string(),
        label: String::new(),
        properties: properties
            .iter()
            .map(|property| (property.to_string(), Value::Int(1)))
            .collect(),
    }
}

fn expand(source: &str, relationship: Option<&str>, target: GraphMatchNode) -> GraphMatchStep {
    GraphMatchStep::Expand {
        source: source.to_string(),
        relationship: relationship.map(str::to_string),
        rel_type: "R".to_string(),
        rel_types: Vec::new(),
        properties: BTreeMap::new(),
        direction: RelationshipDirection::Outgoing,
        min_hops: 1,
        max_hops: 1,
        target,
        hop_predicate: None,
        materialize_relationships: false,
        path_variable: None,
    }
}

/// `MATCH (a {id})-[r]->(b)-[]->(c)` with every name introduced.
fn chain(predicate: Option<Predicate>) -> PhysicalPlan {
    PhysicalPlan::GraphMatchExec {
        program: GraphMatchProgram {
            imports: Vec::new(),
            introduced: ["a", "r", "b", "c"].map(String::from).to_vec(),
            projected_nodes: BTreeMap::new(),
            projected_relationships: BTreeMap::new(),
            predicate_steps: Vec::new(),
            edge_predicates: Vec::new(),
            steps: vec![
                GraphMatchStep::Node(node("a", &["id"])),
                expand("a", Some("r"), node("b", &[])),
                expand("b", None, node("c", &[])),
            ],
            predicate,
            optional: false,
            hash_join: None,
            id_set_conjuncts: Vec::new(),
            seeded_union: Vec::new(),
        },
        input: None,
    }
}

fn project(items: Vec<ProjectionExpression>, input: PhysicalPlan) -> PhysicalPlan {
    PhysicalPlan::ProjectExec {
        items: items
            .into_iter()
            .enumerate()
            .map(|(index, expression)| Projection {
                expression,
                name: format!("c{index}"),
            })
            .collect(),
        input: Box::new(input),
    }
}

fn property(variable: &str, property: &str) -> ProjectionExpression {
    ProjectionExpression::Property {
        variable: variable.to_string(),
        property: property.to_string(),
    }
}

fn variable(variable: &str) -> ProjectionExpression {
    ProjectionExpression::Variable {
        variable: variable.to_string(),
    }
}

/// `projected_nodes` of every `GraphMatchExec`, outermost first.
fn projections(plan: &PhysicalPlan) -> Vec<BTreeMap<String, Vec<String>>> {
    let mut found = Vec::new();
    let mut current = Some(plan);
    while let Some(plan) = current {
        current = match plan {
            PhysicalPlan::GraphMatchExec { program, input } => {
                found.push(
                    program
                        .projected_nodes
                        .iter()
                        .map(|(name, properties)| {
                            (name.clone(), properties.iter().cloned().collect())
                        })
                        .collect(),
                );
                input.as_deref()
            }
            PhysicalPlan::ProjectExec { input, .. }
            | PhysicalPlan::AggregateExec { input, .. }
            | PhysicalPlan::AdjacencyExpandExec { input, .. }
            | PhysicalPlan::FilterExec { input, .. }
            | PhysicalPlan::SortExec { input, .. }
            | PhysicalPlan::TopNExec { input, .. }
            | PhysicalPlan::LimitExec { input, .. }
            | PhysicalPlan::DistinctExec { input } => Some(input),
            _ => None,
        };
    }
    found
}

fn analyzed(plan: PhysicalPlan) -> Vec<BTreeMap<String, Vec<String>>> {
    projections(&project_graph_match_reads(plan, &mut Vec::new()))
}

fn expected(entries: &[(&str, &[&str])]) -> BTreeMap<String, Vec<String>> {
    entries
        .iter()
        .map(|(name, properties)| {
            (
                name.to_string(),
                properties
                    .iter()
                    .map(|property| property.to_string())
                    .collect(),
            )
        })
        .collect()
}

#[test]
fn property_reads_and_pattern_filters_select_node_properties() {
    let plan = project(
        vec![property("b", "name"), property("c", "age")],
        chain(None),
    );
    // `a` keeps the pattern's `id`; `r` is a relationship and stays whole.
    assert_eq!(
        analyzed(plan),
        vec![expected(&[
            ("a", &["id"]),
            ("b", &["name"]),
            ("c", &["age"])
        ])]
    );
}

#[test]
fn whole_node_uses_read_every_property() {
    let returned = project(vec![variable("b")], chain(None));
    assert_eq!(
        analyzed(returned),
        vec![expected(&[("a", &["id"]), ("c", &[])])]
    );

    // Identity-only comparisons (`b = c`, `b <> c`, `b IN [a, null, c]`,
    // `b IS NULL`) project down to identity without loading properties (#1484).
    let equal = project(
        vec![],
        chain(Some(Predicate::ExpressionEq {
            expression: variable("b"),
            value: variable("c"),
        })),
    );
    assert_eq!(
        analyzed(equal),
        vec![expected(&[("a", &["id"]), ("b", &[]), ("c", &[])])]
    );
    let not_equal = project(
        vec![],
        chain(Some(Predicate::ExpressionNotEq {
            expression: variable("b"),
            value: variable("c"),
        })),
    );
    assert_eq!(
        analyzed(not_equal),
        vec![expected(&[("a", &["id"]), ("b", &[]), ("c", &[])])]
    );
    let listed = project(
        vec![ProjectionExpression::Binary {
            left: Box::new(variable("b")),
            op: ScalarBinaryOp::In,
            right: Box::new(ProjectionExpression::List(vec![
                variable("a"),
                ProjectionExpression::Literal(Value::Null),
                variable("c"),
            ])),
        }],
        chain(None),
    );
    assert_eq!(
        analyzed(listed),
        vec![expected(&[("a", &["id"]), ("b", &[]), ("c", &[])])]
    );
    let is_null = project(
        vec![ProjectionExpression::IsNull {
            expression: Box::new(variable("b")),
            negated: true,
        }],
        chain(None),
    );
    assert_eq!(
        analyzed(is_null),
        vec![expected(&[("a", &["id"]), ("b", &[]), ("c", &[])])]
    );

    // Comparing against a non-variable map or column still reads full properties.
    let eq_map = project(
        vec![],
        chain(Some(Predicate::ExpressionEq {
            expression: variable("b"),
            value: ProjectionExpression::Column("other".into()),
        })),
    );
    assert_eq!(
        analyzed(eq_map),
        vec![expected(&[("a", &["id"]), ("c", &[])])]
    );
    let in_mixed = project(
        vec![ProjectionExpression::Binary {
            left: Box::new(variable("b")),
            op: ScalarBinaryOp::In,
            right: Box::new(ProjectionExpression::List(vec![
                variable("a"),
                ProjectionExpression::Column("other".into()),
            ])),
        }],
        chain(None),
    );
    assert_eq!(analyzed(in_mixed), vec![expected(&[("c", &[])])]);

    // A column of the same name may carry the whole node.
    let column = project(
        vec![ProjectionExpression::ColumnProperty {
            column: "c".into(),
            property: "age".into(),
        }],
        chain(None),
    );
    assert_eq!(
        analyzed(column),
        vec![expected(&[("a", &["id"]), ("b", &[])])]
    );
}

#[test]
fn aggregates_read_identity_for_count_and_whole_nodes_for_collect() {
    let aggregate = |function, target| Aggregation {
        function,
        target,
        distinct: false,
        name: "value".into(),
    };
    let plan = PhysicalPlan::AggregateExec {
        graph_keys: Default::default(),
        group_keys: vec![Projection {
            expression: property("a", "name"),
            name: "name".into(),
        }],
        items: vec![
            aggregate(
                AggregateFunction::Count,
                AggregateTarget::Variable("b".into()),
            ),
            aggregate(
                AggregateFunction::Collect,
                AggregateTarget::Variable("c".into()),
            ),
        ],
        input: Box::new(chain(None)),
    };
    assert_eq!(
        analyzed(plan),
        vec![expected(&[("a", &["id", "name"]), ("b", &[])])]
    );
}

#[test]
fn predicates_and_sort_keys_add_their_properties() {
    let filtered = project(
        vec![],
        chain(Some(Predicate::And(vec![
            Predicate::PropertyCompare {
                variable: "b".into(),
                property: "date".into(),
                op: hawdb_plan_cypher::ComparisonOp::Gt,
                value: Value::Int(3),
            },
            Predicate::IdEq {
                variable: "c".into(),
                value: Value::Int(7),
            },
        ]))),
    );
    let plan = PhysicalPlan::TopNExec {
        items: vec![SortItem {
            key: SortKey::Property {
                variable: "c".into(),
                property: "rank".into(),
            },
            direction: SortDirection::Asc,
        }],
        offset: 0,
        limit: 5,
        input: Box::new(filtered),
    };
    assert_eq!(
        analyzed(plan),
        vec![expected(&[
            ("a", &["id"]),
            ("b", &["date"]),
            ("c", &["rank"])
        ])]
    );
}

#[test]
fn unknown_operators_and_graph_roots_keep_full_reads() {
    // A root that returns graph bindings, not values.
    assert_eq!(analyzed(chain(None)), vec![BTreeMap::new()]);
    // An operator the analysis does not understand hides what it reads.
    let joined = project_graph_match_reads(
        project(
            vec![property("b", "name")],
            PhysicalPlan::NodeCartesianProductExec {
                left: Box::new(chain(None)),
                right: Box::new(chain(None)),
            },
        ),
        &mut Vec::new(),
    );
    let PhysicalPlan::ProjectExec { input, .. } = joined else {
        panic!("projection root");
    };
    let PhysicalPlan::NodeCartesianProductExec { left, right } = *input else {
        panic!("cartesian product");
    };
    assert_eq!(projections(&left), vec![BTreeMap::new()]);
    assert_eq!(projections(&right), vec![BTreeMap::new()]);
}

#[test]
fn a_later_match_passes_its_reads_to_the_match_that_bound_the_node() {
    // MATCH (a {id})-[r]->(b)-[]->(c) MATCH (b {kind})-[]->(d) RETURN b.name, d.x
    let outer = PhysicalPlan::GraphMatchExec {
        program: GraphMatchProgram {
            imports: Vec::new(),
            introduced: vec!["d".into()],
            projected_nodes: BTreeMap::new(),
            projected_relationships: BTreeMap::new(),
            predicate_steps: Vec::new(),
            edge_predicates: Vec::new(),
            steps: vec![
                GraphMatchStep::Node(node("b", &["kind"])),
                expand("b", None, node("d", &[])),
            ],
            predicate: None,
            optional: false,
            hash_join: None,
            id_set_conjuncts: Vec::new(),
            seeded_union: Vec::new(),
        },
        input: Some(Box::new(chain(None))),
    };
    let plan = project(vec![property("b", "name"), property("d", "x")], outer);
    assert_eq!(
        analyzed(plan),
        vec![
            expected(&[("d", &["x"])]),
            expected(&[("a", &["id"]), ("b", &["kind", "name"]), ("c", &[])]),
        ]
    );
}

#[test]
fn imports_and_reintroduced_names_stop_demand_at_their_match() {
    // MATCH ... WITH b AS column ... MATCH (b)-[]->(c): `b` is imported and
    // `c` introduced again, so the inner match sees neither demand.
    let outer = PhysicalPlan::GraphMatchExec {
        program: GraphMatchProgram {
            imports: vec![GraphBindingImport {
                variable: "b".into(),
                column: "b_column".into(),
                kind: GraphEntityKind::Node,
            }],
            introduced: vec!["c".into()],
            projected_nodes: BTreeMap::new(),
            projected_relationships: BTreeMap::new(),
            predicate_steps: Vec::new(),
            edge_predicates: Vec::new(),
            steps: vec![
                GraphMatchStep::Node(node("b", &[])),
                expand("b", None, node("c", &["tag"])),
            ],
            predicate: None,
            optional: true,
            hash_join: None,
            id_set_conjuncts: Vec::new(),
            seeded_union: Vec::new(),
        },
        input: Some(Box::new(project(
            vec![ProjectionExpression::Id {
                variable: "b".into(),
            }],
            chain(None),
        ))),
    };
    let plan = project(vec![property("b", "name"), variable("c")], outer);
    assert_eq!(
        analyzed(plan),
        vec![
            expected(&[("b", &["name"])]),
            expected(&[("a", &["id"]), ("b", &[]), ("c", &[])]),
        ]
    );
}

#[test]
fn nested_temporal_components_and_maps_keep_every_source_property() {
    let temporal = ProjectionExpression::PropertyAccess {
        expression: Box::new(ProjectionExpression::TemporalFunction {
            function: hawdb_core::TemporalFunction::DurationBetween,
            arguments: vec![property("b", "started"), property("c", "finished")],
        }),
        key: "days".into(),
    };
    let map = ProjectionExpression::MapLiteral(vec![
        ("elapsed".into(), temporal),
        ("caption".into(), property("b", "name")),
    ]);
    let mut items = vec![map];
    items.extend(hawdb_core::ConversionFunction::ALL.map(|function| {
        ProjectionExpression::Conversion {
            function,
            argument: Box::new(property("b", "converted")),
        }
    }));
    assert_eq!(
        analyzed(project(items, chain(None))),
        vec![expected(&[
            ("a", &["id"]),
            ("b", &["converted", "name", "started"]),
            ("c", &["finished"]),
        ])]
    );
}

#[test]
fn whole_nodes_nested_in_maps_keep_full_reads() {
    let map = ProjectionExpression::MapLiteral(vec![
        ("node".into(), variable("b")),
        ("property".into(), property("c", "name")),
    ]);
    assert_eq!(
        analyzed(project(vec![map], chain(None))),
        vec![expected(&[("a", &["id"]), ("c", &["name"])])]
    );
}

/// `projected_relationships` of the first `GraphMatchExec` in `plan`.
fn relationship_projection(plan: PhysicalPlan) -> BTreeMap<String, Vec<String>> {
    fn first(plan: &PhysicalPlan) -> Option<&GraphMatchProgram> {
        match plan {
            PhysicalPlan::GraphMatchExec { program, .. } => Some(program),
            PhysicalPlan::ProjectExec { input, .. }
            | PhysicalPlan::AggregateExec { input, .. }
            | PhysicalPlan::FilterExec { input, .. } => first(input),
            _ => None,
        }
    }
    let plan = project_graph_match_reads(plan, &mut Vec::new());
    first(&plan)
        .expect("a GraphMatchExec")
        .projected_relationships
        .iter()
        .map(|(name, properties)| (name.clone(), properties.iter().cloned().collect()))
        .collect()
}

#[test]
fn relationship_reads_keep_the_properties_later_operators_and_the_predicate_use() {
    // RETURN r.since, with WHERE r.weight > 1: both properties, nothing else.
    let predicate = Predicate::PropertyCompare {
        variable: "r".into(),
        property: "weight".into(),
        op: hawdb_plan_cypher::ComparisonOp::Gt,
        value: Value::Int(1),
    };
    let plan = project(vec![property("r", "since")], chain(Some(predicate)));
    assert_eq!(
        relationship_projection(plan),
        expected(&[("r", &["since", "weight"])])
    );
    // Unread beyond its identity: only endpoints and type.
    let plan = project(vec![property("b", "name")], chain(None));
    assert_eq!(relationship_projection(plan), expected(&[("r", &[])]));
    // `count(r)` tests only that it is bound.
    let plan = PhysicalPlan::AggregateExec {
        graph_keys: Default::default(),
        group_keys: Vec::new(),
        items: vec![Aggregation {
            function: AggregateFunction::Count,
            target: AggregateTarget::Variable("r".into()),
            distinct: false,
            name: "n".into(),
        }],
        input: Box::new(chain(None)),
    };
    assert_eq!(relationship_projection(plan), expected(&[("r", &[])]));
}

#[test]
fn relationship_pattern_properties_are_read() {
    let mut plan = chain(None);
    if let PhysicalPlan::GraphMatchExec { program, .. } = &mut plan
        && let GraphMatchStep::Expand { properties, .. } = &mut program.steps[1]
    {
        properties.insert("kind".into(), Value::Int(1));
    }
    let plan = project(vec![property("r", "since")], plan);
    assert_eq!(
        relationship_projection(plan),
        expected(&[("r", &["kind", "since"])])
    );
}

#[test]
fn whole_relationship_uses_read_every_property() {
    // RETURN r, collect(r), r in a list, type(r) (kept whole as for nodes),
    // or a column of the same name.
    let collect = PhysicalPlan::AggregateExec {
        graph_keys: Default::default(),
        group_keys: Vec::new(),
        items: vec![Aggregation {
            function: AggregateFunction::Collect,
            target: AggregateTarget::Variable("r".into()),
            distinct: false,
            name: "rs".into(),
        }],
        input: Box::new(chain(None)),
    };
    let listed = project(
        vec![ProjectionExpression::List(vec![variable("r")])],
        chain(None),
    );
    let typed = project(
        vec![ProjectionExpression::RelationshipType {
            variable: "r".into(),
        }],
        chain(None),
    );
    let column = project(
        vec![ProjectionExpression::ColumnProperty {
            column: "r".into(),
            property: "since".into(),
        }],
        chain(None),
    );
    for plan in [
        project(vec![variable("r")], chain(None)),
        collect,
        listed,
        typed,
        column,
    ] {
        assert_eq!(relationship_projection(plan), BTreeMap::new());
    }
    // An operator the analysis does not understand hides what it reads.
    let joined = project_graph_match_reads(
        project(
            vec![property("r", "since")],
            PhysicalPlan::NodeCartesianProductExec {
                left: Box::new(chain(None)),
                right: Box::new(chain(None)),
            },
        ),
        &mut Vec::new(),
    );
    let PhysicalPlan::ProjectExec { input, .. } = joined else {
        panic!("projection root");
    };
    let PhysicalPlan::NodeCartesianProductExec { left, .. } = *input else {
        panic!("cartesian product");
    };
    assert_eq!(relationship_projection(*left), BTreeMap::new());
}

#[test]
fn imported_and_variable_length_relationships_are_not_projected() {
    let program = GraphMatchProgram {
        imports: vec![GraphBindingImport {
            variable: "r".into(),
            column: "r_column".into(),
            kind: GraphEntityKind::Relationship,
        }],
        introduced: vec!["b".into(), "s".into()],
        projected_nodes: BTreeMap::new(),
        projected_relationships: BTreeMap::new(),
        predicate_steps: Vec::new(),
        edge_predicates: Vec::new(),
        steps: vec![
            GraphMatchStep::Node(node("a", &[])),
            expand("a", Some("r"), node("b", &[])),
            GraphMatchStep::Expand {
                source: "b".into(),
                relationship: Some("s".into()),
                rel_type: "R".into(),
                rel_types: Vec::new(),
                properties: BTreeMap::new(),
                direction: RelationshipDirection::Outgoing,
                min_hops: 1,
                max_hops: 2,
                target: node("c", &[]),
                hop_predicate: None,
                materialize_relationships: false,
                path_variable: None,
            },
        ],
        predicate: None,
        optional: false,
        hash_join: None,
        id_set_conjuncts: Vec::new(),
        seeded_union: Vec::new(),
    };
    let plan = project(
        vec![property("r", "since"), property("s", "since")],
        PhysicalPlan::GraphMatchExec {
            program,
            input: None,
        },
    );
    assert_eq!(relationship_projection(plan), BTreeMap::new());
}

/// `… UNWIND xs AS x` over a plan that produces the list column `xs`.
fn unwind(input: PhysicalPlan) -> PhysicalPlan {
    PhysicalPlan::UnwindRowsExec {
        expression: ProjectionExpression::Column("xs".to_string()),
        variable: "x".to_string(),
        consumes_source: false,
        input: Box::new(input),
    }
}

fn consumes(plan: &PhysicalPlan) -> bool {
    let mut current = Some(plan);
    while let Some(plan) = current {
        current = match plan {
            PhysicalPlan::UnwindRowsExec {
                consumes_source, ..
            } => return *consumes_source,
            PhysicalPlan::GraphMatchExec { input, .. } => input.as_deref(),
            PhysicalPlan::ProjectExec { input, .. } | PhysicalPlan::DistinctExec { input } => {
                Some(input)
            }
            _ => None,
        };
    }
    panic!("no UnwindRowsExec in {plan:?}")
}

/// An unwound list column that nothing above reads is consumed; any read of
/// it, or a DISTINCT over the unprojected rows, keeps it (#1606).
#[test]
fn unwind_consumes_only_an_unread_source_column() {
    let column = |name: &str| ProjectionExpression::Column(name.to_string());
    let cases = [
        (
            "only x is read",
            project(vec![column("x")], unwind(chain(None))),
            true,
        ),
        (
            "xs is read after the unwind",
            project(vec![column("x"), column("xs")], unwind(chain(None))),
            false,
        ),
        (
            "a property of xs is read",
            project(
                vec![ProjectionExpression::ColumnProperty {
                    column: "xs".to_string(),
                    property: "p".to_string(),
                }],
                unwind(chain(None)),
            ),
            false,
        ),
        (
            "DISTINCT compares the rows that still carry xs",
            project(
                vec![column("x")],
                PhysicalPlan::DistinctExec {
                    input: Box::new(unwind(chain(None))),
                },
            ),
            false,
        ),
        (
            "a projection rebuilds the columns before DISTINCT",
            PhysicalPlan::DistinctExec {
                input: Box::new(project(vec![column("x")], unwind(chain(None)))),
            },
            true,
        ),
        (
            "a later MATCH imports xs",
            project(
                vec![column("x")],
                PhysicalPlan::GraphMatchExec {
                    program: GraphMatchProgram {
                        imports: vec![GraphBindingImport {
                            variable: "n".to_string(),
                            column: "xs".to_string(),
                            kind: GraphEntityKind::Node,
                        }],
                        introduced: Vec::new(),
                        projected_nodes: BTreeMap::new(),
                        projected_relationships: BTreeMap::new(),
                        predicate_steps: Vec::new(),
                        edge_predicates: Vec::new(),
                        steps: vec![GraphMatchStep::Node(node("n", &[]))],
                        predicate: None,
                        optional: false,
                        hash_join: None,
                        id_set_conjuncts: Vec::new(),
                        seeded_union: Vec::new(),
                    },
                    input: Some(Box::new(unwind(chain(None)))),
                },
            ),
            false,
        ),
    ];
    for (case, plan, expected) in cases {
        let mut decisions = Vec::new();
        let plan = project_graph_match_reads(plan, &mut decisions);
        assert_eq!(consumes(&plan), expected, "{case}: {decisions:?}");
        assert_eq!(
            decisions
                .iter()
                .any(|decision| decision.starts_with("UnwindRowsExec takes its source column")),
            expected,
            "{case}: {decisions:?}"
        );
    }
}

#[test]
fn bounded_hop_predicate_prunes_dead_relationship_list_and_projects_edge_props() {
    let make_plan = |output: ProjectionExpression| -> PhysicalPlan {
        let hop_predicate = Box::new(Predicate::PropertyCompare {
            variable: "r".into(),
            property: "x".into(),
            op: hawdb_plan_cypher::ComparisonOp::Gt,
            value: Value::Int(0),
        });
        PhysicalPlan::ProjectExec {
            items: vec![Projection {
                expression: output,
                name: "out".into(),
            }],
            input: Box::new(PhysicalPlan::GraphMatchExec {
                program: GraphMatchProgram {
                    imports: Vec::new(),
                    introduced: vec!["a".into(), "r".into(), "b".into()],
                    projected_nodes: BTreeMap::new(),
                    projected_relationships: BTreeMap::new(),
                    predicate_steps: Vec::new(),
                    edge_predicates: Vec::new(),
                    steps: vec![
                        GraphMatchStep::Node(node("a", &[])),
                        GraphMatchStep::Expand {
                            source: "a".into(),
                            relationship: Some("r".into()),
                            rel_type: "T".into(),
                            rel_types: Vec::new(),
                            properties: BTreeMap::new(),
                            direction: RelationshipDirection::Outgoing,
                            min_hops: 1,
                            max_hops: 3,
                            target: node("b", &[]),
                            hop_predicate: Some(hop_predicate),
                            materialize_relationships: true,
                            path_variable: None,
                        },
                    ],
                    predicate: None,
                    optional: false,
                    hash_join: None,
                    id_set_conjuncts: Vec::new(),
                    seeded_union: Vec::new(),
                },
                input: None,
            }),
        }
    };

    // Dead `r`: materialize_relationships pruned to false, only `x` projected.
    let dead = project_graph_match_reads(
        make_plan(ProjectionExpression::Property {
            variable: "b".into(),
            property: "id".into(),
        }),
        &mut Vec::new(),
    );
    let PhysicalPlan::ProjectExec { input, .. } = dead else {
        panic!("expected ProjectExec");
    };
    let PhysicalPlan::GraphMatchExec { program, .. } = *input else {
        panic!("expected GraphMatchExec");
    };
    let GraphMatchStep::Expand {
        materialize_relationships,
        ..
    } = &program.steps[1]
    else {
        panic!("expected Expand");
    };
    assert!(!materialize_relationships);
    assert_eq!(
        program.projected_relationships.get("r"),
        Some(&BTreeSet::from(["x".to_string()]))
    );

    // Live `r`: materialize_relationships stays true and full record is kept.
    let live = project_graph_match_reads(
        make_plan(ProjectionExpression::ListFunction {
            function: hawdb_core::ListFunction::Size,
            arguments: vec![ProjectionExpression::Column("r".into())],
        }),
        &mut Vec::new(),
    );
    let PhysicalPlan::ProjectExec { input, .. } = live else {
        panic!("expected ProjectExec");
    };
    let PhysicalPlan::GraphMatchExec { program, .. } = *input else {
        panic!("expected GraphMatchExec");
    };
    let GraphMatchStep::Expand {
        materialize_relationships,
        ..
    } = &program.steps[1]
    else {
        panic!("expected Expand");
    };
    assert!(materialize_relationships);
    assert!(!program.projected_relationships.contains_key("r"));
}

#[test]
fn shortest_path_projection_mode_narrows_to_length_and_node_properties() {
    use hawdb_plan_cypher::{
        GraphMatchShortestPath, PathFunction, ShortestPathProjectionMode, ShortestPathSelection,
    };

    let make_plan = |expr: ProjectionExpression| {
        let program = GraphMatchProgram {
            imports: Vec::new(),
            introduced: vec!["a".into(), "b".into(), "p".into()],
            projected_nodes: BTreeMap::new(),
            projected_relationships: BTreeMap::new(),
            steps: vec![
                GraphMatchStep::Node(node("a", &[])),
                GraphMatchStep::Node(node("b", &[])),
                GraphMatchStep::ShortestPath(Box::new(GraphMatchShortestPath {
                    path: "p".into(),
                    source: "a".into(),
                    target: "b".into(),
                    rel_type: "KNOWS".into(),
                    direction: RelationshipDirection::Outgoing,
                    min_hops: 1,
                    max_hops: 4,
                    bounded: true,
                    selection: ShortestPathSelection::Any,
                    projection: ShortestPathProjectionMode::Full,
                })),
            ],
            predicate: None,
            predicate_steps: Vec::new(),
            edge_predicates: Vec::new(),
            optional: false,
            hash_join: None,
            id_set_conjuncts: Vec::new(),
            seeded_union: Vec::new(),
        };
        PhysicalPlan::ProjectExec {
            items: vec![Projection {
                expression: expr,
                name: "out".into(),
            }],
            input: Box::new(PhysicalPlan::GraphMatchExec {
                program,
                input: None,
            }),
        }
    };

    let mode_for = |expr: ProjectionExpression| {
        let plan = project_graph_match_reads(make_plan(expr), &mut Vec::new());
        let PhysicalPlan::ProjectExec { input, .. } = plan else {
            panic!("expected ProjectExec");
        };
        let PhysicalPlan::GraphMatchExec { program, .. } = *input else {
            panic!("expected GraphMatchExec");
        };
        let GraphMatchStep::ShortestPath(step) = &program.steps[2] else {
            panic!("expected ShortestPath");
        };
        step.projection.clone()
    };

    // length(p) -> LengthOnly.
    assert_eq!(
        mode_for(ProjectionExpression::Path {
            function: PathFunction::Length,
            column: "p".into(),
        }),
        ShortestPathProjectionMode::LengthOnly
    );

    // CASE p IS NULL WHEN true THEN -1 ELSE length(p) END -> LengthOnly.
    assert_eq!(
        mode_for(ProjectionExpression::Case {
            operand: Some(Box::new(ProjectionExpression::IsNull {
                expression: Box::new(ProjectionExpression::Column("p".into())),
                negated: false,
            })),
            branches: vec![(
                ProjectionExpression::Literal(hawdb_core::Value::Bool(true)),
                ProjectionExpression::Literal(hawdb_core::Value::Int(-1)),
            )],
            otherwise: Some(Box::new(ProjectionExpression::Path {
                function: PathFunction::Length,
                column: "p".into(),
            })),
        }),
        ShortestPathProjectionMode::LengthOnly
    );

    // properties(nodes(p), 'id') -> NodeProperties({"id"}).
    assert_eq!(
        mode_for(ProjectionExpression::Path {
            function: PathFunction::NodeProperties("id".into()),
            column: "p".into(),
        }),
        ShortestPathProjectionMode::NodeProperties(BTreeSet::from(["id".to_string()]))
    );

    // relationships(p) -> Full.
    assert_eq!(
        mode_for(ProjectionExpression::Path {
            function: PathFunction::Relationships,
            column: "p".into(),
        }),
        ShortestPathProjectionMode::Full
    );

    // Whole path variable -> Full.
    assert_eq!(
        mode_for(ProjectionExpression::Column("p".into())),
        ShortestPathProjectionMode::Full
    );
}

#[test]
fn slot_retaining_aggregates_forward_only_upper_demand_for_variable_keys() {
    use hawdb_plan_cypher::GraphGroupKeys;

    let aggregate = |graph_keys, group_keys: Vec<(&str, &str)>, items: Vec<Aggregation>| {
        PhysicalPlan::AggregateExec {
            graph_keys,
            group_keys: group_keys
                .into_iter()
                .map(|(expr, name)| Projection {
                    expression: variable(expr),
                    name: name.into(),
                })
                .collect(),
            items,
            input: Box::new(chain(None)),
        }
    };
    let count_c = Aggregation {
        function: AggregateFunction::Count,
        target: AggregateTarget::Variable("c".into()),
        distinct: false,
        name: "cnt".into(),
    };

    // `WITH DISTINCT b` with identity-only downstream use projects `b` to `{}`.
    let distinct_identity = project(
        vec![ProjectionExpression::Id {
            variable: "b".into(),
        }],
        aggregate(GraphGroupKeys::DistinctSlots, vec![("b", "b")], Vec::new()),
    );
    assert_eq!(
        analyzed(distinct_identity),
        vec![expected(&[("a", &["id"]), ("b", &[]), ("c", &[])])]
    );

    // `WITH b, count(c) AS cnt` reading `b.name` projects `b` to `{name}` and `c` to `{}`.
    let slot_property = project(
        vec![
            property("b", "name"),
            ProjectionExpression::Column("cnt".into()),
        ],
        aggregate(
            GraphGroupKeys::Slots,
            vec![("b", "b")],
            vec![count_c.clone()],
        ),
    );
    assert_eq!(
        analyzed(slot_property),
        vec![expected(&[("a", &["id"]), ("b", &["name"]), ("c", &[])])]
    );

    // Returning the whole node still reads every property of `b`.
    for graph_keys in [GraphGroupKeys::Slots, GraphGroupKeys::DistinctSlots] {
        let whole = project(
            vec![variable("b")],
            aggregate(graph_keys, vec![("b", "b")], Vec::new()),
        );
        assert_eq!(
            analyzed(whole),
            vec![expected(&[("a", &["id"]), ("c", &[])])]
        );
    }

    // Swapped/renamed keys must not leak upper demand across names.
    let swapped = project(
        vec![property("a", "name"), property("b", "age")],
        aggregate(
            GraphGroupKeys::Slots,
            vec![("a", "b"), ("b", "a")],
            Vec::new(),
        ),
    );
    assert_eq!(
        analyzed(swapped),
        vec![expected(&[
            ("a", &["age", "id"]),
            ("b", &["name"]),
            ("c", &[])
        ])]
    );

    // `GraphGroupKeys::Values` outputs entity maps and must read whole records.
    let values = project(
        vec![property("b", "name")],
        aggregate(GraphGroupKeys::Values, vec![("b", "b")], vec![count_c]),
    );
    assert_eq!(
        analyzed(values),
        vec![expected(&[("a", &["id"]), ("c", &[])])]
    );

    // `DistinctExec` directly above `AggregateExec(Slots)` stays conservative.
    let under_distinct = project(
        vec![property("b", "name")],
        PhysicalPlan::DistinctExec {
            input: Box::new(aggregate(
                GraphGroupKeys::Slots,
                vec![("b", "b")],
                Vec::new(),
            )),
        },
    );
    assert_eq!(
        analyzed(under_distinct),
        vec![expected(&[("a", &["id"]), ("c", &[])])]
    );

    // `AdjacencyExpandExec` above `WITH DISTINCT b` forwards identity-only
    // demand on `b` through the slot-retaining aggregate to `GraphMatchExec`.
    let under_expand = project(
        vec![property("g", "id")],
        PhysicalPlan::AdjacencyExpandExec {
            source_variable: "b".into(),
            source_label: String::new(),
            rel_variable: Some("r2".into()),
            rel_type: "R".into(),
            rel_properties: BTreeMap::new(),
            direction: RelationshipDirection::Outgoing,
            target_variable: "g".into(),
            target_label: String::new(),
            min_hops: 1,
            max_hops: 1,
            optional: false,
            graph_budget: None,
            input: Box::new(aggregate(
                GraphGroupKeys::DistinctSlots,
                vec![("b", "b")],
                Vec::new(),
            )),
        },
    );
    assert_eq!(
        analyzed(under_expand),
        vec![expected(&[("a", &["id"]), ("b", &[]), ("c", &[])])]
    );
}

#[test]
fn comparison_only_collect_rewrites_to_identity_when_same_kind_and_never_exposed() {
    let collect_b = |distinct| PhysicalPlan::AggregateExec {
        graph_keys: Default::default(),
        group_keys: Vec::new(),
        items: vec![Aggregation {
            function: AggregateFunction::Collect,
            target: AggregateTarget::Variable("b".into()),
            distinct,
            name: "bs".into(),
        }],
        input: Box::new(chain(None)),
    };
    let in_bs = |var: &str| ProjectionExpression::Binary {
        left: Box::new(variable(var)),
        op: ScalarBinaryOp::In,
        right: Box::new(ProjectionExpression::Column("bs".into())),
    };
    let outer_match = |pred: Option<Predicate>, input: PhysicalPlan| PhysicalPlan::GraphMatchExec {
        program: GraphMatchProgram {
            imports: Vec::new(),
            introduced: vec!["x".into(), "y".into()],
            projected_nodes: BTreeMap::new(),
            projected_relationships: BTreeMap::new(),
            predicate_steps: Vec::new(),
            edge_predicates: Vec::new(),
            steps: vec![
                GraphMatchStep::Node(node("x", &[])),
                expand("x", None, node("y", &[])),
            ],
            predicate: pred,
            optional: false,
            hash_join: None,
            id_set_conjuncts: Vec::new(),
            seeded_union: Vec::new(),
        },
        input: Some(Box::new(input)),
    };

    // 1. `WITH collect(b) AS bs MATCH (x)-[:R]->(y) WHERE y IN bs RETURN y.id`
    // rewrites both sides to `id(...)` and projects `b` to `{}`.
    let pred = Predicate::ExpressionEq {
        expression: in_bs("y"),
        value: ProjectionExpression::Literal(Value::Bool(true)),
    };
    let plan = project_graph_match_reads(
        project(
            vec![property("y", "id")],
            outer_match(Some(pred), collect_b(false)),
        ),
        &mut Vec::new(),
    );
    assert_eq!(
        projections(&plan),
        vec![
            expected(&[("x", &[]), ("y", &["id"])]),
            expected(&[("a", &["id"]), ("b", &[]), ("c", &[])]),
        ]
    );
    let PhysicalPlan::ProjectExec { input: m, .. } = &plan else {
        panic!("expected ProjectExec");
    };
    let PhysicalPlan::GraphMatchExec {
        program,
        input: agg,
    } = m.as_ref()
    else {
        panic!("expected outer GraphMatchExec");
    };
    assert!(matches!(
        &program.predicate,
        Some(Predicate::ExpressionEq {
            expression: ProjectionExpression::Binary { left, op: ScalarBinaryOp::In, right },
            ..
        }) if matches!(left.as_ref(), ProjectionExpression::Id { variable } if variable == "y")
            && matches!(right.as_ref(), ProjectionExpression::Column(c) if c == "bs")
    ));
    let PhysicalPlan::AggregateExec { items, .. } = agg.as_deref().unwrap() else {
        panic!("expected AggregateExec");
    };
    assert!(matches!(
        &items[0].target,
        AggregateTarget::Expression(ProjectionExpression::Id { variable }) if variable == "b"
    ));

    // 2. `WITH c, collect(DISTINCT b) AS bs RETURN c IN bs` rewrites and keeps `distinct = true`.
    let collect_b_with_key = |key_var: &str, distinct: bool| PhysicalPlan::AggregateExec {
        graph_keys: hawdb_plan_cypher::GraphGroupKeys::Slots,
        group_keys: vec![Projection {
            expression: variable(key_var),
            name: key_var.into(),
        }],
        items: vec![Aggregation {
            function: AggregateFunction::Collect,
            target: AggregateTarget::Variable("b".into()),
            distinct,
            name: "bs".into(),
        }],
        input: Box::new(chain(None)),
    };
    let distinct_plan = project_graph_match_reads(
        project(vec![in_bs("c")], collect_b_with_key("c", true)),
        &mut Vec::new(),
    );
    assert_eq!(
        projections(&distinct_plan),
        vec![expected(&[("a", &["id"]), ("b", &[]), ("c", &[])])]
    );
    let PhysicalPlan::ProjectExec { input: agg, .. } = &distinct_plan else {
        panic!("expected ProjectExec");
    };
    let PhysicalPlan::AggregateExec { items, .. } = agg.as_ref() else {
        panic!("expected AggregateExec");
    };
    assert!(items[0].distinct);
    assert!(matches!(
        &items[0].target,
        AggregateTarget::Expression(ProjectionExpression::Id { variable }) if variable == "b"
    ));

    // 3. Disqualified cases must NOT rewrite (`b` stays Whole / omitted from `projected_nodes`):
    //    (a) `bs` returned alongside `c IN bs`
    let also_returned = project_graph_match_reads(
        project(
            vec![in_bs("c"), ProjectionExpression::Column("bs".into())],
            collect_b_with_key("c", false),
        ),
        &mut Vec::new(),
    );
    assert_eq!(
        projections(&also_returned),
        vec![expected(&[("a", &["id"])])]
    );
    //    (b) `DISTINCT` above `bs`
    let under_distinct = project_graph_match_reads(
        PhysicalPlan::DistinctExec {
            input: Box::new(project(vec![in_bs("c")], collect_b_with_key("c", false))),
        },
        &mut Vec::new(),
    );
    assert_eq!(
        projections(&under_distinct),
        vec![expected(&[("a", &["id"])])]
    );
    //    (c) Entity-kind mismatch (`r` is a Relationship, `b` is a Node)
    let kind_mismatch = project_graph_match_reads(
        project(vec![in_bs("r")], collect_b_with_key("r", false)),
        &mut Vec::new(),
    );
    assert_eq!(
        projections(&kind_mismatch),
        vec![expected(&[("a", &["id"]), ("c", &[])])]
    );
}
