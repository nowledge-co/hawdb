// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

use super::*;
use hawdb_core::{RelationshipDirection, Value};
use hawdb_plan_cypher::{
    AggregateFunction, AggregateTarget, Aggregation, NodeProjectionAccess, Predicate, Projection,
    ProjectionExpression,
};
use hawdb_storage_contracts::RelId;

fn nz(bytes: usize) -> NonZeroUsize {
    NonZeroUsize::new(bytes).unwrap()
}

fn run_plan(
    plan: &PhysicalPlan,
    catalog: &Catalog,
    store: &dyn crate::store::GraphExecutionRead,
    memory: &ExecutionMemoryConfig,
    ledger: &QueryMemoryLedger,
    emit: &mut dyn FnMut(BindingBatch) -> Result<BatchControl>,
) -> Result<BatchControl> {
    let parameters = BTreeMap::new();
    let mut external = NoExternalReadOperator;
    let external = BatchExternalReadAdapter::new(&mut external);
    execute_binding_batches(
        plan,
        BatchReadContext {
            catalog,
            store,
            memory,
            memory_ledger: ledger,
            parameters: &parameters,
            external: &external,
            observer: &QueryExecutionObserver::new(plan),
            host_scorer: None,
            task_context: None,
        },
        ExecutionLimit::unlimited(),
        emit,
    )
}

fn collect_rows(
    plan: &PhysicalPlan,
    catalog: &Catalog,
    store: &dyn crate::store::GraphExecutionRead,
    memory: &ExecutionMemoryConfig,
) -> (Vec<Binding>, Vec<usize>) {
    let ledger = QueryMemoryLedger::new(memory.query_memory_bytes);
    let mut rows = Vec::new();
    let mut batch_sizes = Vec::new();
    run_plan(plan, catalog, store, memory, &ledger, &mut |batch| {
        batch_sizes.push(batch.len());
        rows.extend(batch);
        Ok(BatchControl::Continue)
    })
    .unwrap();
    assert_eq!(ledger.snapshot().used_bytes, 0);
    (rows, batch_sizes)
}

#[test]
fn filter_over_node_projection_scan_preserves_batching_and_releases_rejected_grants() {
    let mut catalog = Catalog::default();
    let label = catalog.get_or_create_label("Memory");
    let count = 65usize;
    let store = store::ReadFixture {
        nodes: (0..count)
            .map(|id| NodeRecord {
                id: NodeId(id as u64),
                labels: [label].into_iter().collect(),
                properties: BTreeMap::from([
                    ("id".into(), Value::Int(id as i64)),
                    (
                        "body".into(),
                        Value::String(if id % 2 == 0 {
                            "kept".repeat(8)
                        } else {
                            "drop".repeat(256)
                        }),
                    ),
                ]),
            })
            .collect(),
        ..Default::default()
    };
    let memory = ExecutionMemoryConfig {
        query_memory_bytes: nz(4 * 1024 * 1024),
        blocking_operator_bytes: nz(1024 * 1024),
        batch_payload_bytes: nz(64 * 1024),
        batch_rows: nz(16),
        ..Default::default()
    };
    let plan = PhysicalPlan::FilterExec {
        predicate: Predicate::ExpressionIn {
            expression: ProjectionExpression::Column("id".into()),
            values: (0..count)
                .filter(|id| id % 2 == 0)
                .map(|id| Value::Int(id as i64))
                .collect(),
        },
        input: Box::new(PhysicalPlan::NodeProjectionScanExec {
            variable: "n".into(),
            label: "Memory".into(),
            access: NodeProjectionAccess::LabelScan,
            required_properties: vec!["id".into(), "body".into()],
            predicate: None,
            items: vec![
                Projection {
                    name: "id".into(),
                    expression: ProjectionExpression::Property {
                        variable: "n".into(),
                        property: "id".into(),
                    },
                },
                Projection {
                    name: "body".into(),
                    expression: ProjectionExpression::Property {
                        variable: "n".into(),
                        property: "body".into(),
                    },
                },
            ],
        }),
    };
    let (rows, batch_sizes) = collect_rows(&plan, &catalog, &store, &memory);
    assert_eq!(rows.len(), 33);
    assert_eq!(batch_sizes, vec![16, 16, 1]);
    let ids: Vec<i64> = rows
        .iter()
        .map(|row| match row.values.get("id") {
            Some(Value::Int(v)) => *v,
            other => panic!("unexpected id value: {other:?}"),
        })
        .collect();
    assert_eq!(
        ids,
        (0..count)
            .filter(|id| id % 2 == 0)
            .map(|id| id as i64)
            .collect::<Vec<_>>()
    );
}

#[test]
fn project_unique_fast_path_handles_aliases_literals_and_duplicate_output_fallback() {
    let mut catalog = Catalog::default();
    let label = catalog.get_or_create_label("Item");
    let store = store::ReadFixture {
        nodes: (0..6)
            .map(|id| NodeRecord {
                id: NodeId(id),
                labels: [label].into_iter().collect(),
                properties: BTreeMap::from([
                    ("id".into(), Value::Int(id as i64)),
                    ("tag".into(), Value::String(format!("tag-{id}"))),
                ]),
            })
            .collect(),
        ..Default::default()
    };
    let memory = ExecutionMemoryConfig::default();

    let inner = PhysicalPlan::ProjectExec {
        items: vec![
            Projection {
                name: "tag".into(),
                expression: ProjectionExpression::Property {
                    variable: "n".into(),
                    property: "tag".into(),
                },
            },
            Projection {
                name: "id".into(),
                expression: ProjectionExpression::Property {
                    variable: "n".into(),
                    property: "id".into(),
                },
            },
        ],
        input: Box::new(PhysicalPlan::SeqNodeScan {
            variable: "n".into(),
            label: "Item".into(),
        }),
    };
    let outer_unique = PhysicalPlan::ProjectExec {
        items: vec![
            Projection {
                name: "tag_a".into(),
                expression: ProjectionExpression::Column("tag".into()),
            },
            Projection {
                name: "tag_b".into(),
                expression: ProjectionExpression::Column("tag".into()),
            },
            Projection {
                name: "const_label".into(),
                expression: ProjectionExpression::Literal(Value::String("fixed".into())),
            },
            Projection {
                name: "id_copy".into(),
                expression: ProjectionExpression::Column("id".into()),
            },
        ],
        input: Box::new(inner.clone()),
    };
    let (rows, _) = collect_rows(&outer_unique, &catalog, &store, &memory);
    assert_eq!(rows.len(), 6);
    for (idx, row) in rows.iter().enumerate() {
        let expected_tag = Value::String(format!("tag-{idx}"));
        assert_eq!(row.values.get("tag_a"), Some(&expected_tag));
        assert_eq!(row.values.get("tag_b"), Some(&expected_tag));
        assert_eq!(
            row.values.get("const_label"),
            Some(&Value::String("fixed".into()))
        );
        assert_eq!(row.values.get("id_copy"), Some(&Value::Int(idx as i64)));
    }

    let outer_dup = PhysicalPlan::ProjectExec {
        items: vec![
            Projection {
                name: "dup".into(),
                expression: ProjectionExpression::Column("tag".into()),
            },
            Projection {
                name: "dup".into(),
                expression: ProjectionExpression::Column("id".into()),
            },
        ],
        input: Box::new(inner),
    };
    let (dup_rows, _) = collect_rows(&outer_dup, &catalog, &store, &memory);
    assert_eq!(dup_rows.len(), 6);
    for (idx, row) in dup_rows.iter().enumerate() {
        assert_eq!(
            row.values.get("dup"),
            Some(&Value::String(format!("tag-{idx}")))
        );
        assert_eq!(row.values.get("dup#2"), Some(&Value::Int(idx as i64)));
    }
}

#[test]
fn partial_aggregate_in_place_fixed_and_variable_states_match_expected() {
    let mut catalog = Catalog::default();
    let label = catalog.get_or_create_label("Metric");
    let store = store::ReadFixture {
        nodes: (0..120)
            .map(|id| {
                let mut properties = BTreeMap::from([
                    ("bucket".into(), Value::Int((id % 5) as i64)),
                    ("score".into(), Value::Int(id as i64)),
                ]);
                if id % 3 != 0 {
                    properties.insert("label".into(), Value::String(format!("v-{id:03}")));
                }
                NodeRecord {
                    id: NodeId(id),
                    labels: [label].into_iter().collect(),
                    properties,
                }
            })
            .collect(),
        ..Default::default()
    };
    let memory = ExecutionMemoryConfig::default();

    let fixed_plan = PhysicalPlan::AggregateExec {
        graph_keys: Default::default(),
        group_keys: vec![Projection {
            name: "bucket".into(),
            expression: ProjectionExpression::Property {
                variable: "m".into(),
                property: "bucket".into(),
            },
        }],
        items: vec![
            Aggregation {
                name: "cnt".into(),
                function: AggregateFunction::Count,
                target: AggregateTarget::All,
                distinct: false,
            },
            Aggregation {
                name: "sum_score".into(),
                function: AggregateFunction::Sum,
                target: AggregateTarget::Property {
                    variable: "m".into(),
                    property: "score".into(),
                },
                distinct: false,
            },
            Aggregation {
                name: "avg_score".into(),
                function: AggregateFunction::Avg,
                target: AggregateTarget::Property {
                    variable: "m".into(),
                    property: "score".into(),
                },
                distinct: false,
            },
        ],
        input: Box::new(PhysicalPlan::SeqNodeScan {
            variable: "m".into(),
            label: "Metric".into(),
        }),
    };
    let (fixed_rows, _) = collect_rows(&fixed_plan, &catalog, &store, &memory);
    assert_eq!(fixed_rows.len(), 5);
    for row in &fixed_rows {
        let Some(&Value::Int(bucket)) = row.values.get("bucket") else {
            panic!("expected int bucket");
        };
        let expected_sum: i64 = (0..120i64).filter(|v| v % 5 == bucket).sum();
        assert_eq!(row.values.get("cnt"), Some(&Value::Int(24)));
        assert_eq!(row.values.get("sum_score"), Some(&Value::Int(expected_sum)));
        let Some(&Value::Float(avg)) = row.values.get("avg_score") else {
            panic!("expected float avg");
        };
        assert!((avg - (expected_sum as f64 / 24.0)).abs() < 1e-9);
    }

    let mixed_plan = PhysicalPlan::AggregateExec {
        graph_keys: Default::default(),
        group_keys: vec![Projection {
            name: "bucket".into(),
            expression: ProjectionExpression::Property {
                variable: "m".into(),
                property: "bucket".into(),
            },
        }],
        items: vec![
            Aggregation {
                name: "cnt".into(),
                function: AggregateFunction::Count,
                target: AggregateTarget::Property {
                    variable: "m".into(),
                    property: "label".into(),
                },
                distinct: false,
            },
            Aggregation {
                name: "min_label".into(),
                function: AggregateFunction::Min,
                target: AggregateTarget::Property {
                    variable: "m".into(),
                    property: "label".into(),
                },
                distinct: false,
            },
            Aggregation {
                name: "max_label".into(),
                function: AggregateFunction::Max,
                target: AggregateTarget::Property {
                    variable: "m".into(),
                    property: "label".into(),
                },
                distinct: false,
            },
        ],
        input: Box::new(PhysicalPlan::SeqNodeScan {
            variable: "m".into(),
            label: "Metric".into(),
        }),
    };
    let (mixed_rows, _) = collect_rows(&mixed_plan, &catalog, &store, &memory);
    assert_eq!(mixed_rows.len(), 5);
    for row in &mixed_rows {
        let Some(&Value::Int(bucket)) = row.values.get("bucket") else {
            panic!("expected int bucket");
        };
        let mut labels: Vec<String> = (0..120i64)
            .filter(|v| v % 5 == bucket && v % 3 != 0)
            .map(|v| format!("v-{v:03}"))
            .collect();
        labels.sort();
        assert_eq!(
            row.values.get("cnt"),
            Some(&Value::Int(labels.len() as i64))
        );
        assert_eq!(
            row.values.get("min_label"),
            Some(&Value::String(labels.first().unwrap().clone()))
        );
        assert_eq!(
            row.values.get("max_label"),
            Some(&Value::String(labels.last().unwrap().clone()))
        );
    }
}

#[test]
fn distinct_preserves_producer_order_with_borrowed_duplicate_probing() {
    let mut catalog = Catalog::default();
    let label = catalog.get_or_create_label("Event");
    let sequence = [7i64, 2, 7, 9, 2, 1, 9, 7, 4, 1, 2, 4, 8];
    let store = store::ReadFixture {
        nodes: sequence
            .iter()
            .enumerate()
            .map(|(idx, &key)| NodeRecord {
                id: NodeId(idx as u64),
                labels: [label].into_iter().collect(),
                properties: BTreeMap::from([
                    ("k".into(), Value::Int(key)),
                    ("payload".into(), Value::String(format!("p-{key}"))),
                ]),
            })
            .collect(),
        ..Default::default()
    };
    let memory = ExecutionMemoryConfig::default();
    let plan = PhysicalPlan::DistinctExec {
        input: Box::new(PhysicalPlan::ProjectExec {
            items: vec![
                Projection {
                    name: "k".into(),
                    expression: ProjectionExpression::Property {
                        variable: "e".into(),
                        property: "k".into(),
                    },
                },
                Projection {
                    name: "payload".into(),
                    expression: ProjectionExpression::Property {
                        variable: "e".into(),
                        property: "payload".into(),
                    },
                },
            ],
            input: Box::new(PhysicalPlan::SeqNodeScan {
                variable: "e".into(),
                label: "Event".into(),
            }),
        }),
    };
    let (rows, _) = collect_rows(&plan, &catalog, &store, &memory);
    let keys: Vec<i64> = rows
        .iter()
        .map(|row| match row.values.get("k") {
            Some(Value::Int(v)) => *v,
            other => panic!("unexpected value: {other:?}"),
        })
        .collect();
    assert_eq!(keys, vec![7, 2, 9, 1, 4, 8]);
}

#[test]
fn prepared_predicate_in_set_contains_lower_and_relationship_exists_semantics() {
    let mut catalog = Catalog::default();
    let memory_label = catalog.get_or_create_label("Memory");
    let topic_label = catalog.get_or_create_label("Topic");
    let rel_type = catalog.get_or_create_rel_type("ABOUT");

    let store = store::ReadFixture {
        nodes: vec![
            NodeRecord {
                id: NodeId(0),
                labels: [memory_label].into_iter().collect(),
                properties: BTreeMap::from([
                    ("code".into(), Value::Int(12)),
                    (
                        "tags".into(),
                        Value::List(vec![
                            Value::String("RustLang".into()),
                            Value::String("Über-Fast".into()),
                        ]),
                    ),
                ]),
            },
            NodeRecord {
                id: NodeId(1),
                labels: [memory_label].into_iter().collect(),
                properties: BTreeMap::from([
                    ("code".into(), Value::Int(999)),
                    (
                        "tags".into(),
                        Value::List(vec![Value::String("Other".into())]),
                    ),
                ]),
            },
            NodeRecord {
                id: NodeId(2),
                labels: [topic_label].into_iter().collect(),
                properties: BTreeMap::from([("code".into(), Value::Int(100))]),
            },
        ],
        relationships: vec![hawdb_storage_contracts::RelRecord {
            id: RelId(0),
            source: NodeId(0),
            target: NodeId(2),
            rel_type,
            properties: BTreeMap::new(),
        }],
        ..Default::default()
    };
    let memory = ExecutionMemoryConfig::default();

    let mut in_values: Vec<Value> = (1..=16).map(Value::Int).collect();
    in_values.push(Value::Null);
    let predicate = Predicate::And(vec![
        Predicate::PropertyIn {
            variable: "n".into(),
            property: "code".into(),
            values: in_values.clone(),
        },
        Predicate::PropertyListContainsLower {
            variable: "n".into(),
            property: "tags".into(),
            value: "rustlang".into(),
        },
        Predicate::PropertyListContainsLower {
            variable: "n".into(),
            property: "tags".into(),
            value: "über-fast".into(),
        },
        Predicate::RelationshipExists {
            variable: "n".into(),
            rel_type: "ABOUT".into(),
            direction: RelationshipDirection::Outgoing,
            target_label: "Topic".into(),
        },
    ]);
    let plan = PhysicalPlan::FilterExec {
        predicate,
        input: Box::new(PhysicalPlan::SeqNodeScan {
            variable: "n".into(),
            label: "Memory".into(),
        }),
    };
    let (rows, _) = collect_rows(&plan, &catalog, &store, &memory);
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].nodes["n"].id, NodeId(0));

    let not_in_with_null = PhysicalPlan::FilterExec {
        predicate: Predicate::Not(Box::new(Predicate::PropertyIn {
            variable: "n".into(),
            property: "code".into(),
            values: in_values,
        })),
        input: Box::new(PhysicalPlan::SeqNodeScan {
            variable: "n".into(),
            label: "Memory".into(),
        }),
    };
    let (not_in_rows, _) = collect_rows(&not_in_with_null, &catalog, &store, &memory);
    assert!(not_in_rows.is_empty());

    let eq_plan = PhysicalPlan::FilterExec {
        predicate: Predicate::PropertyEq {
            variable: "n".into(),
            property: "code".into(),
            value: Value::Int(999),
        },
        input: Box::new(PhysicalPlan::SeqNodeScan {
            variable: "n".into(),
            label: "Memory".into(),
        }),
    };
    let (eq_rows, _) = collect_rows(&eq_plan, &catalog, &store, &memory);
    assert_eq!(eq_rows.len(), 1);
    assert_eq!(eq_rows[0].nodes["n"].id, NodeId(1));
}

#[test]
fn prepared_predicate_in_set_accounts_or_declines_variable_width_lists_with_nulls() {
    use crate::expression::PreparedPredicate;
    use crate::QueryMemoryClass;

    let mut catalog = Catalog::default();
    let label = catalog.get_or_create_label("Item");
    let mut string_values: Vec<Value> = (0..64)
        .map(|i| Value::String(format!("payload-{i:04}-{}", "z".repeat(128))))
        .collect();
    string_values.push(Value::Null);
    let hit_string = string_values[17].clone();
    let miss_string = Value::String(format!("missing-{}", "q".repeat(128)));

    let mut bytes_values: Vec<Value> = (0..64)
        .map(|i| Value::Binary(vec![(i as u8).wrapping_add(1); 128]))
        .collect();
    bytes_values.push(Value::Null);
    let hit_bytes = bytes_values[23].clone();
    let miss_bytes = Value::Binary(vec![255u8; 128]);

    let store = store::ReadFixture {
        nodes: vec![
            NodeRecord {
                id: NodeId(0),
                labels: [label].into_iter().collect(),
                properties: BTreeMap::from([
                    ("s".into(), hit_string.clone()),
                    ("b".into(), hit_bytes.clone()),
                ]),
            },
            NodeRecord {
                id: NodeId(1),
                labels: [label].into_iter().collect(),
                properties: BTreeMap::from([
                    ("s".into(), miss_string.clone()),
                    ("b".into(), miss_bytes.clone()),
                ]),
            },
            NodeRecord {
                id: NodeId(2),
                labels: [label].into_iter().collect(),
                properties: BTreeMap::from([("s".into(), Value::Null), ("b".into(), Value::Null)]),
            },
        ],
        ..Default::default()
    };

    for (prop, values) in [("s", string_values), ("b", bytes_values)] {
        let in_pred = Predicate::PropertyIn {
            variable: "n".into(),
            property: prop.into(),
            values: values.clone(),
        };
        let not_in_pred = Predicate::Not(Box::new(in_pred.clone()));
        let in_without_null = Predicate::PropertyIn {
            variable: "n".into(),
            property: prop.into(),
            values: values
                .iter()
                .filter(|v| *v != &Value::Null)
                .cloned()
                .collect(),
        };
        let not_in_without_null = Predicate::Not(Box::new(in_without_null));

        // 1. Without a memory account, hash-set compilation is declined.
        let unbudgeted = PreparedPredicate::new(&in_pred, &catalog);
        assert_eq!(unbudgeted.compiled_in_set_count(), 0);

        // 2. Under a tiny budget, hash-set compilation is declined without
        // charging the ledger and falls back to linear IN evaluation.
        let tiny_ledger = QueryMemoryLedger::new(nz(256));
        let tiny_account = tiny_ledger.account(QueryMemoryClass::BlockingState, "in", nz(256));
        let fallback =
            PreparedPredicate::with_memory_account(&in_pred, &catalog, Some(&tiny_account));
        assert_eq!(fallback.compiled_in_set_count(), 0);
        assert_eq!(tiny_ledger.snapshot().used_bytes, 0);
        assert_eq!(tiny_ledger.snapshot().peak_bytes, 0);

        // 3. Under sufficient budget, the hash set is compiled, charged while
        // live, and released on drop.
        let ample_ledger = QueryMemoryLedger::new(nz(64 * 1024));
        let ample_account =
            ample_ledger.account(QueryMemoryClass::BlockingState, "in", nz(64 * 1024));
        let compiled =
            PreparedPredicate::with_memory_account(&in_pred, &catalog, Some(&ample_account));
        assert_eq!(compiled.compiled_in_set_count(), 1);
        assert!(ample_ledger.snapshot().used_bytes > 0);

        // Verify identical three-valued semantics across unbudgeted, fallback,
        // and compiled paths.
        let observer = QueryExecutionObserver::default();
        let eval_all = |prepared: &PreparedPredicate<'_>| -> Vec<bool> {
            store
                .nodes
                .iter()
                .map(|node| {
                    let binding = Binding {
                        values: BTreeMap::new(),
                        nodes: BTreeMap::from([("n".into(), node.clone())]).into(),
                        relationships: BTreeMap::new().into(),
                    };
                    prepared
                        .evaluate_with_context(
                            &catalog,
                            &store,
                            &binding,
                            &observer,
                            crate::store::AdjacencyReadMemory {
                                budget_bytes: 4096,
                                account: None,
                            },
                            None,
                        )
                        .unwrap()
                })
                .collect()
        };
        assert_eq!(eval_all(&unbudgeted), vec![true, false, false]);
        assert_eq!(eval_all(&fallback), vec![true, false, false]);
        assert_eq!(eval_all(&compiled), vec![true, false, false]);
        drop(compiled);
        assert_eq!(ample_ledger.snapshot().used_bytes, 0);

        // Verify NOT IN with NULL in list (miss -> UNKNOWN -> false) and
        // without NULL in list (miss -> true, null -> UNKNOWN -> false) under
        // both fallback (tight blocking_operator_bytes) and compiled execution.
        let tight_memory = ExecutionMemoryConfig {
            query_memory_bytes: nz(64 * 1024),
            blocking_operator_bytes: nz(256),
            batch_payload_bytes: nz(16 * 1024),
            batch_rows: nz(16),
            ..Default::default()
        };
        let ample_memory = ExecutionMemoryConfig::default();

        for memory in [&tight_memory, &ample_memory] {
            let plan_in = PhysicalPlan::FilterExec {
                predicate: in_pred.clone(),
                input: Box::new(PhysicalPlan::SeqNodeScan {
                    variable: "n".into(),
                    label: "Item".into(),
                }),
            };
            let (rows, _) = collect_rows(&plan_in, &catalog, &store, memory);
            assert_eq!(rows.len(), 1);
            assert_eq!(rows[0].nodes["n"].id, NodeId(0));

            let plan_not_in_null = PhysicalPlan::FilterExec {
                predicate: not_in_pred.clone(),
                input: Box::new(PhysicalPlan::SeqNodeScan {
                    variable: "n".into(),
                    label: "Item".into(),
                }),
            };
            let (rows, _) = collect_rows(&plan_not_in_null, &catalog, &store, memory);
            assert!(rows.is_empty());

            let plan_not_in_no_null = PhysicalPlan::FilterExec {
                predicate: not_in_without_null.clone(),
                input: Box::new(PhysicalPlan::SeqNodeScan {
                    variable: "n".into(),
                    label: "Item".into(),
                }),
            };
            let (rows, _) = collect_rows(&plan_not_in_no_null, &catalog, &store, memory);
            assert_eq!(rows.len(), 1);
            assert_eq!(rows[0].nodes["n"].id, NodeId(1));

            // Empty scan under tiny budget must succeed with zero leaked usage
            // and never exceed the ledger budget.
            let empty_store = store::ReadFixture::default();
            let ledger = QueryMemoryLedger::new(memory.query_memory_bytes);
            run_plan(
                &plan_in,
                &catalog,
                &empty_store,
                memory,
                &ledger,
                &mut |_| Ok(BatchControl::Continue),
            )
            .unwrap();
            assert_eq!(ledger.snapshot().used_bytes, 0);
            assert!(ledger.snapshot().peak_bytes <= memory.query_memory_bytes.get());
        }
    }
}
