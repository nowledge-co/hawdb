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

#[test]
fn columnar_simd_filters_and_ascii_contains_preserve_float_null_and_case_semantics() {
    use hawdb_core::{PropertyType, TableKind};
    use hawdb_plan_cypher::ComparisonOp;

    let mut catalog = Catalog::default();
    let label = catalog.get_or_create_label("Item");
    let item_table = catalog.get_or_create_table(TableKind::Node, "Item");
    catalog.get_or_create_property(item_table, "score", PropertyType::Int, true);
    catalog.get_or_create_property(item_table, "weight", PropertyType::Float, true);

    // 300 nodes (> 4 SIMD 64-row blocks + tail) covering NULLs, -0.0, +0.0,
    // ±inf, NaN, and long mixed-case ASCII + Unicode tags.
    let total_rows = 300usize;
    let mut nodes = Vec::with_capacity(total_rows);
    for i in 0..total_rows {
        let mut props = BTreeMap::new();
        if i % 7 != 0 {
            props.insert("score".to_string(), Value::Int(i as i64));
        }
        let weight = match i {
            0 => None,
            1 => Some(f64::NEG_INFINITY),
            2 => Some(-0.0),
            3 => Some(0.0),
            4 => Some(f64::INFINITY),
            5 => Some(f64::NAN),
            _ if i % 9 == 0 => None,
            _ => Some((i as f64) * 0.5),
        };
        if let Some(w) = weight {
            props.insert("weight".to_string(), Value::Float(w));
        }
        let tag = if i % 10 == 0 {
            format!("Prefix-Block-Alpha-HawDB_Search_Token-Row-{i:04}-Suffix")
        } else if i % 15 == 1 {
            format!("Über-Fast-Unicode-Row-{i:04}")
        } else {
            format!("Ordinary-Long-Document-Without-Target-Key-Row-{i:04}-Tail")
        };
        props.insert("tags".to_string(), Value::List(vec![Value::String(tag)]));
        nodes.push(NodeRecord {
            id: NodeId(i as u64),
            labels: [label].into_iter().collect(),
            properties: props,
        });
    }
    let store = store::ReadFixture {
        nodes,
        allow_borrowed_scan: true,
        ..Default::default()
    };

    let memory = ExecutionMemoryConfig::default();
    let run_query = |plan: &PhysicalPlan| -> Vec<(i64, Value)> {
        let (rows, _) = collect_rows(plan, &catalog, &store, &memory);
        rows.into_iter()
            .map(|row| {
                let id = match row.values.get("id") {
                    Some(Value::Int(v)) => *v,
                    other => panic!("expected int id, got {other:?}"),
                };
                let val = row.values.get("v").cloned().unwrap_or(Value::Null);
                (id, val)
            })
            .collect()
    };

    let project_numeric = |prop: &str, predicate: Predicate| PhysicalPlan::ProjectExec {
        items: vec![
            Projection {
                name: "id".into(),
                expression: ProjectionExpression::Id {
                    variable: "n".into(),
                },
            },
            Projection {
                name: "v".into(),
                expression: ProjectionExpression::Property {
                    variable: "n".into(),
                    property: prop.into(),
                },
            },
        ],
        input: Box::new(PhysicalPlan::FilterExec {
            predicate,
            input: Box::new(PhysicalPlan::SeqNodeScan {
                variable: "n".into(),
                label: "Item".into(),
            }),
        }),
    };

    // 1. Int empty (0%), sparse (5%), dense (50%) with NULL exclusion through NumericFragment.
    let empty_int_plan = project_numeric(
        "score",
        Predicate::PropertyCompare {
            variable: "n".into(),
            property: "score".into(),
            op: ComparisonOp::Lt,
            value: Value::Int(-1),
        },
    );
    assert!(
        crate::numeric::try_prepare_retained_numeric_plan(&empty_int_plan, &catalog).is_some(),
        "int filter plan must execute through columnar NumericFragment"
    );
    assert!(run_query(&empty_int_plan).is_empty());

    let sparse_int_plan = project_numeric(
        "score",
        Predicate::PropertyCompare {
            variable: "n".into(),
            property: "score".into(),
            op: ComparisonOp::Lt,
            value: Value::Int(15),
        },
    );
    assert!(
        crate::numeric::try_prepare_retained_numeric_plan(&sparse_int_plan, &catalog).is_some()
    );
    let sparse_int = run_query(&sparse_int_plan);
    let expected_sparse_int: Vec<i64> = (0..15).filter(|i| i % 7 != 0).collect();
    assert_eq!(
        sparse_int.iter().map(|(id, _)| *id).collect::<Vec<_>>(),
        expected_sparse_int
    );

    let dense_int_plan = project_numeric(
        "score",
        Predicate::PropertyCompare {
            variable: "n".into(),
            property: "score".into(),
            op: ComparisonOp::Gte,
            value: Value::Int(150),
        },
    );
    assert!(crate::numeric::try_prepare_retained_numeric_plan(&dense_int_plan, &catalog).is_some());
    let dense_int = run_query(&dense_int_plan);
    let expected_dense_int: Vec<i64> = (150..total_rows as i64).filter(|i| i % 7 != 0).collect();
    assert_eq!(
        dense_int.iter().map(|(id, _)| *id).collect::<Vec<_>>(),
        expected_dense_int
    );

    // 2. Float selection with NULLs, -0.0, +0.0, ±inf, and NaN via NumericFragment.
    let neg_zero_eq_plan = project_numeric(
        "weight",
        Predicate::PropertyEq {
            variable: "n".into(),
            property: "weight".into(),
            value: Value::Float(-0.0),
        },
    );
    assert!(
        crate::numeric::try_prepare_retained_numeric_plan(&neg_zero_eq_plan, &catalog).is_some(),
        "float equality plan must execute through columnar NumericFragment"
    );
    let neg_zero_eq = run_query(&neg_zero_eq_plan);
    assert_eq!(neg_zero_eq.len(), 1);
    assert_eq!(neg_zero_eq[0].0, 2);
    assert!(matches!(
        neg_zero_eq[0].1,
        Value::Float(v) if v.to_bits() == (-0.0f64).to_bits()
    ));

    let float_lt_10_plan = project_numeric(
        "weight",
        Predicate::PropertyCompare {
            variable: "n".into(),
            property: "weight".into(),
            op: ComparisonOp::Lt,
            value: Value::Float(10.0),
        },
    );
    assert!(
        crate::numeric::try_prepare_retained_numeric_plan(&float_lt_10_plan, &catalog).is_some()
    );
    let float_lt_10 = run_query(&float_lt_10_plan);
    // Rows 1 (-inf), 2 (-0.0), 3 (+0.0), and 6..20 excluding row 9 (NULL) and row 18 (NULL).
    let expected_float_lt_10: Vec<i64> = vec![1, 2, 3, 6, 7, 8, 10, 11, 12, 13, 14, 15, 16, 17, 19];
    assert_eq!(
        float_lt_10.iter().map(|(id, _)| *id).collect::<Vec<_>>(),
        expected_float_lt_10
    );

    let float_gt_inf_plan = project_numeric(
        "weight",
        Predicate::PropertyCompare {
            variable: "n".into(),
            property: "weight".into(),
            op: ComparisonOp::Gt,
            value: Value::Float(f64::INFINITY),
        },
    );
    assert!(
        crate::numeric::try_prepare_retained_numeric_plan(&float_gt_inf_plan, &catalog).is_some()
    );
    let float_gt_inf = run_query(&float_gt_inf_plan);
    // IEEE-754 total_cmp places positive NaN strictly above +infinity.
    assert_eq!(
        float_gt_inf.iter().map(|(id, _)| *id).collect::<Vec<_>>(),
        vec![5]
    );

    // 3. ASCII case-insensitive CONTAINS match, miss, and Unicode fallback through FilterExec.
    let contains_match = run_query(&project_numeric(
        "score",
        Predicate::PropertyListContainsLower {
            variable: "n".into(),
            property: "tags".into(),
            value: "hawdb_search_token".into(),
        },
    ));
    let expected_matches: Vec<i64> = (0..total_rows as i64).step_by(10).collect();
    assert_eq!(
        contains_match.iter().map(|(id, _)| *id).collect::<Vec<_>>(),
        expected_matches
    );

    let contains_miss = run_query(&project_numeric(
        "score",
        Predicate::PropertyListContainsLower {
            variable: "n".into(),
            property: "tags".into(),
            value: "absent_sentinel_token".into(),
        },
    ));
    assert!(contains_miss.is_empty());

    let contains_unicode = run_query(&project_numeric(
        "score",
        Predicate::PropertyListContainsLower {
            variable: "n".into(),
            property: "tags".into(),
            value: "über-fast".into(),
        },
    ));
    let expected_unicode: Vec<i64> = (0..total_rows as i64).filter(|i| i % 15 == 1).collect();
    assert_eq!(
        contains_unicode
            .iter()
            .map(|(id, _)| *id)
            .collect::<Vec<_>>(),
        expected_unicode
    );
}

/// Isolated `ReadFixture` executor benchmark for SIMD columnar numeric filters
/// and ASCII case-insensitive `PropertyListContainsLower` matching.
///
/// Because `hawdb-executor` is storage-neutral, this harness executes against an
/// in-memory `store::ReadFixture` rather than an embedded `Database` or
/// `GraphStore` adapter; do not conflate its timings with embedded-query
/// benchmarks.
#[test]
#[ignore = "manual release isolated ReadFixture executor SIMD filter and ASCII CONTAINS benchmark (not embedded GraphStore/Database)"]
fn fixture_executor_simd_filter_and_contains_benchmark() {
    use hawdb_core::{PropertyType, TableKind};
    use hawdb_plan_cypher::ComparisonOp;
    use std::hint::black_box;
    use std::time::Instant;

    let mut catalog = Catalog::default();
    let label = catalog.get_or_create_label("Item");
    let item_table = catalog.get_or_create_table(TableKind::Node, "Item");
    catalog.get_or_create_property(item_table, "score", PropertyType::Int, true);
    catalog.get_or_create_property(item_table, "weight", PropertyType::Float, true);

    let total_rows = 16_384usize;
    let doc_pad = "Lorem-Ipsum-Memory-Context-Segment-".repeat(12);
    let mut nodes = Vec::with_capacity(total_rows);
    for i in 0..total_rows {
        let mut props = BTreeMap::new();
        props.insert("score".to_string(), Value::Int((i % 1000) as i64));
        if i % 17 != 0 {
            props.insert("weight".to_string(), Value::Float((i % 1000) as f64 * 0.5));
        }
        let tag = if i % 4 == 0 {
            format!("Workspace-Doc-{i:05}-HawDB_Search_Token-Payload-Segment-Alpha")
        } else {
            format!("Workspace-Doc-{i:05}-Standard-Unmatched-Payload-Segment-Beta")
        };
        let doc = if i % 4 == 0 {
            format!("{doc_pad}Row-{i:05}-HawDB_Search_Token-Tail")
        } else {
            format!("{doc_pad}Row-{i:05}-Unmatched-Document-Tail")
        };
        props.insert("tags".to_string(), Value::List(vec![Value::String(tag)]));
        props.insert("docs".to_string(), Value::List(vec![Value::String(doc)]));
        nodes.push(NodeRecord {
            id: NodeId(i as u64),
            labels: [label].into_iter().collect(),
            properties: props,
        });
    }
    let store = store::ReadFixture {
        nodes,
        allow_borrowed_scan: true,
        ..Default::default()
    };

    let memory = ExecutionMemoryConfig::default();
    let project_numeric = |prop: &str, predicate: Predicate| PhysicalPlan::ProjectExec {
        items: vec![
            Projection {
                name: "id".into(),
                expression: ProjectionExpression::Id {
                    variable: "n".into(),
                },
            },
            Projection {
                name: "v".into(),
                expression: ProjectionExpression::Property {
                    variable: "n".into(),
                    property: prop.into(),
                },
            },
        ],
        input: Box::new(PhysicalPlan::FilterExec {
            predicate,
            input: Box::new(PhysicalPlan::SeqNodeScan {
                variable: "n".into(),
                label: "Item".into(),
            }),
        }),
    };

    let cases: Vec<(&str, bool, PhysicalPlan)> = vec![
        (
            "query_int_empty",
            true,
            project_numeric(
                "score",
                Predicate::PropertyCompare {
                    variable: "n".into(),
                    property: "score".into(),
                    op: ComparisonOp::Lt,
                    value: Value::Int(-1),
                },
            ),
        ),
        (
            "query_int_sparse_1pct",
            true,
            project_numeric(
                "score",
                Predicate::PropertyCompare {
                    variable: "n".into(),
                    property: "score".into(),
                    op: ComparisonOp::Lt,
                    value: Value::Int(10),
                },
            ),
        ),
        (
            "query_int_dense_50pct",
            true,
            project_numeric(
                "score",
                Predicate::PropertyCompare {
                    variable: "n".into(),
                    property: "score".into(),
                    op: ComparisonOp::Lt,
                    value: Value::Int(500),
                },
            ),
        ),
        (
            "query_float_empty",
            true,
            project_numeric(
                "weight",
                Predicate::PropertyCompare {
                    variable: "n".into(),
                    property: "weight".into(),
                    op: ComparisonOp::Lt,
                    value: Value::Float(-1.0),
                },
            ),
        ),
        (
            "query_float_sparse_1pct",
            true,
            project_numeric(
                "weight",
                Predicate::PropertyCompare {
                    variable: "n".into(),
                    property: "weight".into(),
                    op: ComparisonOp::Lt,
                    value: Value::Float(5.0),
                },
            ),
        ),
        (
            "query_float_dense_50pct",
            true,
            project_numeric(
                "weight",
                Predicate::PropertyCompare {
                    variable: "n".into(),
                    property: "weight".into(),
                    op: ComparisonOp::Lt,
                    value: Value::Float(250.0),
                },
            ),
        ),
        (
            "query_contains_ascii_tag_match_25pct",
            false,
            project_numeric(
                "score",
                Predicate::PropertyListContainsLower {
                    variable: "n".into(),
                    property: "tags".into(),
                    value: "hawdb_search_token".into(),
                },
            ),
        ),
        (
            "query_contains_ascii_tag_miss_0pct",
            false,
            project_numeric(
                "score",
                Predicate::PropertyListContainsLower {
                    variable: "n".into(),
                    property: "tags".into(),
                    value: "absent_sentinel_token".into(),
                },
            ),
        ),
        (
            "query_contains_ascii_doc_match_25pct",
            false,
            project_numeric(
                "score",
                Predicate::PropertyListContainsLower {
                    variable: "n".into(),
                    property: "docs".into(),
                    value: "hawdb_search_token".into(),
                },
            ),
        ),
        (
            "query_contains_ascii_doc_miss_0pct",
            false,
            project_numeric(
                "score",
                Predicate::PropertyListContainsLower {
                    variable: "n".into(),
                    property: "docs".into(),
                    value: "absent_sentinel_token".into(),
                },
            ),
        ),
    ];

    fn fnv_bytes(digest: &mut u64, bytes: &[u8]) {
        for &byte in bytes {
            *digest ^= u64::from(byte);
            *digest = digest.wrapping_mul(0x1000_0000_01b3);
        }
    }

    fn fnv_value(digest: &mut u64, value: &Value) {
        match value {
            Value::Null => fnv_bytes(digest, &[0]),
            Value::Bool(b) => fnv_bytes(digest, &[1, u8::from(*b)]),
            Value::Int(i) => {
                fnv_bytes(digest, &[2]);
                fnv_bytes(digest, &i.to_le_bytes());
            }
            Value::Float(f) => {
                fnv_bytes(digest, &[3]);
                fnv_bytes(digest, &f.to_bits().to_le_bytes());
            }
            Value::String(s) => {
                fnv_bytes(digest, &[4]);
                fnv_bytes(digest, &(s.len() as u64).to_le_bytes());
                fnv_bytes(digest, s.as_bytes());
            }
            Value::List(items) => {
                fnv_bytes(digest, &[5]);
                fnv_bytes(digest, &(items.len() as u64).to_le_bytes());
                for item in items {
                    fnv_value(digest, item);
                }
            }
            other => {
                let rendered = format!("{other:?}");
                fnv_bytes(digest, &[9]);
                fnv_bytes(digest, &(rendered.len() as u64).to_le_bytes());
                fnv_bytes(digest, rendered.as_bytes());
            }
        }
    }

    println!();
    for (name, expect_numeric_fast_path, plan) in cases {
        if expect_numeric_fast_path {
            assert!(
                crate::numeric::try_prepare_retained_numeric_plan(&plan, &catalog).is_some(),
                "{name} must run through NumericFragment"
            );
        }
        // Warmup.
        let (warm, _) = collect_rows(&plan, &catalog, &store, &memory);
        black_box(&warm);

        let iters = 40usize;
        let start = Instant::now();
        let mut rows = 0usize;
        let mut digest = 0xcbf2_9ce4_8422_2325u64;
        for _ in 0..iters {
            let (out, _) = collect_rows(&plan, &catalog, &store, &memory);
            rows = out.len();
            digest = 0xcbf2_9ce4_8422_2325u64;
            fnv_bytes(&mut digest, &(out.len() as u64).to_le_bytes());
            for row in &out {
                fnv_bytes(&mut digest, &(row.values.len() as u64).to_le_bytes());
                for (col, val) in &row.values {
                    fnv_bytes(&mut digest, &(col.len() as u64).to_le_bytes());
                    fnv_bytes(&mut digest, col.as_bytes());
                    fnv_value(&mut digest, val);
                }
            }
            black_box(out);
        }
        let us = start.elapsed().as_secs_f64() * 1e6 / iters as f64;
        println!("FIXTURE_EXECUTOR_BENCH {name} us={us:.2} rows={rows} digest={digest:#018x}");
    }
}

#[test]
fn undirected_one_hop_expand_count_and_exists_skip_relationship_record_decoding() {
    use crate::batch::tests::store::ReadFixture;
    use hawdb_core::LabelId;
    use hawdb_storage_contracts::RelRecord;
    use std::collections::BTreeSet;

    let mut catalog = Catalog::default();
    let person = catalog.get_or_create_label("Person");
    let company = catalog.get_or_create_label("Company");
    let knows = catalog.get_or_create_rel_type("KNOWS");

    let node = |id: u64, label: LabelId| NodeRecord {
        id: NodeId(id),
        labels: BTreeSet::from([label]),
        properties: BTreeMap::from([("id".to_string(), Value::Int(id as i64))]),
    };
    let rel = |id: u64, source: u64, target: u64| RelRecord {
        id: RelId(id),
        source: NodeId(source),
        target: NodeId(target),
        rel_type: knows,
        properties: BTreeMap::from([("note".to_string(), Value::String("x".repeat(256)))]),
    };

    // Single-label store: hub 1 has outgoing edge to 2, incoming edge from 3, and self-loop to 1.
    let single_label_store = ReadFixture {
        nodes: vec![node(1, person), node(2, person), node(3, person)],
        relationships: vec![rel(10, 1, 2), rel(11, 3, 1), rel(12, 1, 1)],
        supports_projected_node_scans: true,
        ..Default::default()
    };

    let seed_plan = PhysicalPlan::FilterExec {
        predicate: Predicate::PropertyEq {
            variable: "a".into(),
            property: "id".into(),
            value: Value::Int(1),
        },
        input: Box::new(PhysicalPlan::SeqNodeScan {
            variable: "a".into(),
            label: "Person".into(),
        }),
    };
    let expand_plan = PhysicalPlan::AdjacencyExpandExec {
        source_variable: "a".into(),
        source_label: "Person".into(),
        rel_variable: None,
        rel_type: "KNOWS".into(),
        rel_properties: BTreeMap::new(),
        direction: RelationshipDirection::Undirected,
        target_variable: "b".into(),
        target_label: "Person".into(),
        min_hops: 1,
        max_hops: 1,
        optional: false,
        graph_budget: None,
        input: Box::new(seed_plan.clone()),
    };
    let memory = ExecutionMemoryConfig::default();

    // 1. Undirected anonymous 1-hop expand decodes zero RelRecords and deduplicates self-loop.
    let (expanded, _) = collect_rows(&expand_plan, &catalog, &single_label_store, &memory);
    assert_eq!(single_label_store.relationship_copies.get(), 0);
    assert!(single_label_store.adjacency_entry_reads.get() > 0);
    let mut targets: Vec<u64> = expanded.iter().map(|row| row.nodes["b"].id.0).collect();
    targets.sort_unstable();
    assert_eq!(targets, vec![1, 2, 3]);

    // 2. Ungrouped count(b) over 1-hop expand on a single-label store decodes zero RelRecords
    // and hydrates zero target nodes (only the single seed node is scanned).
    single_label_store.relationship_copies.set(0);
    single_label_store.node_copies.set(0);
    single_label_store.projected_node_reads.set(0);
    let count_plan = PhysicalPlan::AggregateExec {
        group_keys: Vec::new(),
        items: vec![hawdb_plan_cypher::Aggregation {
            name: "cnt".into(),
            function: hawdb_plan_cypher::AggregateFunction::Count,
            target: hawdb_plan_cypher::AggregateTarget::Variable("b".into()),
            distinct: false,
        }],
        graph_keys: Default::default(),
        input: Box::new(expand_plan.clone()),
    };
    let (counted, _) = collect_rows(&count_plan, &catalog, &single_label_store, &memory);
    assert_eq!(counted.len(), 1);
    assert_eq!(counted[0].values["cnt"], Value::Int(3));
    assert_eq!(single_label_store.relationship_copies.get(), 0);
    assert_eq!(single_label_store.projected_node_reads.get(), 0);

    // 3. Multi-label store verifies target_label without decoding RelRecords.
    let multi_label_store = ReadFixture {
        nodes: vec![
            node(1, person),
            node(2, person),
            node(3, company),
            node(4, person),
        ],
        relationships: vec![rel(20, 1, 2), rel(21, 1, 3), rel(22, 4, 1)],
        supports_projected_node_scans: true,
        ..Default::default()
    };
    let (multi_counted, _) = collect_rows(&count_plan, &catalog, &multi_label_store, &memory);
    assert_eq!(multi_counted.len(), 1);
    assert_eq!(multi_counted[0].values["cnt"], Value::Int(2));
    assert_eq!(multi_label_store.relationship_copies.get(), 0);

    // 4. adjacency_exists_with_memory uses id-only adjacency entries (zero RelRecord copies).
    let ledger = QueryMemoryLedger::new(NonZeroUsize::new(1 << 20).unwrap());
    let account = ledger.account(
        QueryMemoryClass::ExternalRead,
        "exists test",
        NonZeroUsize::new(1 << 20).unwrap(),
    );
    let adj_mem = crate::store::AdjacencyReadMemory {
        budget_bytes: 1 << 20,
        account: Some(&account),
    };
    single_label_store.relationship_copies.set(0);
    assert!(crate::scan::adjacency_exists_with_memory(
        &single_label_store,
        NodeId(1),
        NodeId(3),
        knows,
        RelationshipDirection::Undirected,
        adj_mem,
        None,
    )
    .unwrap());
    assert!(!crate::scan::adjacency_exists_with_memory(
        &single_label_store,
        NodeId(2),
        NodeId(3),
        knows,
        RelationshipDirection::Undirected,
        adj_mem,
        None,
    )
    .unwrap());
    assert_eq!(single_label_store.relationship_copies.get(), 0);

    // 5. Unregistered relationship type emits one zero row and records pipeline
    // metrics exactly once via the measured emitter (never double-counted, and
    // never recorded when output admission rejects an oversized batch).
    let unregistered_count_plan = PhysicalPlan::AggregateExec {
        group_keys: Vec::new(),
        items: vec![hawdb_plan_cypher::Aggregation {
            name: "cnt".into(),
            function: hawdb_plan_cypher::AggregateFunction::Count,
            target: hawdb_plan_cypher::AggregateTarget::Variable("b".into()),
            distinct: false,
        }],
        graph_keys: Default::default(),
        input: Box::new(PhysicalPlan::AdjacencyExpandExec {
            source_variable: "a".into(),
            source_label: "Person".into(),
            rel_variable: None,
            rel_type: "UNREGISTERED_REL".into(),
            rel_properties: BTreeMap::new(),
            direction: RelationshipDirection::Undirected,
            target_variable: "b".into(),
            target_label: "Person".into(),
            min_hops: 1,
            max_hops: 1,
            optional: false,
            graph_budget: None,
            input: Box::new(seed_plan.clone()),
        }),
    };
    let observer = QueryExecutionObserver::new(&unregistered_count_plan);
    let ledger = QueryMemoryLedger::new(memory.query_memory_bytes);
    let parameters = BTreeMap::new();
    let mut external = NoExternalReadOperator;
    let external = BatchExternalReadAdapter::new(&mut external);
    let mut zero_rows = Vec::new();
    execute_binding_batches(
        &unregistered_count_plan,
        BatchReadContext {
            catalog: &catalog,
            store: &single_label_store,
            memory: &memory,
            memory_ledger: &ledger,
            parameters: &parameters,
            external: &external,
            observer: &observer,
            host_scorer: None,
            task_context: None,
        },
        ExecutionLimit::unlimited(),
        &mut |batch| {
            zero_rows.extend(batch);
            Ok(BatchControl::Continue)
        },
    )
    .unwrap();
    assert_eq!(zero_rows.len(), 1);
    assert_eq!(zero_rows[0].values["cnt"], Value::Int(0));
    let reports = observer.into_reports();
    assert_eq!(reports.pipeline_memory.intermediate_rows, 1);

    let oversized_plan = PhysicalPlan::AggregateExec {
        group_keys: Vec::new(),
        items: vec![hawdb_plan_cypher::Aggregation {
            name: "c".repeat(8 * 1024),
            function: hawdb_plan_cypher::AggregateFunction::Count,
            target: hawdb_plan_cypher::AggregateTarget::Variable("b".into()),
            distinct: false,
        }],
        graph_keys: Default::default(),
        input: Box::new(PhysicalPlan::AdjacencyExpandExec {
            source_variable: "a".into(),
            source_label: "Person".into(),
            rel_variable: None,
            rel_type: "UNREGISTERED_REL".into(),
            rel_properties: BTreeMap::new(),
            direction: RelationshipDirection::Undirected,
            target_variable: "b".into(),
            target_label: "Person".into(),
            min_hops: 1,
            max_hops: 1,
            optional: false,
            graph_budget: None,
            input: Box::new(seed_plan),
        }),
    };
    let tight_memory = ExecutionMemoryConfig {
        batch_payload_bytes: nz(4 * 1024),
        ..ExecutionMemoryConfig::default()
    };
    let tight_observer = QueryExecutionObserver::new(&oversized_plan);
    let tight_ledger = QueryMemoryLedger::new(tight_memory.query_memory_bytes);
    let mut rejected_rows = Vec::new();
    let err = execute_binding_batches(
        &oversized_plan,
        BatchReadContext {
            catalog: &catalog,
            store: &single_label_store,
            memory: &tight_memory,
            memory_ledger: &tight_ledger,
            parameters: &parameters,
            external: &external,
            observer: &tight_observer,
            host_scorer: None,
            task_context: None,
        },
        ExecutionLimit::unlimited(),
        &mut |batch| {
            rejected_rows.extend(batch);
            Ok(BatchControl::Continue)
        },
    )
    .unwrap_err();
    assert!(
        err.to_string().contains("batch_payload_bytes"),
        "expected batch_payload_bytes refusal, got {err:?}"
    );
    assert!(rejected_rows.is_empty());
    assert_eq!(
        tight_observer
            .into_reports()
            .pipeline_memory
            .intermediate_rows,
        0
    );
}
