// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

//! Targeted unit regression tests for Phase 1 graph query streaming and memory
//! optimizations (#2341).

use super::*;
use crate::kernel::SpillBudgetTracker;
use crate::scoring::{HostScorer, HostScorerBatch, HostScorerDescriptor, HostScorerProvider};
use crate::store::GraphExecutionRead;
use hawdb_core::graph_rag::ScoringSpec;
use hawdb_core::{RelationshipDirection, Value};
use hawdb_plan_cypher::{
    AggregateFunction, AggregateTarget, Aggregation, GraphGroupKeys, HostScoringPlan, Projection,
    ProjectionExpression, ShortestPathProjection, ShortestPathProjectionExpression, SortDirection,
    SortItem, SortKey,
};
use hawdb_storage_contracts::{RelId, RelRecord};
use std::num::{NonZeroU64, NonZeroUsize};

fn nz(value: usize) -> NonZeroUsize {
    NonZeroUsize::new(value).unwrap()
}

struct TestRun<'a> {
    catalog: &'a Catalog,
    store: &'a dyn GraphExecutionRead,
    memory: &'a ExecutionMemoryConfig,
    ledger: &'a QueryMemoryLedger,
    observer: &'a QueryExecutionObserver,
    host_scorer: Option<&'a dyn HostScorerProvider>,
    execution_limit: ExecutionLimit,
}

fn run_plan_with_observer(
    plan: &PhysicalPlan,
    run: TestRun<'_>,
    emit: &mut dyn FnMut(BindingBatch) -> Result<BatchControl>,
) -> Result<BatchControl> {
    let parameters = BTreeMap::new();
    let mut external = NoExternalReadOperator;
    let external = BatchExternalReadAdapter::new(&mut external);
    execute_binding_batches(
        plan,
        BatchReadContext {
            catalog: run.catalog,
            store: run.store,
            memory: run.memory,
            memory_ledger: run.ledger,
            parameters: &parameters,
            external: &external,
            observer: run.observer,
            host_scorer: run.host_scorer,
            task_context: None,
        },
        run.execution_limit,
        emit,
    )
}

#[test]
fn project_prunes_dead_graph_slots_before_blocking_operators() {
    let mut catalog = Catalog::default();
    let label = catalog.get_or_create_label("Item");
    let count = 64usize;
    let wide_body = "x".repeat(4096);
    let store = store::ReadFixture {
        nodes: (0..count)
            .map(|id| NodeRecord {
                id: NodeId(id as u64),
                labels: [label].into_iter().collect(),
                properties: BTreeMap::from([
                    ("id".into(), Value::Int(id as i64)),
                    ("bucket".into(), Value::Int((id % 16) as i64)),
                    ("body".into(), Value::String(wide_body.clone())),
                ]),
            })
            .collect(),
        ..Default::default()
    };
    let project_id = PhysicalPlan::ProjectExec {
        items: vec![Projection {
            name: "bucket".into(),
            expression: ProjectionExpression::Property {
                variable: "n".into(),
                property: "bucket".into(),
            },
        }],
        input: Box::new(PhysicalPlan::SeqNodeScan {
            variable: "n".into(),
            label: "Item".into(),
        }),
    };
    // 64 * 4 KiB = 256 KiB of wide node bodies; with dead-slot pruning, the
    // blocking operators see only the 16 distinct / sorted integer values and
    // stay well below 32 KiB without spilling.
    let memory = ExecutionMemoryConfig {
        query_memory_bytes: nz(4 * 1024 * 1024),
        blocking_operator_bytes: nz(32 * 1024),
        batch_payload_bytes: nz(128 * 1024),
        batch_rows: nz(16),
        ..Default::default()
    };

    // ProjectExec -> DistinctExec
    let distinct_plan = PhysicalPlan::DistinctExec {
        input: Box::new(project_id.clone()),
    };
    let ledger = QueryMemoryLedger::new(memory.query_memory_bytes);
    let observer = QueryExecutionObserver::new(&distinct_plan);
    let mut rows = Vec::new();
    run_plan_with_observer(
        &distinct_plan,
        TestRun {
            catalog: &catalog,
            store: &store,
            memory: &memory,
            ledger: &ledger,
            observer: &observer,
            host_scorer: None,
            execution_limit: ExecutionLimit::unlimited(),
        },
        &mut |batch| {
            for row in batch {
                assert!(row.nodes.is_empty());
                assert!(row.relationships.is_empty());
                rows.push(row.values["bucket"].clone());
            }
            Ok(BatchControl::Continue)
        },
    )
    .unwrap();
    assert_eq!(rows.len(), 16);
    assert_eq!(ledger.snapshot().used_bytes, 0);
    let reports = observer.into_reports();
    let distinct_report = reports
        .blocking_memory
        .into_iter()
        .find(|r| r.operator == "DistinctExec")
        .unwrap();
    assert_eq!(distinct_report.spill_run_count, 0);
    assert!(distinct_report.peak_tracked_bytes < 16 * 1024);

    // ProjectExec -> TopNExec
    let topn_plan = PhysicalPlan::TopNExec {
        items: vec![SortItem {
            key: SortKey::Column("bucket".into()),
            direction: SortDirection::Desc,
        }],
        offset: 0,
        limit: 4,
        input: Box::new(project_id),
    };
    let ledger = QueryMemoryLedger::new(memory.query_memory_bytes);
    let observer = QueryExecutionObserver::new(&topn_plan);
    let mut topn_rows = Vec::new();
    run_plan_with_observer(
        &topn_plan,
        TestRun {
            catalog: &catalog,
            store: &store,
            memory: &memory,
            ledger: &ledger,
            observer: &observer,
            host_scorer: None,
            execution_limit: ExecutionLimit::unlimited(),
        },
        &mut |batch| {
            for row in batch {
                assert!(row.nodes.is_empty());
                topn_rows.push(row.values["bucket"].clone());
            }
            Ok(BatchControl::Continue)
        },
    )
    .unwrap();
    assert_eq!(topn_rows, vec![Value::Int(15); 4]);
    assert_eq!(ledger.snapshot().used_bytes, 0);
    let topn_report = observer
        .into_reports()
        .blocking_memory
        .into_iter()
        .find(|r| r.operator == "TopNExec")
        .unwrap();
    assert!(topn_report.peak_tracked_bytes < 8 * 1024);
}

#[test]
fn graph_seed_scan_and_graph_algorithm_prune_unreferenced_wide_properties() {
    let mut catalog = Catalog::default();
    let label = catalog.get_or_create_label("Memory");
    let wide_blob = "w".repeat(16 * 1024);
    let store = store::ReadFixture {
        nodes: (0..16)
            .map(|id| NodeRecord {
                id: NodeId(id),
                labels: [label].into_iter().collect(),
                properties: BTreeMap::from([
                    ("id".into(), Value::Int(id as i64)),
                    (
                        "title".into(),
                        Value::String(if id < 2 { "needle" } else { "other" }.into()),
                    ),
                    ("tenant".into(), Value::String("t1".into())),
                    ("embedding_blob".into(), Value::String(wide_blob.clone())),
                ]),
            })
            .collect(),
        definition: Some(
            hawdb_storage_contracts::projection::ProjectedGraphDefinition {
                node_labels: vec!["Memory".into()],
                rel_types: vec![],
                relationship_predicates: BTreeMap::new(),
            },
        ),
        ..Default::default()
    };
    let memory = ExecutionMemoryConfig {
        query_memory_bytes: nz(256 * 1024),
        blocking_operator_bytes: nz(128 * 1024),
        batch_rows: nz(16),
        batch_payload_bytes: nz(64 * 1024),
        ..ExecutionMemoryConfig::default()
    };
    let parameters = BTreeMap::from([("query".into(), Value::String("needle".into()))]);
    let run_with_params = |plan: &PhysicalPlan, ledger: &QueryMemoryLedger| {
        let mut external = NoExternalReadOperator;
        let external = BatchExternalReadAdapter::new(&mut external);
        let observer = QueryExecutionObserver::new(plan);
        let mut rows = Vec::new();
        execute_binding_batches(
            plan,
            BatchReadContext {
                catalog: &catalog,
                store: &store,
                memory: &memory,
                memory_ledger: ledger,
                parameters: &parameters,
                external: &external,
                observer: &observer,
                host_scorer: None,
                task_context: None,
            },
            ExecutionLimit::unlimited(),
            &mut |batch| {
                rows.extend(batch);
                Ok(BatchControl::Continue)
            },
        )
        .unwrap();
        rows
    };

    // 1. GraphSeedScan with ProjectExec(n.id, score) skips 16 KiB embedding_blob.
    let seed_scan = || PhysicalPlan::GraphSeedScan {
        query_parameter: "query".into(),
        label: "Memory".into(),
        variable: "n".into(),
        score_column: "score".into(),
        top_k: 4,
        node_visibility_predicate: Some(Predicate::PropertyEq {
            variable: "n".into(),
            property: "tenant".into(),
            value: Value::String("t1".into()),
        }),
    };
    let projected_plan = PhysicalPlan::ProjectExec {
        items: vec![
            Projection {
                name: "id".into(),
                expression: ProjectionExpression::Property {
                    variable: "n".into(),
                    property: "id".into(),
                },
            },
            Projection {
                name: "score".into(),
                expression: ProjectionExpression::Column("score".into()),
            },
        ],
        input: Box::new(seed_scan()),
    };
    let whole_plan = PhysicalPlan::ProjectExec {
        items: vec![
            Projection {
                name: "node".into(),
                expression: ProjectionExpression::Variable {
                    variable: "n".into(),
                },
            },
            Projection {
                name: "score".into(),
                expression: ProjectionExpression::Column("score".into()),
            },
        ],
        input: Box::new(seed_scan()),
    };
    let projected_ledger = QueryMemoryLedger::new(memory.query_memory_bytes);
    let projected_rows = run_with_params(&projected_plan, &projected_ledger);
    assert_eq!(projected_rows.len(), 2);
    assert_eq!(projected_ledger.snapshot().used_bytes, 0);
    let projected_snap = projected_ledger.snapshot();
    let projected_peak = projected_snap.peak_bytes;
    let projected_ext = projected_snap
        .classes
        .iter()
        .find(|class| class.class == QueryMemoryClass::ExternalRead)
        .map_or(0, |class| class.peak_bytes);
    let projected_state = projected_snap
        .classes
        .iter()
        .find(|class| class.class == QueryMemoryClass::BlockingState)
        .map_or(0, |class| class.peak_bytes);

    let whole_ledger = QueryMemoryLedger::new(memory.query_memory_bytes);
    let whole_rows = run_with_params(&whole_plan, &whole_ledger);
    assert_eq!(whole_rows.len(), 2);
    assert_eq!(whole_ledger.snapshot().used_bytes, 0);
    let whole_snap = whole_ledger.snapshot();
    let whole_peak = whole_snap.peak_bytes;
    let whole_ext = whole_snap
        .classes
        .iter()
        .find(|class| class.class == QueryMemoryClass::ExternalRead)
        .map_or(0, |class| class.peak_bytes);
    let whole_state = whole_snap
        .classes
        .iter()
        .find(|class| class.class == QueryMemoryClass::BlockingState)
        .map_or(0, |class| class.peak_bytes);
    assert!(
        whole_rows.iter().all(
            |row| row.values["node"].to_string().contains("embedding_blob")
                || matches!(&row.values["node"], Value::Map(m) if m.contains_key("embedding_blob"))
        ),
        "whole node projection must retain embedding_blob"
    );
    assert!(
        projected_state < whole_state / 2,
        "expected projected GraphSeedScan BlockingState peak ({projected_state}) << whole ({whole_state})"
    );
    assert!(
        projected_ext < whole_ext / 2,
        "expected projected GraphSeedScan ExternalRead peak ({projected_ext}) << whole ({whole_ext})"
    );
    assert!(
        projected_peak < whole_peak / 2,
        "expected projected GraphSeedScan peak ({projected_peak}) << whole peak ({whole_peak})"
    );

    // 2. GraphAlgorithm with visibility predicate on `tenant` skips 16 KiB embedding_blob.
    let algo_plan = PhysicalPlan::GraphAlgorithm {
        algorithm: GraphAlgorithmKind::PageRank,
        graph_name: "MemoryGraph".into(),
        options: Default::default(),
        score_column: "score".into(),
        return_node_identity: false,
        node_visibility_predicate: Some(Predicate::PropertyEq {
            variable: "n".into(),
            property: "tenant".into(),
            value: Value::String("t1".into()),
        }),
    };
    let algo_wide_plan = PhysicalPlan::GraphAlgorithm {
        algorithm: GraphAlgorithmKind::PageRank,
        graph_name: "MemoryGraph".into(),
        options: Default::default(),
        score_column: "score".into(),
        return_node_identity: false,
        node_visibility_predicate: Some(Predicate::And(vec![
            Predicate::PropertyEq {
                variable: "n".into(),
                property: "tenant".into(),
                value: Value::String("t1".into()),
            },
            Predicate::PropertyIsNotNull {
                variable: "n".into(),
                property: "embedding_blob".into(),
            },
        ])),
    };
    let algo_ledger = QueryMemoryLedger::new(memory.query_memory_bytes);
    let algo_rows = run_with_params(&algo_plan, &algo_ledger);
    assert_eq!(algo_rows.len(), 16);
    assert_eq!(algo_ledger.snapshot().used_bytes, 0);
    let algo_ext_peak = algo_ledger
        .snapshot()
        .classes
        .into_iter()
        .find(|class| class.class == QueryMemoryClass::ExternalRead)
        .unwrap()
        .peak_bytes;
    let algo_wide_ledger = QueryMemoryLedger::new(memory.query_memory_bytes);
    let algo_wide_rows = run_with_params(&algo_wide_plan, &algo_wide_ledger);
    assert_eq!(algo_wide_rows.len(), 16);
    let algo_wide_ext_peak = algo_wide_ledger
        .snapshot()
        .classes
        .into_iter()
        .find(|class| class.class == QueryMemoryClass::ExternalRead)
        .unwrap()
        .peak_bytes;
    assert!(
        algo_ext_peak < 16 * 1024 && algo_ext_peak * 10 < algo_wide_ext_peak,
        "expected GraphAlgorithm visibility ExternalRead peak ({algo_ext_peak}) << wide ({algo_wide_ext_peak})"
    );
}

#[test]
fn variable_length_expand_reads_id_only_adjacency_entries() {
    let mut catalog = Catalog::default();
    let label = catalog.get_or_create_label("Node");
    let rel = catalog.get_or_create_rel_type("LINK");
    let wide_edge_payload = "e".repeat(4096);
    // 0 -> 1 -> 2 -> 0 (cycle tests edge-isomorphism) + 2 -> 3
    let store = store::ReadFixture {
        nodes: (0..4)
            .map(|id| NodeRecord {
                id: NodeId(id),
                labels: [label].into_iter().collect(),
                properties: BTreeMap::from([("id".into(), Value::Int(id as i64))]),
            })
            .collect(),
        relationships: vec![
            RelRecord {
                id: RelId(10),
                source: NodeId(0),
                target: NodeId(1),
                rel_type: rel,
                properties: BTreeMap::from([(
                    "blob".into(),
                    Value::String(wide_edge_payload.clone()),
                )]),
            },
            RelRecord {
                id: RelId(11),
                source: NodeId(1),
                target: NodeId(2),
                rel_type: rel,
                properties: BTreeMap::from([(
                    "blob".into(),
                    Value::String(wide_edge_payload.clone()),
                )]),
            },
            RelRecord {
                id: RelId(12),
                source: NodeId(2),
                target: NodeId(0),
                rel_type: rel,
                properties: BTreeMap::from([(
                    "blob".into(),
                    Value::String(wide_edge_payload.clone()),
                )]),
            },
            RelRecord {
                id: RelId(13),
                source: NodeId(2),
                target: NodeId(3),
                rel_type: rel,
                properties: BTreeMap::from([("blob".into(), Value::String(wide_edge_payload))]),
            },
        ],
        ..Default::default()
    };
    let plan = PhysicalPlan::AdjacencyExpandExec {
        source_variable: "a".into(),
        source_label: "Node".into(),
        rel_variable: None,
        rel_type: "LINK".into(),
        rel_properties: BTreeMap::new(),
        target_variable: "b".into(),
        target_label: "Node".into(),
        direction: RelationshipDirection::Outgoing,
        min_hops: 1,
        max_hops: 3,
        optional: false,
        graph_budget: None,
        input: Box::new(PhysicalPlan::FilterExec {
            predicate: Predicate::PropertyEq {
                variable: "a".into(),
                property: "id".into(),
                value: Value::Int(0),
            },
            input: Box::new(PhysicalPlan::SeqNodeScan {
                variable: "a".into(),
                label: "Node".into(),
            }),
        }),
    };
    let memory = ExecutionMemoryConfig::default();
    let ledger = QueryMemoryLedger::new(memory.query_memory_bytes);
    let observer = QueryExecutionObserver::new(&plan);
    let mut targets = Vec::new();
    run_plan_with_observer(
        &plan,
        TestRun {
            catalog: &catalog,
            store: &store,
            memory: &memory,
            ledger: &ledger,
            observer: &observer,
            host_scorer: None,
            execution_limit: ExecutionLimit::unlimited(),
        },
        &mut |batch| {
            for row in batch {
                targets.push(row.nodes["b"].id.0);
            }
            Ok(BatchControl::Continue)
        },
    )
    .unwrap();
    targets.sort_unstable();
    // From 0 in 1..=3 hops without repeating edges:
    // 1 hop: 1; 2 hops: 2; 3 hops: 0 (via 0->1->2->0), 3 (via 0->1->2->3)
    assert_eq!(targets, vec![0, 1, 2, 3]);
    assert!(store.adjacency_entry_reads.get() > 0);
    assert_eq!(store.relationship_copies.get(), 0);
    assert_eq!(ledger.snapshot().used_bytes, 0);
}

#[test]
fn incoming_anonymous_parallel_edges_share_projected_targets() {
    let mut catalog = Catalog::default();
    let label = catalog.get_or_create_label("Node");
    let rel = catalog.get_or_create_rel_type("LINK");
    let wide_edge_payload = "e".repeat(4096);
    // Two incoming edges have the same source and separate identities.
    let store = store::ReadFixture {
        nodes: (0..4)
            .map(|id| NodeRecord {
                id: NodeId(id),
                labels: [label].into_iter().collect(),
                properties: BTreeMap::from([("id".into(), Value::Int(id as i64))]),
            })
            .collect(),
        relationships: vec![
            RelRecord {
                id: RelId(12),
                source: NodeId(2),
                target: NodeId(0),
                rel_type: rel,
                properties: BTreeMap::from([(
                    "blob".into(),
                    Value::String(wide_edge_payload.clone()),
                )]),
            },
            RelRecord {
                id: RelId(13),
                source: NodeId(2),
                target: NodeId(0),
                rel_type: rel,
                properties: BTreeMap::from([("blob".into(), Value::String(wide_edge_payload))]),
            },
        ],
        ..Default::default()
    };
    let plan = PhysicalPlan::AdjacencyExpandExec {
        source_variable: "a".into(),
        source_label: "Node".into(),
        rel_variable: None,
        rel_type: "LINK".into(),
        rel_properties: BTreeMap::new(),
        target_variable: "b".into(),
        target_label: "Node".into(),
        direction: RelationshipDirection::Incoming,
        min_hops: 1,
        max_hops: 1,
        optional: false,
        graph_budget: None,
        input: Box::new(PhysicalPlan::FilterExec {
            predicate: Predicate::PropertyEq {
                variable: "a".into(),
                property: "id".into(),
                value: Value::Int(0),
            },
            input: Box::new(PhysicalPlan::SeqNodeScan {
                variable: "a".into(),
                label: "Node".into(),
            }),
        }),
    };
    let plan = PhysicalPlan::FilterExec {
        predicate: Predicate::PropertyEq {
            variable: "b".into(),
            property: "id".into(),
            value: Value::Int(2),
        },
        input: Box::new(plan),
    };
    let memory = ExecutionMemoryConfig::default();
    let ledger = QueryMemoryLedger::new(memory.query_memory_bytes);
    let observer = QueryExecutionObserver::new(&plan);
    let mut targets = Vec::new();
    run_plan_with_observer(
        &plan,
        TestRun {
            catalog: &catalog,
            store: &store,
            memory: &memory,
            ledger: &ledger,
            observer: &observer,
            host_scorer: None,
            execution_limit: ExecutionLimit::unlimited(),
        },
        &mut |batch| {
            for row in batch {
                targets.push(row.nodes["b"].id.0);
            }
            Ok(BatchControl::Continue)
        },
    )
    .unwrap();
    assert_eq!(targets, vec![2, 2]);
    assert!(store.adjacency_entry_reads.get() > 0);
    assert_eq!(store.relationship_copies.get(), 0);
    assert_eq!(ledger.snapshot().used_bytes, 0);
}

#[test]
fn streaming_operators_reuse_ledger_accounts_across_many_batches() {
    let mut catalog = Catalog::default();
    let label = catalog.get_or_create_label("Doc");
    let rel = catalog.get_or_create_rel_type("CITES");
    let make_store = |count: usize| store::ReadFixture {
        nodes: (0..count)
            .map(|id| NodeRecord {
                id: NodeId(id as u64),
                labels: [label].into_iter().collect(),
                properties: BTreeMap::from([
                    ("id".into(), Value::Int(id as i64)),
                    ("score".into(), Value::Float(id as f64)),
                ]),
            })
            .collect(),
        relationships: (0..count)
            .map(|id| RelRecord {
                id: RelId(id as u64),
                source: NodeId(id as u64),
                target: NodeId(((id + 1) % count) as u64),
                rel_type: rel,
                properties: BTreeMap::new(),
            })
            .collect(),
        ..Default::default()
    };

    let build_plan = |with_rerank: bool| {
        let projected = PhysicalPlan::ProjectExec {
            items: vec![
                Projection {
                    name: "id".into(),
                    expression: ProjectionExpression::Property {
                        variable: "a".into(),
                        property: "id".into(),
                    },
                },
                Projection {
                    name: "score".into(),
                    expression: ProjectionExpression::Property {
                        variable: "a".into(),
                        property: "score".into(),
                    },
                },
            ],
            input: Box::new(PhysicalPlan::AdjacencyExistsExec {
                source_variable: "a".into(),
                rel_type: "CITES".into(),
                direction: RelationshipDirection::Outgoing,
                target_variable: "b".into(),
                input: Box::new(PhysicalPlan::AdjacencyExpandExec {
                    source_variable: "a".into(),
                    source_label: "Doc".into(),
                    rel_variable: None,
                    rel_type: "CITES".into(),
                    rel_properties: BTreeMap::new(),
                    target_variable: "b".into(),
                    target_label: "Doc".into(),
                    direction: RelationshipDirection::Outgoing,
                    min_hops: 1,
                    max_hops: 1,
                    optional: false,
                    graph_budget: None,
                    input: Box::new(PhysicalPlan::SeqNodeScan {
                        variable: "a".into(),
                        label: "Doc".into(),
                    }),
                }),
            }),
        };
        let limited = PhysicalPlan::LimitExec {
            offset: 0,
            limit: Some(200),
            input: Box::new(projected),
        };
        if with_rerank {
            PhysicalPlan::ScoringRerankExec {
                score_column: "score".into(),
                spec: ScoringSpec::weighted_scores(1.0, 0.0),
                limit: 10,
                input: Box::new(limited),
            }
        } else {
            limited
        }
    };

    let memory = ExecutionMemoryConfig {
        batch_rows: nz(2),
        ..Default::default()
    };
    for with_rerank in [false, true] {
        let plan = build_plan(with_rerank);
        let small_ledger = QueryMemoryLedger::new(memory.query_memory_bytes);
        let large_ledger = QueryMemoryLedger::new(memory.query_memory_bytes);
        run_plan_with_observer(
            &plan,
            TestRun {
                catalog: &catalog,
                store: &make_store(8), // 4 batches
                memory: &memory,
                ledger: &small_ledger,
                observer: &QueryExecutionObserver::new(&plan),
                host_scorer: None,
                execution_limit: ExecutionLimit::unlimited(),
            },
            &mut |_| Ok(BatchControl::Continue),
        )
        .unwrap();
        run_plan_with_observer(
            &plan,
            TestRun {
                catalog: &catalog,
                store: &make_store(128), // 64 batches
                memory: &memory,
                ledger: &large_ledger,
                observer: &QueryExecutionObserver::new(&plan),
                host_scorer: None,
                execution_limit: ExecutionLimit::unlimited(),
            },
            &mut |_| Ok(BatchControl::Continue),
        )
        .unwrap();
        assert_eq!(small_ledger.snapshot().used_bytes, 0);
        assert_eq!(large_ledger.snapshot().used_bytes, 0);
        // Account count must be O(operators), independent of batch count (4 vs 64).
        assert_eq!(
            small_ledger.snapshot().account_count,
            large_ledger.snapshot().account_count,
            "with_rerank={with_rerank}"
        );
    }
}

#[test]
fn node_column_lookup_reuses_ledger_accounts_across_many_batches() {
    let mut catalog = Catalog::default();
    let label = catalog.get_or_create_label("Item");
    let run_with_rows = |count: usize| {
        let store = store::ReadFixture {
            nodes: (0..count)
                .map(|id| NodeRecord {
                    id: NodeId(id as u64),
                    labels: [label].into_iter().collect(),
                    properties: BTreeMap::from([("id".into(), Value::Int(id as i64))]),
                })
                .collect(),
            ..Default::default()
        };
        let plan = PhysicalPlan::NodeColumnLookupExec {
            variable: "target".into(),
            label: "Item".into(),
            property: "id".into(),
            column: "key".into(),
            optional: false,
            node_visibility_predicate: None,
            input: Box::new(PhysicalPlan::ProjectExec {
                items: vec![Projection {
                    name: "key".into(),
                    expression: ProjectionExpression::Property {
                        variable: "n".into(),
                        property: "id".into(),
                    },
                }],
                input: Box::new(PhysicalPlan::SeqNodeScan {
                    variable: "n".into(),
                    label: "Item".into(),
                }),
            }),
        };
        let memory = ExecutionMemoryConfig {
            query_memory_bytes: nz(4 * 1024 * 1024),
            blocking_operator_bytes: nz(256 * 1024),
            batch_payload_bytes: nz(128 * 1024),
            batch_rows: nz(1),
            ..Default::default()
        };
        let ledger = QueryMemoryLedger::new(memory.query_memory_bytes);
        let observer = QueryExecutionObserver::new(&plan);
        let mut matched = 0usize;
        run_plan_with_observer(
            &plan,
            TestRun {
                catalog: &catalog,
                store: &store,
                memory: &memory,
                ledger: &ledger,
                observer: &observer,
                host_scorer: None,
                execution_limit: ExecutionLimit::unlimited(),
            },
            &mut |batch| {
                matched += batch.len();
                Ok(BatchControl::Continue)
            },
        )
        .unwrap();
        assert_eq!(matched, count);
        let snapshot = ledger.snapshot();
        assert_eq!(snapshot.used_bytes, 0);
        snapshot.account_count
    };

    let small_accounts = run_with_rows(16);
    let large_accounts = run_with_rows(128);
    eprintln!(
        "node_column_lookup_accounts: 16_batches={small_accounts} 128_batches={large_accounts}"
    );
    assert_eq!(
        small_accounts, large_accounts,
        "NodeColumnLookupExec must reuse ledger accounts across batches instead of growing Θ(batches)"
    );
}

#[test]
fn aggregate_count_sum_avg_distinct_deduplicates_incrementally_under_tight_budget() {
    let mut catalog = Catalog::default();
    let label = catalog.get_or_create_label("Event");
    // 500 rows across 4 groups, each group repeating only 5 distinct values (10..=50 step 10).
    let store = store::ReadFixture {
        nodes: (0..500)
            .map(|id| NodeRecord {
                id: NodeId(id as u64),
                labels: [label].into_iter().collect(),
                properties: BTreeMap::from([
                    ("grp".into(), Value::Int((id % 4) as i64)),
                    ("val".into(), Value::Int(((id % 5) as i64 + 1) * 10)),
                    (
                        "tag".into(),
                        Value::String(format!("tag-{}", id % 5).repeat(32)),
                    ),
                ]),
            })
            .collect(),
        ..Default::default()
    };
    let plan = PhysicalPlan::AggregateExec {
        group_keys: vec![Projection {
            name: "grp".into(),
            expression: ProjectionExpression::Property {
                variable: "e".into(),
                property: "grp".into(),
            },
        }],
        items: vec![
            Aggregation {
                name: "cnt_distinct".into(),
                function: AggregateFunction::Count,
                distinct: true,
                target: AggregateTarget::Property {
                    variable: "e".into(),
                    property: "tag".into(),
                },
            },
            Aggregation {
                name: "sum_distinct".into(),
                function: AggregateFunction::Sum,
                distinct: true,
                target: AggregateTarget::Property {
                    variable: "e".into(),
                    property: "val".into(),
                },
            },
            Aggregation {
                name: "avg_distinct".into(),
                function: AggregateFunction::Avg,
                distinct: true,
                target: AggregateTarget::Property {
                    variable: "e".into(),
                    property: "val".into(),
                },
            },
        ],
        graph_keys: GraphGroupKeys::Values,
        input: Box::new(PhysicalPlan::SeqNodeScan {
            variable: "e".into(),
            label: "Event".into(),
        }),
    };
    // Without incremental distinct dedup, 500 rows * ~160B tag (+ row overhead
    // ≈ 130 KiB) exceeds this 64 KiB blocking budget and forces spill. With
    // pre-admitted HashSet dedup, only 4 * 5 = 20 distinct rows and 12 small
    // HashSet tables (~12 KiB < 16 KiB cache cap) are retained and
    // spill_run_count stays 0.
    let memory = ExecutionMemoryConfig {
        query_memory_bytes: nz(4 * 1024 * 1024),
        blocking_operator_bytes: nz(64 * 1024),
        batch_rows: nz(32),
        ..Default::default()
    };
    let ledger = QueryMemoryLedger::new(memory.query_memory_bytes);
    let observer = QueryExecutionObserver::new(&plan);
    let mut results = BTreeMap::new();
    run_plan_with_observer(
        &plan,
        TestRun {
            catalog: &catalog,
            store: &store,
            memory: &memory,
            ledger: &ledger,
            observer: &observer,
            host_scorer: None,
            execution_limit: ExecutionLimit::unlimited(),
        },
        &mut |batch| {
            for row in batch {
                let Value::Int(grp) = row.values["grp"] else {
                    panic!("expected int grp");
                };
                results.insert(
                    grp,
                    (
                        row.values["cnt_distinct"].clone(),
                        row.values["sum_distinct"].clone(),
                        row.values["avg_distinct"].clone(),
                    ),
                );
            }
            Ok(BatchControl::Continue)
        },
    )
    .unwrap();
    assert_eq!(results.len(), 4);
    for grp in 0..4 {
        assert_eq!(
            results[&grp],
            (Value::Int(5), Value::Int(150), Value::Float(30.0))
        );
    }
    let agg_report = observer
        .into_reports()
        .blocking_memory
        .into_iter()
        .find(|r| r.operator == "AggregateExec")
        .unwrap();
    assert_eq!(agg_report.spill_run_count, 0);
    assert_eq!(ledger.snapshot().used_bytes, 0);
}

#[test]
fn shortest_path_streams_lazily_and_stops_at_limit() {
    let mut catalog = Catalog::default();
    let label = catalog.get_or_create_label("Node");
    let rel = catalog.get_or_create_rel_type("HOP");
    // 4-layer diamond with width 4 per layer -> 4^3 = 64 distinct shortest paths
    // of length 4 from node 0 to node 13.
    let mut nodes = Vec::new();
    let mut relationships = Vec::new();
    let mut next_rel = 0u64;
    for id in 0..=13u64 {
        nodes.push(NodeRecord {
            id: NodeId(id),
            labels: [label].into_iter().collect(),
            properties: BTreeMap::from([("id".into(), Value::Int(id as i64))]),
        });
    }
    for l1 in 1..=4u64 {
        relationships.push(RelRecord {
            id: RelId(next_rel),
            source: NodeId(0),
            target: NodeId(l1),
            rel_type: rel,
            properties: BTreeMap::new(),
        });
        next_rel += 1;
        for l2 in 5..=8u64 {
            relationships.push(RelRecord {
                id: RelId(next_rel),
                source: NodeId(l1),
                target: NodeId(l2),
                rel_type: rel,
                properties: BTreeMap::new(),
            });
            next_rel += 1;
        }
    }
    for l2 in 5..=8u64 {
        for l3 in 9..=12u64 {
            relationships.push(RelRecord {
                id: RelId(next_rel),
                source: NodeId(l2),
                target: NodeId(l3),
                rel_type: rel,
                properties: BTreeMap::new(),
            });
            next_rel += 1;
        }
    }
    for l3 in 9..=12u64 {
        relationships.push(RelRecord {
            id: RelId(next_rel),
            source: NodeId(l3),
            target: NodeId(13),
            rel_type: rel,
            properties: BTreeMap::new(),
        });
        next_rel += 1;
    }
    let store = store::ReadFixture {
        nodes,
        relationships,
        ..Default::default()
    };
    let plan = PhysicalPlan::ShortestPathExec {
        source_variable: "s".into(),
        source_label: "Node".into(),
        source_id: Value::Int(0),
        source_visibility_predicate: None,
        rel_type: "HOP".into(),
        direction: RelationshipDirection::Outgoing,
        target_variable: "t".into(),
        target_label: "Node".into(),
        target_id: Value::Int(13),
        target_visibility_predicate: None,
        min_hops: 1,
        max_hops: 6,
        returns: vec![ShortestPathProjection {
            name: "len".into(),
            expression: ShortestPathProjectionExpression::Length,
        }],
    };
    let memory = ExecutionMemoryConfig {
        batch_rows: nz(1),
        ..Default::default()
    };
    let ledger = QueryMemoryLedger::new(memory.query_memory_bytes);
    let observer = QueryExecutionObserver::new(&plan);
    let mut emitted = 0usize;
    let control = run_plan_with_observer(
        &plan,
        TestRun {
            catalog: &catalog,
            store: &store,
            memory: &memory,
            ledger: &ledger,
            observer: &observer,
            host_scorer: None,
            execution_limit: ExecutionLimit {
                output_rows: Some(2),
            },
        },
        &mut |batch| {
            for row in batch {
                assert_eq!(row.values["len"], Value::Int(4));
                emitted += 1;
            }
            Ok(BatchControl::Continue)
        },
    )
    .unwrap();
    assert_eq!(control, BatchControl::Continue);
    assert_eq!(emitted, 2);
    assert_eq!(store.relationship_copies.get(), 0);
    assert_eq!(ledger.snapshot().used_bytes, 0);
}

struct DummyHostScorer;

impl HostScorer for DummyHostScorer {
    fn descriptor(&self) -> HostScorerDescriptor<'_> {
        HostScorerDescriptor::new("dummy", "v1", NonZeroU64::MIN).unwrap()
    }

    fn score_batch(&mut self, _request: HostScorerBatch<'_>, scores: &mut [f64]) -> Result<()> {
        for (i, slot) in scores.iter_mut().enumerate() {
            *slot = (i + 1) as f64;
        }
        Ok(())
    }
}

struct DummyHostScorerProvider;

impl HostScorerProvider for DummyHostScorerProvider {
    fn with_scorer(
        &self,
        run: &mut dyn FnMut(&mut dyn HostScorer) -> Result<BatchControl>,
    ) -> Result<BatchControl> {
        let mut scorer = DummyHostScorer;
        run(&mut scorer)
    }
}

#[test]
fn host_scoring_reserves_cohort_incrementally_with_large_max_candidate_rows() {
    let mut catalog = Catalog::default();
    let label = catalog.get_or_create_label("Item");
    let store = store::ReadFixture {
        nodes: (0..4)
            .map(|id| NodeRecord {
                id: NodeId(id),
                labels: [label].into_iter().collect(),
                properties: BTreeMap::from([
                    ("id".into(), Value::Int(id as i64)),
                    ("score".into(), Value::Float(id as f64)),
                ]),
            })
            .collect(),
        ..Default::default()
    };
    // max_candidate_rows = 100_000 would have pre-reserved > 7 MiB upfront and
    // failed immediately under a 64 KiB blocking budget; incremental growth
    // succeeds cleanly for a 4-row cohort.
    let plan = PhysicalPlan::HostScoringExec {
        scoring: HostScoringPlan::new("dummy", "v1", NonZeroU64::MIN, "score", nz(100_000), 2)
            .unwrap(),
        reference_time_millis: 1_000,
        input: Box::new(PhysicalPlan::ProjectExec {
            items: vec![
                Projection {
                    name: "id".into(),
                    expression: ProjectionExpression::Property {
                        variable: "n".into(),
                        property: "id".into(),
                    },
                },
                Projection {
                    name: "score".into(),
                    expression: ProjectionExpression::Property {
                        variable: "n".into(),
                        property: "score".into(),
                    },
                },
            ],
            input: Box::new(PhysicalPlan::SeqNodeScan {
                variable: "n".into(),
                label: "Item".into(),
            }),
        }),
    };
    let memory = ExecutionMemoryConfig {
        query_memory_bytes: nz(256 * 1024),
        blocking_operator_bytes: nz(64 * 1024),
        batch_payload_bytes: nz(32 * 1024),
        batch_rows: nz(2),
        ..Default::default()
    };
    let ledger = QueryMemoryLedger::new(memory.query_memory_bytes);
    let observer = QueryExecutionObserver::new(&plan);
    let scorer = DummyHostScorerProvider;
    let mut rows = Vec::new();
    run_plan_with_observer(
        &plan,
        TestRun {
            catalog: &catalog,
            store: &store,
            memory: &memory,
            ledger: &ledger,
            observer: &observer,
            host_scorer: Some(&scorer),
            execution_limit: ExecutionLimit::unlimited(),
        },
        &mut |batch| {
            rows.extend(batch);
            Ok(BatchControl::Continue)
        },
    )
    .unwrap();
    assert_eq!(rows.len(), 2);
    assert_eq!(ledger.snapshot().used_bytes, 0);
}

#[test]
fn spill_key_dictionary_round_trips_remaps_and_shrinks_spilled_bytes() {
    let dir = std::env::temp_dir().join(format!(
        "hawdb-spill-dict-test-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    std::fs::create_dir_all(&dir).unwrap();
    let memory = ExecutionMemoryConfig {
        spill_directory: dir.clone(),
        min_spill_free_bytes: NonZeroU64::MIN,
        ..Default::default()
    };
    let budget = SpillBudgetTracker::new("SpillDictTest", &memory);

    // Run 1 interns keys in order A, B, C.
    let (run1, mut w1) = budget.create_run("dict-1").unwrap();
    let mut raw_bytes_total = 0usize;
    let mut dict_bytes_total = 0u64;
    let mut expected_rows = Vec::new();
    for i in 0..64i64 {
        let b = Binding::values(BTreeMap::from([
            ("very_long_column_alpha_name".into(), Value::Int(i)),
            (
                "very_long_column_beta_name".into(),
                Value::String(format!("v{i}")),
            ),
            (
                "very_long_column_gamma_name".into(),
                Value::Bool(i % 2 == 0),
            ),
        ]));
        raw_bytes_total += crate::spill::binding_record_encoded_len(&b).unwrap() + 8;
        dict_bytes_total += w1.write(i as u64, &b, &budget).unwrap();
        expected_rows.push((i as u64, b));
    }
    w1.finish().unwrap();
    // Dictionary encoding shrinks repeated long column names substantially.
    assert!(
        (dict_bytes_total as usize) < raw_bytes_total / 2,
        "dict={dict_bytes_total} raw={raw_bytes_total}"
    );

    // Run 2 interns keys in a DIFFERENT order (starts with extra key first) to
    // exercise cross-dictionary remapping in `write_binding_record`.
    let (run2, mut w2) = budget.create_run("dict-2").unwrap();
    let extra = Binding::values(BTreeMap::from([
        ("aaa_different_first_key".into(), Value::Int(999)),
        ("very_long_column_alpha_name".into(), Value::Int(100)),
    ]));
    w2.write(100, &extra, &budget).unwrap();
    w2.finish().unwrap();

    // Merge both runs into run3 via `write_binding_record` (first prefix-adopt,
    // second cross-dict remap) and verify exact sort_keys + decode round-trip.
    let (run3, mut w3) = budget.create_run("dict-merged").unwrap();
    let mut r1 = run1.reader().unwrap();
    while let Some(rec) = r1.read_binding_record(usize::MAX, &budget).unwrap() {
        w3.write_binding_record(&rec, &budget).unwrap();
    }
    let mut r2 = run2.reader().unwrap();
    while let Some(rec) = r2.read_binding_record(usize::MAX, &budget).unwrap() {
        w3.write_binding_record(&rec, &budget).unwrap();
    }
    w3.finish().unwrap();

    let mut r3 = run3.reader().unwrap();
    let ledger = QueryMemoryLedger::new(memory.query_memory_bytes);
    let mut tracker = crate::kernel::OperatorMemoryTracker::with_blocking_account(
        memory.blocking_operator_bytes,
        ledger.account(
            QueryMemoryClass::BlockingState,
            "sort_keys",
            memory.blocking_operator_bytes,
        ),
    );
    let sort_items = vec![SortItem {
        key: SortKey::Column("very_long_column_alpha_name".into()),
        direction: SortDirection::Asc,
    }];
    let mut decoded = Vec::new();
    while let Some(rec) = r3.read_binding_record(usize::MAX, &budget).unwrap() {
        let keys = rec.sort_keys(&sort_items, &mut tracker, None).unwrap();
        let (ord, binding) = rec
            .try_map(
                "SpillDictTest",
                usize::MAX,
                &mut tracker,
                |ord, b| Ok((ord, b)),
                |_| 0,
            )
            .unwrap();
        assert_eq!(keys[0].0, binding.values["very_long_column_alpha_name"]);
        tracker.reset();
        decoded.push((ord, binding));
    }
    expected_rows.push((100, extra));
    assert_eq!(decoded, expected_rows);
    drop((r1, r2, r3, run1, run2, run3));
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn ordered_distinct_and_aggregate_stream_in_constant_memory_without_spill() {
    let mut catalog = Catalog::default();
    let label = catalog.get_or_create_label("Metric");
    // 120 rows with 40 distinct group keys, pre-sorted via SortExec; both
    // DistinctExec and AggregateExec must run in O(1) blocking memory.
    let store = store::ReadFixture {
        nodes: (0..120)
            .map(|id| NodeRecord {
                id: NodeId(id as u64),
                labels: [label].into_iter().collect(),
                properties: BTreeMap::from([
                    ("grp".into(), Value::Int((id % 40) as i64)),
                    ("val".into(), Value::Int(id as i64)),
                ]),
            })
            .collect(),
        ..Default::default()
    };
    let sorted_grp = PhysicalPlan::SortExec {
        items: vec![SortItem {
            key: SortKey::Column("grp".into()),
            direction: SortDirection::Asc,
        }],
        input: Box::new(PhysicalPlan::ProjectExec {
            items: vec![Projection {
                name: "grp".into(),
                expression: ProjectionExpression::Property {
                    variable: "m".into(),
                    property: "grp".into(),
                },
            }],
            input: Box::new(PhysicalPlan::SeqNodeScan {
                variable: "m".into(),
                label: "Metric".into(),
            }),
        }),
    };
    let distinct_plan = PhysicalPlan::DistinctExec {
        input: Box::new(sorted_grp),
    };
    let memory = ExecutionMemoryConfig {
        query_memory_bytes: nz(4 * 1024 * 1024),
        blocking_operator_bytes: nz(128 * 1024),
        batch_payload_bytes: nz(128 * 1024),
        batch_rows: nz(16),
        ..Default::default()
    };
    let ledger = QueryMemoryLedger::new(memory.query_memory_bytes);
    let observer = QueryExecutionObserver::new(&distinct_plan);
    let mut distinct_vals = Vec::new();
    run_plan_with_observer(
        &distinct_plan,
        TestRun {
            catalog: &catalog,
            store: &store,
            memory: &memory,
            ledger: &ledger,
            observer: &observer,
            host_scorer: None,
            execution_limit: ExecutionLimit::unlimited(),
        },
        &mut |batch| {
            for row in batch {
                distinct_vals.push(row.values["grp"].clone());
            }
            Ok(BatchControl::Continue)
        },
    )
    .unwrap();
    let expected: Vec<Value> = (0..40).map(Value::Int).collect();
    assert_eq!(distinct_vals, expected);
    let distinct_report = observer
        .into_reports()
        .blocking_memory
        .into_iter()
        .find(|r| r.operator == "DistinctExec")
        .unwrap();
    assert_eq!(distinct_report.spill_run_count, 0);
    // O(1)-row state holds only a single previous row (< 1 KiB).
    assert!(distinct_report.peak_tracked_bytes < 1024);

    // Ordered grouped AggregateExec over SortExec
    let sorted_grp_val = PhysicalPlan::SortExec {
        items: vec![SortItem {
            key: SortKey::Column("grp".into()),
            direction: SortDirection::Asc,
        }],
        input: Box::new(PhysicalPlan::ProjectExec {
            items: vec![
                Projection {
                    name: "grp".into(),
                    expression: ProjectionExpression::Property {
                        variable: "m".into(),
                        property: "grp".into(),
                    },
                },
                Projection {
                    name: "val".into(),
                    expression: ProjectionExpression::Property {
                        variable: "m".into(),
                        property: "val".into(),
                    },
                },
            ],
            input: Box::new(PhysicalPlan::SeqNodeScan {
                variable: "m".into(),
                label: "Metric".into(),
            }),
        }),
    };
    let agg_plan = PhysicalPlan::AggregateExec {
        group_keys: vec![Projection {
            name: "grp".into(),
            expression: ProjectionExpression::Column("grp".into()),
        }],
        items: vec![
            Aggregation {
                name: "cnt".into(),
                function: AggregateFunction::Count,
                distinct: false,
                target: AggregateTarget::All,
            },
            Aggregation {
                name: "total".into(),
                function: AggregateFunction::Sum,
                distinct: false,
                target: AggregateTarget::Column("val".into()),
            },
        ],
        graph_keys: GraphGroupKeys::Values,
        input: Box::new(sorted_grp_val),
    };
    let ledger = QueryMemoryLedger::new(memory.query_memory_bytes);
    let observer = QueryExecutionObserver::new(&agg_plan);
    let mut agg_rows = Vec::new();
    run_plan_with_observer(
        &agg_plan,
        TestRun {
            catalog: &catalog,
            store: &store,
            memory: &memory,
            ledger: &ledger,
            observer: &observer,
            host_scorer: None,
            execution_limit: ExecutionLimit::unlimited(),
        },
        &mut |batch| {
            for row in batch {
                agg_rows.push((
                    row.values["grp"].clone(),
                    row.values["cnt"].clone(),
                    row.values["total"].clone(),
                ));
            }
            Ok(BatchControl::Continue)
        },
    )
    .unwrap();
    assert_eq!(agg_rows.len(), 40);
    for g in 0..40i64 {
        let sum = g + (g + 40) + (g + 80);
        assert_eq!(
            agg_rows[g as usize],
            (Value::Int(g), Value::Int(3), Value::Int(sum))
        );
    }
    let agg_report = observer
        .into_reports()
        .blocking_memory
        .into_iter()
        .find(|r| r.operator == "AggregateExec")
        .unwrap();
    assert_eq!(agg_report.spill_run_count, 0);
    // O(1)-group state holds only a single active group accumulator (< 2 KiB).
    assert!(agg_report.peak_tracked_bytes < 2048);
    assert_eq!(ledger.snapshot().used_bytes, 0);
}

#[test]
fn multi_label_scans_bypass_single_label_projected_routing_and_match_exact_rows() {
    let mut catalog = Catalog::default();
    let label_a = catalog.get_or_create_label("MultiA");
    let label_b = catalog.get_or_create_label("MultiB");
    let label_c = catalog.get_or_create_label("MultiC");
    let store = store::ReadFixture {
        nodes: (0..6u64)
            .map(|id| {
                let label = match id % 3 {
                    0 => label_a,
                    1 => label_b,
                    _ => label_c,
                };
                NodeRecord {
                    id: NodeId(id),
                    labels: std::collections::BTreeSet::from([label]),
                    properties: BTreeMap::from([
                        ("code".into(), Value::Int(id as i64)),
                        ("unused".into(), Value::String("Z".repeat(256))),
                    ]),
                }
            })
            .collect(),
        ..Default::default()
    };
    let memory = ExecutionMemoryConfig::default();

    // Disjunction label pattern ("MultiA:MultiB") matches nodes with MultiA or
    // MultiB (codes 0, 1, 3, 4) and excludes MultiC (codes 2, 5).
    let seq_plan = PhysicalPlan::ProjectExec {
        items: vec![Projection {
            name: "code".into(),
            expression: ProjectionExpression::Property {
                variable: "n".into(),
                property: "code".into(),
            },
        }],
        input: Box::new(PhysicalPlan::SeqNodeScan {
            variable: "n".into(),
            label: "MultiA:MultiB".into(),
        }),
    };
    let ledger = QueryMemoryLedger::new(memory.query_memory_bytes);
    let observer = QueryExecutionObserver::new(&seq_plan);
    let mut codes = Vec::new();
    run_plan_with_observer(
        &seq_plan,
        TestRun {
            catalog: &catalog,
            store: &store,
            memory: &memory,
            ledger: &ledger,
            observer: &observer,
            host_scorer: None,
            execution_limit: ExecutionLimit::unlimited(),
        },
        &mut |batch| {
            for row in batch {
                codes.push(row.values["code"].clone());
            }
            Ok(BatchControl::Continue)
        },
    )
    .unwrap();
    assert_eq!(
        codes,
        vec![Value::Int(0), Value::Int(1), Value::Int(3), Value::Int(4)]
    );
    assert_eq!(ledger.snapshot().used_bytes, 0);

    // Indexed seek on single label ("MultiB") uses projected index routing and matches node 1.
    let seek_plan = PhysicalPlan::ProjectExec {
        items: vec![Projection {
            name: "code".into(),
            expression: ProjectionExpression::Property {
                variable: "n".into(),
                property: "code".into(),
            },
        }],
        input: Box::new(PhysicalPlan::IndexNodeSeek {
            variable: "n".into(),
            label: "MultiB".into(),
            property: "code".into(),
            value: Value::Int(1),
        }),
    };
    let ledger = QueryMemoryLedger::new(memory.query_memory_bytes);
    let observer = QueryExecutionObserver::new(&seek_plan);
    let mut seek_codes = Vec::new();
    run_plan_with_observer(
        &seek_plan,
        TestRun {
            catalog: &catalog,
            store: &store,
            memory: &memory,
            ledger: &ledger,
            observer: &observer,
            host_scorer: None,
            execution_limit: ExecutionLimit::unlimited(),
        },
        &mut |batch| {
            for row in batch {
                seek_codes.push(row.values["code"].clone());
            }
            Ok(BatchControl::Continue)
        },
    )
    .unwrap();
    assert_eq!(seek_codes, vec![Value::Int(1)]);
    assert_eq!(ledger.snapshot().used_bytes, 0);

    // Unlabeled scan ("") matches all 6 nodes.
    let unlabeled_plan = PhysicalPlan::ProjectExec {
        items: vec![Projection {
            name: "code".into(),
            expression: ProjectionExpression::Property {
                variable: "n".into(),
                property: "code".into(),
            },
        }],
        input: Box::new(PhysicalPlan::SeqNodeScan {
            variable: "n".into(),
            label: String::new(),
        }),
    };
    let ledger = QueryMemoryLedger::new(memory.query_memory_bytes);
    let observer = QueryExecutionObserver::new(&unlabeled_plan);
    let mut all_codes = Vec::new();
    run_plan_with_observer(
        &unlabeled_plan,
        TestRun {
            catalog: &catalog,
            store: &store,
            memory: &memory,
            ledger: &ledger,
            observer: &observer,
            host_scorer: None,
            execution_limit: ExecutionLimit::unlimited(),
        },
        &mut |batch| {
            for row in batch {
                all_codes.push(row.values["code"].clone());
            }
            Ok(BatchControl::Continue)
        },
    )
    .unwrap();
    assert_eq!(all_codes.len(), 6);
    assert_eq!(ledger.snapshot().used_bytes, 0);
}

#[test]
fn distinct_with_limit_stops_early_and_bounds_peak_memory() {
    let mut catalog = Catalog::default();
    let label = catalog.get_or_create_label("Item");
    let count = 512usize;
    let payload = "p".repeat(512);
    let store = store::ReadFixture {
        nodes: (0..count)
            .map(|id| NodeRecord {
                id: NodeId(id as u64),
                labels: [label].into_iter().collect(),
                properties: BTreeMap::from([
                    ("id".into(), Value::Int(id as i64)),
                    (
                        "payload".into(),
                        Value::String(format!("{id:04}:{payload}")),
                    ),
                ]),
            })
            .collect(),
        ..Default::default()
    };
    let plan = PhysicalPlan::DistinctExec {
        input: Box::new(PhysicalPlan::ProjectExec {
            items: vec![Projection {
                name: "payload".into(),
                expression: ProjectionExpression::Property {
                    variable: "n".into(),
                    property: "payload".into(),
                },
            }],
            input: Box::new(PhysicalPlan::SeqNodeScan {
                variable: "n".into(),
                label: "Item".into(),
            }),
        }),
    };
    let memory = ExecutionMemoryConfig {
        query_memory_bytes: nz(4 * 1024 * 1024),
        blocking_operator_bytes: nz(16 * 1024),
        batch_payload_bytes: nz(64 * 1024),
        batch_rows: nz(16),
        ..Default::default()
    };

    // LIMIT 0 reads no input rows and reserves zero bytes.
    let ledger_zero = QueryMemoryLedger::new(memory.query_memory_bytes);
    let observer_zero = QueryExecutionObserver::new(&plan);
    let mut zero_rows = Vec::new();
    run_plan_with_observer(
        &plan,
        TestRun {
            catalog: &catalog,
            store: &store,
            memory: &memory,
            ledger: &ledger_zero,
            observer: &observer_zero,
            host_scorer: None,
            execution_limit: ExecutionLimit {
                output_rows: Some(0),
            },
        },
        &mut |batch| {
            zero_rows.extend(batch);
            Ok(BatchControl::Continue)
        },
    )
    .unwrap();
    assert!(zero_rows.is_empty());
    assert_eq!(ledger_zero.snapshot().used_bytes, 0);
    assert_eq!(ledger_zero.snapshot().peak_bytes, 0);

    // Measure full in-memory baseline (no LIMIT, ample budget) on the same 512 rows.
    let large_memory = ExecutionMemoryConfig {
        query_memory_bytes: nz(4 * 1024 * 1024),
        blocking_operator_bytes: nz(4 * 1024 * 1024),
        batch_payload_bytes: nz(1024 * 1024),
        batch_rows: nz(16),
        ..Default::default()
    };
    let baseline_ledger = QueryMemoryLedger::new(large_memory.query_memory_bytes);
    let baseline_observer = QueryExecutionObserver::new(&plan);
    let mut baseline_count = 0usize;
    run_plan_with_observer(
        &plan,
        TestRun {
            catalog: &catalog,
            store: &store,
            memory: &large_memory,
            ledger: &baseline_ledger,
            observer: &baseline_observer,
            host_scorer: None,
            execution_limit: ExecutionLimit::unlimited(),
        },
        &mut |batch| {
            baseline_count += batch.len();
            Ok(BatchControl::Continue)
        },
    )
    .unwrap();
    assert_eq!(baseline_count, count);
    let baseline_report = baseline_observer
        .into_reports()
        .blocking_memory
        .into_iter()
        .find(|r| r.operator == "DistinctExec")
        .unwrap();

    // Tight 16 KiB budget WITHOUT LIMIT must spill.
    let spill_ledger = QueryMemoryLedger::new(memory.query_memory_bytes);
    let spill_observer = QueryExecutionObserver::new(&plan);
    let mut spill_count = 0usize;
    run_plan_with_observer(
        &plan,
        TestRun {
            catalog: &catalog,
            store: &store,
            memory: &memory,
            ledger: &spill_ledger,
            observer: &spill_observer,
            host_scorer: None,
            execution_limit: ExecutionLimit::unlimited(),
        },
        &mut |batch| {
            spill_count += batch.len();
            Ok(BatchControl::Continue)
        },
    )
    .unwrap();
    assert_eq!(spill_count, count);
    let spill_report = spill_observer
        .into_reports()
        .blocking_memory
        .into_iter()
        .find(|r| r.operator == "DistinctExec")
        .unwrap();
    assert!(spill_report.spill_run_count > 0);

    // LIMIT 8 stops after the first 8 distinct rows without spilling or
    // reading the remaining 504 rows.
    let ledger = QueryMemoryLedger::new(memory.query_memory_bytes);
    let observer = QueryExecutionObserver::new(&plan);
    let mut rows = Vec::new();
    run_plan_with_observer(
        &plan,
        TestRun {
            catalog: &catalog,
            store: &store,
            memory: &memory,
            ledger: &ledger,
            observer: &observer,
            host_scorer: None,
            execution_limit: ExecutionLimit {
                output_rows: Some(8),
            },
        },
        &mut |batch| {
            for row in batch {
                rows.push(row.values["payload"].clone());
            }
            Ok(BatchControl::Continue)
        },
    )
    .unwrap();
    assert_eq!(rows.len(), 8);
    assert_eq!(rows[0], Value::String(format!("0000:{payload}")));
    assert_eq!(rows[7], Value::String(format!("0007:{payload}")));
    assert_eq!(ledger.snapshot().used_bytes, 0);
    let report = observer
        .into_reports()
        .blocking_memory
        .into_iter()
        .find(|r| r.operator == "DistinctExec")
        .unwrap();
    eprintln!(
        "distinct_baseline_512_mem: input_rows={} peak_tracked_bytes={} spill_run_count={} spilled_rows={}",
        baseline_report.input_rows,
        baseline_report.peak_tracked_bytes,
        baseline_report.spill_run_count,
        baseline_report.spilled_rows
    );
    eprintln!(
        "distinct_baseline_512_spill: input_rows={} peak_tracked_bytes={} spill_run_count={} spilled_rows={}",
        spill_report.input_rows,
        spill_report.peak_tracked_bytes,
        spill_report.spill_run_count,
        spill_report.spilled_rows
    );
    eprintln!(
        "distinct_limit_8: input_rows={} peak_tracked_bytes={} spill_run_count={} spilled_rows={}",
        report.input_rows, report.peak_tracked_bytes, report.spill_run_count, report.spilled_rows
    );
    assert_eq!(report.input_rows, 8);
    assert_eq!(report.spill_run_count, 0);
    assert_eq!(report.spilled_rows, 0);
    assert!(report.peak_tracked_bytes < 16 * 1024);
    assert!(report.peak_tracked_bytes * 16 < baseline_report.peak_tracked_bytes);
}

#[test]
fn aggregate_collect_distinct_deduplicates_incrementally_under_tight_budget() {
    let mut catalog = Catalog::default();
    let label = catalog.get_or_create_label("Event");
    let groups = 4usize;
    let distinct_tags = 16usize;
    let repeats = 32usize;
    let tag_pad = "t".repeat(240);
    let mut nodes = Vec::with_capacity(groups * distinct_tags * repeats);
    let mut id = 0u64;
    for r in 0..repeats {
        for t in 0..distinct_tags {
            for g in 0..groups {
                nodes.push(NodeRecord {
                    id: NodeId(id),
                    labels: [label].into_iter().collect(),
                    properties: BTreeMap::from([
                        ("grp".into(), Value::Int(g as i64)),
                        ("tag".into(), Value::String(format!("tag-{t:02}-{tag_pad}"))),
                        ("seq".into(), Value::Int((r * distinct_tags + t) as i64)),
                    ]),
                });
                id += 1;
            }
        }
    }
    let store = store::ReadFixture {
        nodes,
        ..Default::default()
    };
    let group_keys = vec![Projection {
        name: "grp".into(),
        expression: ProjectionExpression::Property {
            variable: "n".into(),
            property: "grp".into(),
        },
    }];
    let collect_distinct_plan = PhysicalPlan::AggregateExec {
        group_keys: group_keys.clone(),
        items: vec![Aggregation {
            name: "tags".into(),
            function: AggregateFunction::Collect,
            target: AggregateTarget::Property {
                variable: "n".into(),
                property: "tag".into(),
            },
            distinct: true,
        }],
        graph_keys: GraphGroupKeys::Values,
        input: Box::new(PhysicalPlan::SeqNodeScan {
            variable: "n".into(),
            label: "Event".into(),
        }),
    };
    let memory = ExecutionMemoryConfig {
        query_memory_bytes: nz(4 * 1024 * 1024),
        blocking_operator_bytes: nz(128 * 1024),
        batch_payload_bytes: nz(128 * 1024),
        batch_rows: nz(16),
        ..Default::default()
    };
    let ledger = QueryMemoryLedger::new(memory.query_memory_bytes);
    let observer = QueryExecutionObserver::new(&collect_distinct_plan);
    let mut rows = Vec::new();
    run_plan_with_observer(
        &collect_distinct_plan,
        TestRun {
            catalog: &catalog,
            store: &store,
            memory: &memory,
            ledger: &ledger,
            observer: &observer,
            host_scorer: None,
            execution_limit: ExecutionLimit::unlimited(),
        },
        &mut |batch| {
            rows.extend(batch);
            Ok(BatchControl::Continue)
        },
    )
    .unwrap();
    assert_eq!(rows.len(), groups);
    let expected_tags: Vec<Value> = (0..distinct_tags)
        .map(|t| Value::String(format!("tag-{t:02}-{tag_pad}")))
        .collect();
    for row in &rows {
        assert_eq!(row.values["tags"], Value::List(expected_tags.clone()));
    }
    assert_eq!(ledger.snapshot().used_bytes, 0);
    let report = observer
        .into_reports()
        .blocking_memory
        .into_iter()
        .find(|r| r.operator == "AggregateExec")
        .unwrap();
    eprintln!(
        "collect_distinct_2048_rows: input_rows={} peak_tracked_bytes={} spill_run_count={} spilled_rows={}",
        report.input_rows, report.peak_tracked_bytes, report.spill_run_count, report.spilled_rows
    );
    assert_eq!(report.spill_run_count, 0);
    assert_eq!(report.spilled_rows, 0);

    // Mixed COLLECT(DISTINCT tag) + non-distinct COLLECT(seq) must preserve
    // every row for COLLECT(seq) while deduplicating tag payloads.
    let mixed_plan = PhysicalPlan::AggregateExec {
        group_keys,
        items: vec![
            Aggregation {
                name: "tags".into(),
                function: AggregateFunction::Collect,
                target: AggregateTarget::Property {
                    variable: "n".into(),
                    property: "tag".into(),
                },
                distinct: true,
            },
            Aggregation {
                name: "seqs".into(),
                function: AggregateFunction::Collect,
                target: AggregateTarget::Property {
                    variable: "n".into(),
                    property: "seq".into(),
                },
                distinct: false,
            },
        ],
        graph_keys: GraphGroupKeys::Values,
        input: Box::new(PhysicalPlan::SeqNodeScan {
            variable: "n".into(),
            label: "Event".into(),
        }),
    };
    let expected_seqs: Vec<Value> = (0..(repeats * distinct_tags))
        .map(|s| Value::Int(s as i64))
        .collect();
    let mixed_ledger = QueryMemoryLedger::new(memory.query_memory_bytes);
    let mixed_observer = QueryExecutionObserver::new(&mixed_plan);
    let mut mixed_rows = Vec::new();
    run_plan_with_observer(
        &mixed_plan,
        TestRun {
            catalog: &catalog,
            store: &store,
            memory: &memory,
            ledger: &mixed_ledger,
            observer: &mixed_observer,
            host_scorer: None,
            execution_limit: ExecutionLimit::unlimited(),
        },
        &mut |batch| {
            mixed_rows.extend(batch);
            Ok(BatchControl::Continue)
        },
    )
    .unwrap();
    assert_eq!(mixed_rows.len(), groups);
    for row in &mixed_rows {
        assert_eq!(row.values["tags"], Value::List(expected_tags.clone()));
        assert_eq!(row.values["seqs"], Value::List(expected_seqs.clone()));
    }
    assert_eq!(mixed_ledger.snapshot().used_bytes, 0);
}

#[test]
fn vector_index_scan_prunes_unreferenced_wide_properties_and_flushes_cleanly() {
    struct MockVectorOutput(Vec<crate::external::VectorIndexExecutionRow>);
    impl crate::external::VectorIndexExecutionOutput for MockVectorOutput {
        fn row_count(&self) -> usize {
            self.0.len()
        }
        fn row(&self, ordinal: usize) -> Result<crate::external::VectorIndexExecutionRow> {
            Ok(self.0[ordinal])
        }
    }
    struct MockVectorExternal(Vec<crate::external::VectorIndexExecutionRow>);
    impl crate::external::ExternalReadOperator for MockVectorExternal {
        fn execute_vector_index(
            &mut self,
            _request: crate::external::VectorIndexExecutionRequest<'_>,
        ) -> Result<Box<dyn crate::external::VectorIndexExecutionOutput>> {
            Ok(Box::new(MockVectorOutput(self.0.clone())))
        }

        fn execute_vector_seed(
            &mut self,
            _request: crate::external::VectorSeedExecutionRequest<'_>,
        ) -> Result<crate::external::VectorSeedExecutionOutput> {
            Err(HawDBError::Execution(
                "unexpected vector seed call in vector index test".into(),
            ))
        }
    }

    let mut catalog = Catalog::default();
    let label = catalog.get_or_create_label("Doc");
    let wide_blob = "v".repeat(16 * 1024);
    let store = store::ReadFixture {
        supports_projected_node_scans: true,
        nodes: (0..8)
            .map(|id| NodeRecord {
                id: NodeId(id),
                labels: [label].into_iter().collect(),
                properties: BTreeMap::from([
                    ("id".into(), Value::Int(id as i64)),
                    (
                        "tenant".into(),
                        Value::String(if id % 2 == 0 { "t1" } else { "t2" }.into()),
                    ),
                    ("embedding_blob".into(), Value::String(wide_blob.clone())),
                ]),
            })
            .collect(),
        ..Default::default()
    };
    let candidates: Vec<_> = (0..8)
        .map(|id| crate::external::VectorIndexExecutionRow {
            node_id: NodeId(id),
            distance: 0.1 * (id as f64),
        })
        .collect();
    let parameters = BTreeMap::from([(
        "q".into(),
        Value::Vector(hawdb_core::Vector::new(&[1.0, 0.0]).unwrap()),
    )]);
    let scan = || {
        PhysicalPlan::VectorIndexScan(Box::new(hawdb_plan_cypher::VectorIndexScan {
            metric: Some(hawdb_core::VectorDistance::Cosine),
            index: "docs_vec".into(),
            embedding_parameter: "q".into(),
            candidate_limit: 8,
            top_k: 8,
            variable: "n".into(),
            distance_column: "distance".into(),
            node_visibility_predicate: Some(Predicate::PropertyEq {
                variable: "n".into(),
                property: "tenant".into(),
                value: Value::String("t1".into()),
            }),
            mode: hawdb_core::VectorIndexQueryMode::AnnWindow,
            eligible_variable: None,
            max_work: 0,
            input: None,
        }))
    };
    let projected_plan = PhysicalPlan::ProjectExec {
        items: vec![
            Projection {
                name: "id".into(),
                expression: ProjectionExpression::Property {
                    variable: "n".into(),
                    property: "id".into(),
                },
            },
            Projection {
                name: "distance".into(),
                expression: ProjectionExpression::Column("distance".into()),
            },
        ],
        input: Box::new(scan()),
    };
    let whole_plan = PhysicalPlan::ProjectExec {
        items: vec![
            Projection {
                name: "node".into(),
                expression: ProjectionExpression::Variable {
                    variable: "n".into(),
                },
            },
            Projection {
                name: "distance".into(),
                expression: ProjectionExpression::Column("distance".into()),
            },
        ],
        input: Box::new(scan()),
    };
    let run = |plan: &PhysicalPlan, memory: &ExecutionMemoryConfig, ledger: &QueryMemoryLedger| {
        let mut external = MockVectorExternal(candidates.clone());
        let external = BatchExternalReadAdapter::new(&mut external);
        let observer = QueryExecutionObserver::new(plan);
        let mut rows = Vec::new();
        execute_binding_batches(
            plan,
            BatchReadContext {
                catalog: &catalog,
                store: &store,
                memory,
                memory_ledger: ledger,
                parameters: &parameters,
                external: &external,
                observer: &observer,
                host_scorer: None,
                task_context: None,
            },
            ExecutionLimit::unlimited(),
            &mut |batch| {
                rows.extend(batch);
                Ok(BatchControl::Continue)
            },
        )
        .unwrap();
        rows
    };

    let memory = ExecutionMemoryConfig {
        query_memory_bytes: nz(512 * 1024),
        blocking_operator_bytes: nz(128 * 1024),
        batch_rows: nz(8),
        batch_payload_bytes: nz(64 * 1024),
        ..Default::default()
    };

    store.projected_node_reads.set(0);
    store.node_admissions.set(0);
    let projected_ledger = QueryMemoryLedger::new(memory.query_memory_bytes);
    let projected_rows = run(&projected_plan, &memory, &projected_ledger);
    assert_eq!(projected_rows.len(), 4);
    assert_eq!(
        projected_rows
            .iter()
            .map(|r| r.values["id"].clone())
            .collect::<Vec<_>>(),
        vec![Value::Int(0), Value::Int(2), Value::Int(4), Value::Int(6)]
    );
    assert_eq!(store.projected_node_reads.get(), 8);
    assert_eq!(projected_ledger.snapshot().used_bytes, 0);

    store.projected_node_reads.set(0);
    let whole_ledger = QueryMemoryLedger::new(memory.query_memory_bytes);
    let whole_rows = run(&whole_plan, &memory, &whole_ledger);
    assert_eq!(whole_rows.len(), 4);
    assert_eq!(store.projected_node_reads.get(), 0);
    assert_eq!(whole_ledger.snapshot().used_bytes, 0);
    assert!(
        whole_rows.iter().all(|row| matches!(
            &row.values["node"],
            Value::Map(m) if m.contains_key("embedding_blob")
        )),
        "whole node projection must retain embedding_blob"
    );

    let projected_snap = projected_ledger.snapshot();
    let whole_snap = whole_ledger.snapshot();
    let ext_peak = |snap: &crate::QueryMemoryLedgerSnapshot| {
        snap.classes
            .iter()
            .find(|c| c.class == QueryMemoryClass::ExternalRead)
            .map_or(0, |c| c.peak_bytes)
    };
    let projected_ext = ext_peak(&projected_snap);
    let whole_ext = ext_peak(&whole_snap);
    assert!(
        projected_ext < whole_ext / 2,
        "expected projected VectorIndexScan ExternalRead peak ({projected_ext}) << whole ({whole_ext})"
    );
    assert!(
        projected_snap.peak_bytes < whole_snap.peak_bytes / 2,
        "expected projected VectorIndexScan peak ({}) << whole peak ({})",
        projected_snap.peak_bytes,
        whole_snap.peak_bytes
    );

    // Exercise flush_first retry path with a tight batch payload budget.
    let tight_memory = ExecutionMemoryConfig {
        query_memory_bytes: nz(64 * 1024),
        blocking_operator_bytes: nz(32 * 1024),
        batch_rows: nz(8),
        batch_payload_bytes: nz(6 * 1024),
        ..Default::default()
    };
    let tight_ledger = QueryMemoryLedger::new(tight_memory.query_memory_bytes);
    let tight_rows = run(&projected_plan, &tight_memory, &tight_ledger);
    assert_eq!(tight_rows.len(), 4);
    assert_eq!(tight_ledger.snapshot().used_bytes, 0);
}

#[test]
fn relationship_seeded_node_scan_plan_analysis_and_fallback_prune_wide_properties() {
    let mut catalog = Catalog::default();
    let label = catalog.get_or_create_label("Doc");
    let wide_blob = "s".repeat(16 * 1024);
    let store = store::ReadFixture {
        supports_projected_node_scans: true,
        nodes: (0..8)
            .map(|id| NodeRecord {
                id: NodeId(id),
                labels: [label].into_iter().collect(),
                properties: BTreeMap::from([
                    ("id".into(), Value::Int(id as i64)),
                    ("embedding_blob".into(), Value::String(wide_blob.clone())),
                ]),
            })
            .collect(),
        ..Default::default()
    };
    let scan = || PhysicalPlan::RelationshipSeededNodeScan {
        variable: "n".into(),
        label: "Doc".into(),
        rel_type: "LINKS".into(),
        rel_properties: BTreeMap::from([("tag".into(), Value::String("hot".into()))]),
        rel_property_in: None,
        direction: RelationshipDirection::Outgoing,
    };
    let projected_plan = PhysicalPlan::ProjectExec {
        items: vec![Projection {
            name: "id".into(),
            expression: ProjectionExpression::Property {
                variable: "n".into(),
                property: "id".into(),
            },
        }],
        input: Box::new(scan()),
    };
    let whole_plan = PhysicalPlan::ProjectExec {
        items: vec![Projection {
            name: "node".into(),
            expression: ProjectionExpression::Variable {
                variable: "n".into(),
            },
        }],
        input: Box::new(scan()),
    };
    let count_plan = PhysicalPlan::ProjectExec {
        items: vec![Projection {
            name: "one".into(),
            expression: ProjectionExpression::Literal(Value::Int(1)),
        }],
        input: Box::new(scan()),
    };

    let projected_ann = crate::plan_analysis::PlanMemoryAnnotations::analyze(
        &projected_plan,
        &catalog,
        &store,
        true,
    );
    let PhysicalPlan::ProjectExec {
        input: projected_scan,
        ..
    } = &projected_plan
    else {
        unreachable!()
    };
    assert_eq!(
        projected_ann.node_property_projection(projected_scan),
        Some(&std::collections::BTreeSet::from(["id".to_string()]))
    );
    let whole_ann =
        crate::plan_analysis::PlanMemoryAnnotations::analyze(&whole_plan, &catalog, &store, true);
    let PhysicalPlan::ProjectExec {
        input: whole_scan, ..
    } = &whole_plan
    else {
        unreachable!()
    };
    assert_eq!(whole_ann.node_property_projection(whole_scan), None);
    let count_ann =
        crate::plan_analysis::PlanMemoryAnnotations::analyze(&count_plan, &catalog, &store, true);
    let PhysicalPlan::ProjectExec {
        input: count_scan, ..
    } = &count_plan
    else {
        unreachable!()
    };
    assert_eq!(
        count_ann.node_property_projection(count_scan),
        Some(&std::collections::BTreeSet::new())
    );

    let memory = ExecutionMemoryConfig {
        query_memory_bytes: nz(512 * 1024),
        blocking_operator_bytes: nz(128 * 1024),
        batch_rows: nz(8),
        batch_payload_bytes: nz(64 * 1024),
        ..Default::default()
    };
    let projected_ledger = QueryMemoryLedger::new(memory.query_memory_bytes);
    let observer = QueryExecutionObserver::new(&projected_plan);
    let mut projected_rows = Vec::new();
    run_plan_with_observer(
        &projected_plan,
        TestRun {
            catalog: &catalog,
            store: &store,
            memory: &memory,
            ledger: &projected_ledger,
            observer: &observer,
            host_scorer: None,
            execution_limit: ExecutionLimit::unlimited(),
        },
        &mut |batch| {
            projected_rows.extend(batch);
            Ok(BatchControl::Continue)
        },
    )
    .unwrap();
    assert_eq!(projected_rows.len(), 8);
    assert_eq!(projected_ledger.snapshot().used_bytes, 0);

    let whole_ledger = QueryMemoryLedger::new(memory.query_memory_bytes);
    let observer = QueryExecutionObserver::new(&whole_plan);
    let mut whole_rows = Vec::new();
    run_plan_with_observer(
        &whole_plan,
        TestRun {
            catalog: &catalog,
            store: &store,
            memory: &memory,
            ledger: &whole_ledger,
            observer: &observer,
            host_scorer: None,
            execution_limit: ExecutionLimit::unlimited(),
        },
        &mut |batch| {
            whole_rows.extend(batch);
            Ok(BatchControl::Continue)
        },
    )
    .unwrap();
    assert_eq!(whole_rows.len(), 8);
    assert_eq!(whole_ledger.snapshot().used_bytes, 0);
    let projected_snap = projected_ledger.snapshot();
    let whole_snap = whole_ledger.snapshot();
    let ext_peak = |snap: &crate::QueryMemoryLedgerSnapshot| {
        snap.classes
            .iter()
            .find(|c| c.class == QueryMemoryClass::ExternalRead)
            .map_or(0, |c| c.peak_bytes)
    };
    let projected_ext = ext_peak(&projected_snap);
    let whole_ext = ext_peak(&whole_snap);
    assert!(
        projected_ext < whole_ext / 2,
        "expected projected fallback ExternalRead peak ({projected_ext}) << whole ({whole_ext})"
    );
    assert!(
        projected_snap.peak_bytes < whole_snap.peak_bytes / 2,
        "expected projected fallback peak ({}) << whole peak ({})",
        projected_snap.peak_bytes,
        whole_snap.peak_bytes
    );
}

#[test]
fn deferred_hydration_applies_to_seed_vector_and_relationship_scans() {
    use std::collections::BTreeSet;

    struct MockVectorOutput(Vec<crate::external::VectorIndexExecutionRow>);
    impl crate::external::VectorIndexExecutionOutput for MockVectorOutput {
        fn row_count(&self) -> usize {
            self.0.len()
        }
        fn row(&self, ordinal: usize) -> Result<crate::external::VectorIndexExecutionRow> {
            Ok(self.0[ordinal])
        }
    }
    struct MockVectorExternal(Vec<crate::external::VectorIndexExecutionRow>);
    impl crate::external::ExternalReadOperator for MockVectorExternal {
        fn execute_vector_index(
            &mut self,
            _request: crate::external::VectorIndexExecutionRequest<'_>,
        ) -> Result<Box<dyn crate::external::VectorIndexExecutionOutput>> {
            Ok(Box::new(MockVectorOutput(self.0.clone())))
        }
        fn execute_vector_seed(
            &mut self,
            _request: crate::external::VectorSeedExecutionRequest<'_>,
        ) -> Result<crate::external::VectorSeedExecutionOutput> {
            Err(HawDBError::Execution("unexpected vector seed call".into()))
        }
    }

    let mut catalog = Catalog::default();
    let label = catalog.get_or_create_label("Doc");
    let wide_blob = "b".repeat(16 * 1024);
    let store = store::ReadFixture {
        supports_projected_node_scans: true,
        nodes: (0..8)
            .map(|id| NodeRecord {
                id: NodeId(id),
                labels: [label].into_iter().collect(),
                properties: BTreeMap::from([
                    ("id".into(), Value::Int(id as i64)),
                    ("rank".into(), Value::Int(id as i64)),
                    ("title".into(), Value::String("needle".into())),
                    (
                        "tenant".into(),
                        Value::String(if id % 2 == 0 { "t1" } else { "t2" }.into()),
                    ),
                    ("embedding_blob".into(), Value::String(wide_blob.clone())),
                ]),
            })
            .collect(),
        ..Default::default()
    };
    let memory = ExecutionMemoryConfig {
        query_memory_bytes: nz(512 * 1024),
        blocking_operator_bytes: nz(128 * 1024),
        batch_rows: nz(8),
        batch_payload_bytes: nz(64 * 1024),
        ..Default::default()
    };
    let vec_candidates: Vec<_> = (0..8)
        .map(|id| crate::external::VectorIndexExecutionRow {
            node_id: NodeId(id),
            distance: 0.1 * (id as f64),
        })
        .collect();
    let params = BTreeMap::from([
        ("query".into(), Value::String("needle".into())),
        (
            "q".into(),
            Value::Vector(hawdb_core::Vector::new(&[1.0, 0.0]).unwrap()),
        ),
    ]);
    let rank_desc = vec![SortItem {
        key: SortKey::Property {
            variable: "n".into(),
            property: "rank".into(),
        },
        direction: SortDirection::Desc,
    }];
    let project_blob = |input: PhysicalPlan, extra: Option<&str>| {
        let mut items = vec![
            Projection {
                name: "id".into(),
                expression: ProjectionExpression::Property {
                    variable: "n".into(),
                    property: "id".into(),
                },
            },
            Projection {
                name: "blob".into(),
                expression: ProjectionExpression::Property {
                    variable: "n".into(),
                    property: "embedding_blob".into(),
                },
            },
        ];
        if let Some(col) = extra {
            items.push(Projection {
                name: col.into(),
                expression: ProjectionExpression::Column(col.into()),
            });
        }
        PhysicalPlan::ProjectExec {
            items,
            input: Box::new(input),
        }
    };
    let run = |plan: &PhysicalPlan, ledger: &QueryMemoryLedger| {
        let mut external = MockVectorExternal(vec_candidates.clone());
        let external = BatchExternalReadAdapter::new(&mut external);
        let observer = QueryExecutionObserver::new(plan);
        let mut rows = Vec::new();
        execute_binding_batches(
            plan,
            BatchReadContext {
                catalog: &catalog,
                store: &store,
                memory: &memory,
                memory_ledger: ledger,
                parameters: &params,
                external: &external,
                observer: &observer,
                host_scorer: None,
                task_context: None,
            },
            ExecutionLimit::unlimited(),
            &mut |batch| {
                rows.extend(batch);
                Ok(BatchControl::Continue)
            },
        )
        .unwrap();
        (rows, observer.into_reports())
    };
    let expected_topn_ids = vec![Value::Int(6), Value::Int(4)];

    // 1. GraphSeedScan -> TopNExec -> ProjectExec(n.id, n.embedding_blob, score)
    let seed_plan = project_blob(
        PhysicalPlan::TopNExec {
            items: rank_desc.clone(),
            offset: 0,
            limit: 2,
            input: Box::new(PhysicalPlan::GraphSeedScan {
                query_parameter: "query".into(),
                label: "Doc".into(),
                variable: "n".into(),
                score_column: "score".into(),
                top_k: 8,
                node_visibility_predicate: Some(Predicate::PropertyEq {
                    variable: "n".into(),
                    property: "tenant".into(),
                    value: Value::String("t1".into()),
                }),
            }),
        },
        Some("score"),
    );
    let seed_ann =
        crate::plan_analysis::PlanMemoryAnnotations::analyze(&seed_plan, &catalog, &store, true);
    let PhysicalPlan::ProjectExec { input: topn, .. } = &seed_plan else {
        unreachable!()
    };
    let PhysicalPlan::TopNExec { input: scan, .. } = topn.as_ref() else {
        unreachable!()
    };
    let seed_deferred = seed_ann.deferred_hydration(topn).expect("deferred on TopN");
    assert_eq!(
        seed_deferred.nodes.get("n"),
        Some(&Some(BTreeSet::from([
            "id".to_string(),
            "embedding_blob".to_string()
        ])))
    );
    let seed_proj = seed_ann
        .node_property_projection(scan)
        .expect("projected GraphSeedScan");
    assert!(seed_proj.contains("tenant"));
    assert!(seed_proj.contains("rank"));
    assert!(!seed_proj.contains("embedding_blob"));
    for prop in crate::graph_seed::SCORED_PROPERTIES {
        assert!(seed_proj.contains(*prop));
    }
    store.projected_node_reads.set(0);
    let seed_ledger = QueryMemoryLedger::new(memory.query_memory_bytes);
    let (seed_rows, seed_reports) = run(&seed_plan, &seed_ledger);
    assert_eq!(
        seed_rows
            .iter()
            .map(|r| r.values["id"].clone())
            .collect::<Vec<_>>(),
        expected_topn_ids
    );
    assert!(seed_rows.iter().all(|r| {
        r.values["blob"] == Value::String(wide_blob.clone())
            && matches!(r.values["score"], Value::Float(s) if s > 0.0)
    }));
    assert_eq!(store.projected_node_reads.get(), 2);
    assert_eq!(seed_ledger.snapshot().used_bytes, 0);
    let seed_topn_peak = seed_reports
        .blocking_memory
        .into_iter()
        .find(|r| r.operator == "TopNExec")
        .unwrap()
        .peak_tracked_bytes;
    assert!(seed_topn_peak < 8 * 1024, "TopN peak {seed_topn_peak}");

    // IC9-shaped payload fallback belongs after the bounded sort.
    let prop = |name: &str| ProjectionExpression::Property {
        variable: "n".into(),
        property: name.into(),
    };
    let fallback = PhysicalPlan::TopNExec {
        items: vec![SortItem {
            key: SortKey::Column("rank".into()),
            direction: SortDirection::Desc,
        }],
        offset: 1,
        limit: 2,
        input: Box::new(PhysicalPlan::ProjectExec {
            items: vec![
                Projection {
                    name: "rank".into(),
                    expression: prop("rank"),
                },
                Projection {
                    name: "payload".into(),
                    expression: ProjectionExpression::Coalesce(vec![
                        prop("missing"),
                        prop("embedding_blob"),
                    ]),
                },
            ],
            input: scan.clone(),
        }),
    };
    let ann =
        crate::plan_analysis::PlanMemoryAnnotations::analyze(&fallback, &catalog, &store, true);
    let deferred = ann
        .deferred_hydration(&fallback)
        .expect("coalesced payload deferred");
    assert_eq!(
        deferred.nodes["n"],
        Some(BTreeSet::from(["missing".into(), "embedding_blob".into()]))
    );
    store.projected_node_reads.set(0);
    let ledger = QueryMemoryLedger::new(memory.query_memory_bytes);
    let (rows, _) = run(&fallback, &ledger);
    assert_eq!(rows.len(), 2);
    assert_eq!(rows[0].values["rank"], Value::Int(4));
    assert!(rows
        .iter()
        .all(|row| row.values["payload"] == Value::String(wide_blob.clone())));
    assert_eq!(store.projected_node_reads.get(), 2);

    // Aliasing guard: score_column == variable declines deferred hydration.
    let aliased_seed_plan = PhysicalPlan::ProjectExec {
        items: vec![Projection {
            name: "blob".into(),
            expression: ProjectionExpression::Property {
                variable: "n".into(),
                property: "embedding_blob".into(),
            },
        }],
        input: Box::new(PhysicalPlan::TopNExec {
            items: rank_desc.clone(),
            offset: 0,
            limit: 2,
            input: Box::new(PhysicalPlan::GraphSeedScan {
                query_parameter: "query".into(),
                label: "Doc".into(),
                variable: "n".into(),
                score_column: "n".into(),
                top_k: 8,
                node_visibility_predicate: None,
            }),
        }),
    };
    let aliased_seed_ann = crate::plan_analysis::PlanMemoryAnnotations::analyze(
        &aliased_seed_plan,
        &catalog,
        &store,
        true,
    );
    let PhysicalPlan::ProjectExec { input: topn, .. } = &aliased_seed_plan else {
        unreachable!()
    };
    assert!(aliased_seed_ann.deferred_hydration(topn).is_none());

    // GraphSeedScan -> AdjacencyExpandExec(n -> m) -> TopNExec defers both n and m.
    let expanded_seed_plan = PhysicalPlan::ProjectExec {
        items: vec![
            Projection {
                name: "n_blob".into(),
                expression: ProjectionExpression::Property {
                    variable: "n".into(),
                    property: "embedding_blob".into(),
                },
            },
            Projection {
                name: "m_blob".into(),
                expression: ProjectionExpression::Property {
                    variable: "m".into(),
                    property: "embedding_blob".into(),
                },
            },
            Projection {
                name: "score".into(),
                expression: ProjectionExpression::Column("score".into()),
            },
        ],
        input: Box::new(PhysicalPlan::TopNExec {
            items: vec![SortItem {
                key: SortKey::Property {
                    variable: "m".into(),
                    property: "rank".into(),
                },
                direction: SortDirection::Desc,
            }],
            offset: 0,
            limit: 1,
            input: Box::new(PhysicalPlan::AdjacencyExpandExec {
                source_variable: "n".into(),
                source_label: "Doc".into(),
                rel_variable: None,
                rel_type: "LINKS".into(),
                rel_properties: BTreeMap::new(),
                direction: RelationshipDirection::Outgoing,
                target_variable: "m".into(),
                target_label: "Doc".into(),
                min_hops: 1,
                max_hops: 1,
                optional: false,
                graph_budget: None,
                input: Box::new(PhysicalPlan::GraphSeedScan {
                    query_parameter: "query".into(),
                    label: "Doc".into(),
                    variable: "n".into(),
                    score_column: "score".into(),
                    top_k: 8,
                    node_visibility_predicate: None,
                }),
            }),
        }),
    };
    let expanded_ann = crate::plan_analysis::PlanMemoryAnnotations::analyze(
        &expanded_seed_plan,
        &catalog,
        &store,
        true,
    );
    let PhysicalPlan::ProjectExec { input: topn, .. } = &expanded_seed_plan else {
        unreachable!()
    };
    let expanded_deferred = expanded_ann
        .deferred_hydration(topn)
        .expect("deferred on expanded TopN");
    assert_eq!(
        expanded_deferred.nodes.get("n"),
        Some(&Some(BTreeSet::from(["embedding_blob".to_string()])))
    );
    assert_eq!(
        expanded_deferred.nodes.get("m"),
        Some(&Some(BTreeSet::from(["embedding_blob".to_string()])))
    );

    // 2. VectorIndexScan -> TopNExec -> ProjectExec(n.id, n.embedding_blob, distance)
    let vec_plan = project_blob(
        PhysicalPlan::TopNExec {
            items: rank_desc.clone(),
            offset: 0,
            limit: 2,
            input: Box::new(PhysicalPlan::VectorIndexScan(Box::new(
                hawdb_plan_cypher::VectorIndexScan {
                    metric: Some(hawdb_core::VectorDistance::Cosine),
                    index: "docs_vec".into(),
                    embedding_parameter: "q".into(),
                    candidate_limit: 8,
                    top_k: 8,
                    variable: "n".into(),
                    distance_column: "distance".into(),
                    node_visibility_predicate: Some(Predicate::PropertyEq {
                        variable: "n".into(),
                        property: "tenant".into(),
                        value: Value::String("t1".into()),
                    }),
                    mode: hawdb_core::VectorIndexQueryMode::AnnWindow,
                    eligible_variable: None,
                    max_work: 0,
                    input: None,
                },
            ))),
        },
        Some("distance"),
    );
    let vec_ann =
        crate::plan_analysis::PlanMemoryAnnotations::analyze(&vec_plan, &catalog, &store, true);
    let PhysicalPlan::ProjectExec { input: topn, .. } = &vec_plan else {
        unreachable!()
    };
    let PhysicalPlan::TopNExec { input: scan, .. } = topn.as_ref() else {
        unreachable!()
    };
    assert_eq!(
        vec_ann
            .deferred_hydration(topn)
            .expect("deferred on Vector TopN")
            .nodes
            .get("n"),
        Some(&Some(BTreeSet::from([
            "id".to_string(),
            "embedding_blob".to_string()
        ])))
    );
    assert_eq!(
        vec_ann.node_property_projection(scan),
        Some(&BTreeSet::from(["rank".to_string(), "tenant".to_string()]))
    );
    store.projected_node_reads.set(0);
    let vec_ledger = QueryMemoryLedger::new(memory.query_memory_bytes);
    let (vec_rows, vec_reports) = run(&vec_plan, &vec_ledger);
    assert_eq!(
        vec_rows
            .iter()
            .map(|r| r.values["id"].clone())
            .collect::<Vec<_>>(),
        expected_topn_ids
    );
    assert_eq!(
        vec_rows
            .iter()
            .map(|r| r.values["distance"].clone())
            .collect::<Vec<_>>(),
        vec![Value::Float(0.1 * 6.0), Value::Float(0.1 * 4.0)]
    );
    assert!(vec_rows
        .iter()
        .all(|r| r.values["blob"] == Value::String(wide_blob.clone())));
    // 8 narrow scan reads + 2 deferred hydrations for surviving rows.
    assert_eq!(store.projected_node_reads.get(), 10);
    assert_eq!(vec_ledger.snapshot().used_bytes, 0);
    let vec_topn_peak = vec_reports
        .blocking_memory
        .into_iter()
        .find(|r| r.operator == "TopNExec")
        .unwrap()
        .peak_tracked_bytes;
    assert!(vec_topn_peak < 8 * 1024, "Vector TopN peak {vec_topn_peak}");

    // Aliasing guard: distance_column == variable declines deferred hydration.
    let aliased_vec_plan = PhysicalPlan::ProjectExec {
        items: vec![Projection {
            name: "blob".into(),
            expression: ProjectionExpression::Property {
                variable: "n".into(),
                property: "embedding_blob".into(),
            },
        }],
        input: Box::new(PhysicalPlan::TopNExec {
            items: rank_desc.clone(),
            offset: 0,
            limit: 2,
            input: Box::new(PhysicalPlan::VectorIndexScan(Box::new(
                hawdb_plan_cypher::VectorIndexScan {
                    metric: Some(hawdb_core::VectorDistance::Cosine),
                    index: "docs_vec".into(),
                    embedding_parameter: "q".into(),
                    candidate_limit: 8,
                    top_k: 8,
                    variable: "n".into(),
                    distance_column: "n".into(),
                    node_visibility_predicate: None,
                    mode: hawdb_core::VectorIndexQueryMode::AnnWindow,
                    eligible_variable: None,
                    max_work: 0,
                    input: None,
                },
            ))),
        }),
    };
    let aliased_vec_ann = crate::plan_analysis::PlanMemoryAnnotations::analyze(
        &aliased_vec_plan,
        &catalog,
        &store,
        true,
    );
    let PhysicalPlan::ProjectExec { input: topn, .. } = &aliased_vec_plan else {
        unreachable!()
    };
    assert!(aliased_vec_ann.deferred_hydration(topn).is_none());

    // 3. RelationshipSeededNodeScan -> TopNExec and LimitExec(offset, limit)
    let rel_scan = || PhysicalPlan::RelationshipSeededNodeScan {
        variable: "n".into(),
        label: "Doc".into(),
        rel_type: "LINKS".into(),
        rel_properties: BTreeMap::from([("tag".into(), Value::String("hot".into()))]),
        rel_property_in: None,
        direction: RelationshipDirection::Outgoing,
    };
    let rel_topn_plan = project_blob(
        PhysicalPlan::TopNExec {
            items: rank_desc,
            offset: 0,
            limit: 2,
            input: Box::new(rel_scan()),
        },
        None,
    );
    let rel_topn_ann = crate::plan_analysis::PlanMemoryAnnotations::analyze(
        &rel_topn_plan,
        &catalog,
        &store,
        true,
    );
    let PhysicalPlan::ProjectExec { input: topn, .. } = &rel_topn_plan else {
        unreachable!()
    };
    let PhysicalPlan::TopNExec { input: scan, .. } = topn.as_ref() else {
        unreachable!()
    };
    assert_eq!(
        rel_topn_ann
            .deferred_hydration(topn)
            .expect("deferred on rel-seeded TopN")
            .nodes
            .get("n"),
        Some(&Some(BTreeSet::from([
            "id".to_string(),
            "embedding_blob".to_string()
        ])))
    );
    assert_eq!(
        rel_topn_ann.node_property_projection(scan),
        Some(&BTreeSet::from(["rank".to_string()]))
    );
    store.projected_node_reads.set(0);
    let rel_topn_ledger = QueryMemoryLedger::new(memory.query_memory_bytes);
    let (rel_topn_rows, rel_topn_reports) = run(&rel_topn_plan, &rel_topn_ledger);
    assert_eq!(
        rel_topn_rows
            .iter()
            .map(|r| r.values["id"].clone())
            .collect::<Vec<_>>(),
        vec![Value::Int(7), Value::Int(6)]
    );
    assert!(rel_topn_rows
        .iter()
        .all(|r| r.values["blob"] == Value::String(wide_blob.clone())));
    assert_eq!(store.projected_node_reads.get(), 2);
    assert_eq!(rel_topn_ledger.snapshot().used_bytes, 0);
    let rel_topn_peak = rel_topn_reports
        .blocking_memory
        .into_iter()
        .find(|r| r.operator == "TopNExec")
        .unwrap()
        .peak_tracked_bytes;
    assert!(
        rel_topn_peak < 8 * 1024,
        "Rel-seeded TopN peak {rel_topn_peak}"
    );

    let rel_limit_plan = project_blob(
        PhysicalPlan::LimitExec {
            offset: 4,
            limit: Some(2),
            input: Box::new(rel_scan()),
        },
        None,
    );
    let rel_limit_ann = crate::plan_analysis::PlanMemoryAnnotations::analyze(
        &rel_limit_plan,
        &catalog,
        &store,
        true,
    );
    let PhysicalPlan::ProjectExec { input: limit, .. } = &rel_limit_plan else {
        unreachable!()
    };
    let PhysicalPlan::LimitExec { input: scan, .. } = limit.as_ref() else {
        unreachable!()
    };
    assert_eq!(
        rel_limit_ann
            .deferred_hydration(limit)
            .expect("deferred on rel-seeded Limit")
            .nodes
            .get("n"),
        Some(&Some(BTreeSet::from([
            "id".to_string(),
            "embedding_blob".to_string()
        ])))
    );
    assert_eq!(
        rel_limit_ann.node_property_projection(scan),
        Some(&BTreeSet::new())
    );
    store.projected_node_reads.set(0);
    let rel_limit_ledger = QueryMemoryLedger::new(memory.query_memory_bytes);
    let (rel_limit_rows, _) = run(&rel_limit_plan, &rel_limit_ledger);
    assert_eq!(
        rel_limit_rows
            .iter()
            .map(|r| r.values["id"].clone())
            .collect::<Vec<_>>(),
        vec![Value::Int(4), Value::Int(5)]
    );
    assert!(rel_limit_rows
        .iter()
        .all(|r| r.values["blob"] == Value::String(wide_blob.clone())));
    assert_eq!(store.projected_node_reads.get(), 2);
    assert_eq!(rel_limit_ledger.snapshot().used_bytes, 0);
}

#[test]
fn thread_repair_stats_respects_execution_limit_and_bounds_memory() {
    let mut catalog = Catalog::default();
    let thread_label = catalog.get_or_create_label("Thread");
    let identity_label = catalog.get_or_create_label("ThreadIdentity");
    let message_label = catalog.get_or_create_label("Message");
    let memory_label = catalog.get_or_create_label("Memory");
    let contains = catalog.get_or_create_rel_type("CONTAINS");
    let compacts_to = catalog.get_or_create_rel_type("COMPACTS_TO");

    let mut nodes = Vec::new();
    let mut relationships = Vec::new();
    let mut next_node = 0u64;
    let mut next_rel = 0u64;
    let pad = "p".repeat(1024);

    // Insert 48 threads in reverse id order so the bounded heap must evict repeatedly.
    // Total state across all 48 threads + 48 identities exceeds the 16 KiB budget,
    // while keeping only the smallest 3 threads and their identity keys fits comfortably.
    for idx in (0..48usize).rev() {
        let tid = format!("thread-{idx:03}-{pad}");
        let node_id = NodeId(next_node);
        next_node += 1;
        nodes.push(NodeRecord {
            id: node_id,
            labels: [thread_label].into_iter().collect(),
            properties: BTreeMap::from([
                ("id".into(), Value::String(tid.clone())),
                (
                    "thread_id".into(),
                    Value::String(format!("logical-{idx:03}")),
                ),
                ("message_count".into(), Value::Int(idx as i64)),
            ]),
        });
        let identity_copies = if idx < 3 { idx + 1 } else { 1 };
        for copy in 0..identity_copies {
            nodes.push(NodeRecord {
                id: NodeId(next_node),
                labels: [identity_label].into_iter().collect(),
                properties: BTreeMap::from([
                    ("id".into(), Value::String(format!("ident-{idx:03}-{copy}"))),
                    ("thread_node_id".into(), Value::String(tid.clone())),
                ]),
            });
            next_node += 1;
        }
        if idx == 1 {
            let msg_id = NodeId(next_node);
            next_node += 1;
            nodes.push(NodeRecord {
                id: msg_id,
                labels: [message_label].into_iter().collect(),
                properties: BTreeMap::new(),
            });
            relationships.push(RelRecord {
                id: RelId(next_rel),
                source: node_id,
                target: msg_id,
                rel_type: contains,
                properties: BTreeMap::new(),
            });
            next_rel += 1;
        }
        if idx == 2 {
            let mem_id = NodeId(next_node);
            next_node += 1;
            nodes.push(NodeRecord {
                id: mem_id,
                labels: [memory_label].into_iter().collect(),
                properties: BTreeMap::new(),
            });
            relationships.push(RelRecord {
                id: RelId(next_rel),
                source: node_id,
                target: mem_id,
                rel_type: compacts_to,
                properties: BTreeMap::new(),
            });
            next_rel += 1;
        }
    }

    // Add a duplicate id for `thread-000` with a later scan ordinal to verify stable tie-breaking.
    let dup_tid = format!("thread-000-{pad}");
    nodes.push(NodeRecord {
        id: NodeId(next_node),
        labels: [thread_label].into_iter().collect(),
        properties: BTreeMap::from([
            ("id".into(), Value::String(dup_tid)),
            ("thread_id".into(), Value::String("logical-000-dup".into())),
            ("message_count".into(), Value::Int(999)),
        ]),
    });

    let store = store::ReadFixture {
        nodes,
        relationships,
        ..Default::default()
    };
    let plan = PhysicalPlan::ThreadRepairStatsExec {
        label: "Thread".into(),
        identity_label: "ThreadIdentity".into(),
        identity_ref_property: "thread_node_id".into(),
        thread_id_property: "id".into(),
        message_rel_type: "CONTAINS".into(),
        message_label: "Message".into(),
        memory_rel_type: "COMPACTS_TO".into(),
        memory_label: "Memory".into(),
    };
    let memory = ExecutionMemoryConfig {
        blocking_operator_bytes: nz(16 * 1024),
        batch_rows: nz(16),
        ..ExecutionMemoryConfig::default()
    };
    let observer = QueryExecutionObserver::default();

    // LIMIT 0 short-circuits without returning rows or retaining memory.
    let ledger0 = QueryMemoryLedger::new(memory.query_memory_bytes);
    let mut rows0 = Vec::new();
    run_plan_with_observer(
        &plan,
        TestRun {
            catalog: &catalog,
            store: &store,
            memory: &memory,
            ledger: &ledger0,
            observer: &observer,
            host_scorer: None,
            execution_limit: ExecutionLimit {
                output_rows: Some(0),
            },
        },
        &mut |batch| {
            rows0.extend(batch);
            Ok(BatchControl::Continue)
        },
    )
    .unwrap();
    assert!(rows0.is_empty());
    assert_eq!(ledger0.snapshot().used_bytes, 0);

    // Unlimited path fails closed under the tight 16 KiB budget.
    let ledger_unbounded = QueryMemoryLedger::new(memory.query_memory_bytes);
    let unbounded_err = run_plan_with_observer(
        &plan,
        TestRun {
            catalog: &catalog,
            store: &store,
            memory: &memory,
            ledger: &ledger_unbounded,
            observer: &observer,
            host_scorer: None,
            execution_limit: ExecutionLimit::unlimited(),
        },
        &mut |_| Ok(BatchControl::Continue),
    )
    .unwrap_err();
    assert!(
        unbounded_err
            .to_string()
            .contains("exceeds blocking_operator_bytes"),
        "unexpected error: {unbounded_err}"
    );

    // LIMIT 3 succeeds under the same 16 KiB budget and matches stable `id ASC` ordering.
    let ledger3 = QueryMemoryLedger::new(memory.query_memory_bytes);
    let mut rows3 = Vec::new();
    run_plan_with_observer(
        &plan,
        TestRun {
            catalog: &catalog,
            store: &store,
            memory: &memory,
            ledger: &ledger3,
            observer: &observer,
            host_scorer: None,
            execution_limit: ExecutionLimit {
                output_rows: Some(3),
            },
        },
        &mut |batch| {
            rows3.extend(batch);
            Ok(BatchControl::Continue)
        },
    )
    .unwrap();
    assert_eq!(rows3.len(), 3);
    assert_eq!(ledger3.snapshot().used_bytes, 0);
    assert_eq!(
        rows3[0].values["t.thread_id"],
        Value::String("logical-000".into())
    );
    assert_eq!(rows3[0].values["identity_refs"], Value::Int(1));
    assert_eq!(rows3[0].values["legacy_messages"], Value::Int(0));
    assert_eq!(rows3[0].values["COUNT(m)"], Value::Int(0));
    assert_eq!(
        rows3[1].values["t.thread_id"],
        Value::String("logical-000-dup".into())
    );
    assert_eq!(rows3[1].values["identity_refs"], Value::Int(1));
    assert_eq!(
        rows3[2].values["t.thread_id"],
        Value::String("logical-001".into())
    );
    assert_eq!(rows3[2].values["identity_refs"], Value::Int(2));
    assert_eq!(rows3[2].values["legacy_messages"], Value::Int(1));
    assert_eq!(rows3[2].values["COUNT(m)"], Value::Int(0));
}

#[test]
fn graph_match_hash_join_drops_unreferenced_import_column_and_releases_keys() {
    use hawdb_plan_cypher::{
        GraphBindingImport, GraphEntityKind, GraphMatchHashJoin, GraphMatchNode, GraphMatchProgram,
        GraphMatchStep,
    };

    let mut catalog = Catalog::default();
    let person = catalog.get_or_create_label("Person");
    let store = store::ReadFixture {
        nodes: vec![
            NodeRecord {
                id: NodeId(1),
                labels: [person].into_iter().collect(),
                properties: BTreeMap::from([
                    ("id".into(), Value::Int(10)),
                    ("bio".into(), Value::String("wide-payload-1".into())),
                ]),
            },
            NodeRecord {
                id: NodeId(2),
                labels: [person].into_iter().collect(),
                properties: BTreeMap::from([
                    ("id".into(), Value::Int(20)),
                    ("bio".into(), Value::String("wide-payload-2".into())),
                ]),
            },
        ],
        relationships: Vec::new(),
        ..Default::default()
    };
    let make_program =
        |predicate: Option<Predicate>, residual_order: Vec<usize>| GraphMatchProgram {
            imports: vec![GraphBindingImport {
                variable: "f".into(),
                column: "f".into(),
                kind: GraphEntityKind::Node,
            }],
            introduced: Vec::new(),
            projected_nodes: BTreeMap::from([(
                "f".into(),
                std::collections::BTreeSet::from(["id".to_string()]),
            )]),
            projected_relationships: BTreeMap::new(),
            steps: vec![GraphMatchStep::Node(GraphMatchNode {
                variable: "f".into(),
                label: "Person".into(),
                properties: BTreeMap::new(),
            })],
            predicate,
            predicate_steps: Vec::new(),
            edge_predicates: Vec::new(),
            optional: false,
            hash_join: Some(GraphMatchHashJoin {
                key: "f".into(),
                build_conjuncts: Vec::new(),
                residual_order,
                residual_placed: 0,
                probe_conjuncts: 0,
            }),
            id_set_conjuncts: Vec::new(),
            seeded_union: Vec::new(),
        };
    let probe_input = Box::new(PhysicalPlan::ProjectExec {
        items: vec![Projection {
            name: "f".into(),
            expression: ProjectionExpression::Variable {
                variable: "f".into(),
            },
        }],
        input: Box::new(PhysicalPlan::SeqNodeScan {
            variable: "f".into(),
            label: "Person".into(),
        }),
    });
    let prop_plan = PhysicalPlan::ProjectExec {
        items: vec![Projection {
            name: "fid".into(),
            expression: ProjectionExpression::Property {
                variable: "f".into(),
                property: "id".into(),
            },
        }],
        input: Box::new(PhysicalPlan::GraphMatchExec {
            program: make_program(None, Vec::new()),
            input: Some(probe_input.clone()),
        }),
    };
    let col_plan = PhysicalPlan::ProjectExec {
        items: vec![Projection {
            name: "out_f".into(),
            expression: ProjectionExpression::Column("f".into()),
        }],
        input: Box::new(PhysicalPlan::GraphMatchExec {
            program: make_program(None, Vec::new()),
            input: Some(probe_input.clone()),
        }),
    };
    let var_plan = PhysicalPlan::ProjectExec {
        items: vec![Projection {
            name: "out_f".into(),
            expression: ProjectionExpression::Variable {
                variable: "f".into(),
            },
        }],
        input: Box::new(PhysicalPlan::GraphMatchExec {
            program: make_program(None, Vec::new()),
            input: Some(probe_input.clone()),
        }),
    };
    let distinct_plan = PhysicalPlan::ProjectExec {
        items: vec![Projection {
            name: "fid".into(),
            expression: ProjectionExpression::Property {
                variable: "f".into(),
                property: "id".into(),
            },
        }],
        input: Box::new(PhysicalPlan::DistinctExec {
            input: Box::new(PhysicalPlan::GraphMatchExec {
                program: make_program(None, Vec::new()),
                input: Some(probe_input.clone()),
            }),
        }),
    };
    let residual_col_plan = PhysicalPlan::ProjectExec {
        items: vec![Projection {
            name: "fid".into(),
            expression: ProjectionExpression::Property {
                variable: "f".into(),
                property: "id".into(),
            },
        }],
        input: Box::new(PhysicalPlan::GraphMatchExec {
            program: make_program(
                Some(Predicate::ExpressionNotEq {
                    expression: ProjectionExpression::Column("f".into()),
                    value: ProjectionExpression::Literal(Value::Null),
                }),
                vec![0],
            ),
            input: Some(probe_input),
        }),
    };

    fn inner_gm(plan: &PhysicalPlan) -> &PhysicalPlan {
        match plan {
            PhysicalPlan::ProjectExec { input, .. } => match input.as_ref() {
                PhysicalPlan::DistinctExec { input } => input.as_ref(),
                other => other,
            },
            other => other,
        }
    }
    let ann_prop =
        crate::plan_analysis::PlanMemoryAnnotations::analyze(&prop_plan, &catalog, &store, true);
    assert!(ann_prop.graph_match_drop_import_column(inner_gm(&prop_plan)));
    let ann_col =
        crate::plan_analysis::PlanMemoryAnnotations::analyze(&col_plan, &catalog, &store, true);
    assert!(!ann_col.graph_match_drop_import_column(inner_gm(&col_plan)));
    let ann_var =
        crate::plan_analysis::PlanMemoryAnnotations::analyze(&var_plan, &catalog, &store, true);
    assert!(!ann_var.graph_match_drop_import_column(inner_gm(&var_plan)));
    let ann_distinct = crate::plan_analysis::PlanMemoryAnnotations::analyze(
        &distinct_plan,
        &catalog,
        &store,
        true,
    );
    assert!(!ann_distinct.graph_match_drop_import_column(inner_gm(&distinct_plan)));
    let ann_residual = crate::plan_analysis::PlanMemoryAnnotations::analyze(
        &residual_col_plan,
        &catalog,
        &store,
        true,
    );
    assert!(!ann_residual.graph_match_drop_import_column(inner_gm(&residual_col_plan)));

    let memory = ExecutionMemoryConfig::default();
    let ledger = QueryMemoryLedger::new(memory.query_memory_bytes);
    let observer = QueryExecutionObserver::new(&prop_plan);
    let mut rows = Vec::new();
    run_plan_with_observer(
        &prop_plan,
        TestRun {
            catalog: &catalog,
            store: &store,
            memory: &memory,
            ledger: &ledger,
            observer: &observer,
            host_scorer: None,
            execution_limit: ExecutionLimit::unlimited(),
        },
        &mut |batch| {
            rows.extend(batch);
            Ok(BatchControl::Continue)
        },
    )
    .unwrap();
    let mut fids: Vec<i64> = rows
        .into_iter()
        .map(|row| match row.values["fid"] {
            Value::Int(v) => v,
            ref other => panic!("unexpected fid: {other:?}"),
        })
        .collect();
    fids.sort_unstable();
    assert_eq!(fids, vec![10, 20]);
    assert_eq!(ledger.snapshot().used_bytes, 0);
}

#[test]
fn graph_match_hash_join_post_finish_build_spill_handles_match_optional_and_missing_node() {
    use crate::blocking::BindingBatchSource;
    use hawdb_core::RuntimeTaskContext;
    use hawdb_plan_cypher::{
        GraphBindingImport, GraphEntityKind, GraphMatchHashJoin, GraphMatchNode, GraphMatchProgram,
        GraphMatchStep,
    };
    use std::sync::{
        atomic::{AtomicU64, Ordering},
        Arc,
    };

    #[derive(Debug)]
    struct Target(AtomicU64);
    impl hawdb_core::RuntimeMemoryTarget for Target {
        fn target_bytes(&self, hard: u64) -> u64 {
            self.0.load(Ordering::Relaxed).min(hard)
        }
    }

    struct PressureProbeSource {
        batches: Vec<(Option<u64>, BindingBatch)>,
        target: Arc<Target>,
    }

    impl BindingBatchSource for PressureProbeSource {
        fn execute(
            &mut self,
            _input: &PhysicalPlan,
            _execution_limit: ExecutionLimit,
            emit: &mut dyn FnMut(BindingBatch) -> Result<BatchControl>,
        ) -> Result<BatchControl> {
            for (next_target, batch) in std::mem::take(&mut self.batches) {
                if let Some(bytes) = next_target {
                    self.target.0.store(bytes, Ordering::Relaxed);
                }
                if emit(batch)? == BatchControl::Stop {
                    return Ok(BatchControl::Stop);
                }
            }
            Ok(BatchControl::Continue)
        }
    }

    fn imported_node_probe(probe_tag: i64, node_id: i64) -> Binding {
        Binding::values(BTreeMap::from([
            ("tag".into(), Value::Int(probe_tag)),
            (
                "f".into(),
                Value::Map(BTreeMap::from([
                    ("_id".into(), Value::Int(node_id)),
                    (
                        "labels".into(),
                        Value::List(vec![Value::String("Person".into())]),
                    ),
                ])),
            ),
        ]))
    }

    let mut catalog = Catalog::default();
    let person = catalog.get_or_create_label("Person");
    let other = catalog.get_or_create_label("Other");
    let mut nodes: Vec<NodeRecord> = (1..=40)
        .map(|id| NodeRecord {
            id: NodeId(id),
            labels: [person].into_iter().collect(),
            properties: BTreeMap::from([
                ("id".into(), Value::Int(id as i64)),
                ("bio".into(), Value::String("x".repeat(2048))),
            ]),
        })
        .collect();
    // Node 100 exists in the snapshot under a different label, so it is absent
    // from the Person build table and must pad as an unmatched optional row.
    nodes.push(NodeRecord {
        id: NodeId(100),
        labels: [other].into_iter().collect(),
        properties: BTreeMap::from([("id".into(), Value::Int(100))]),
    });
    let store = store::ReadFixture {
        nodes,
        relationships: Vec::new(),
        ..Default::default()
    };

    let program = GraphMatchProgram {
        imports: vec![GraphBindingImport {
            variable: "f".into(),
            column: "f".into(),
            kind: GraphEntityKind::Node,
        }],
        introduced: vec!["tag_match".into()],
        projected_nodes: BTreeMap::from([(
            "f".into(),
            std::collections::BTreeSet::from(["id".to_string(), "bio".to_string()]),
        )]),
        projected_relationships: BTreeMap::new(),
        steps: vec![GraphMatchStep::Node(GraphMatchNode {
            variable: "f".into(),
            label: "Person".into(),
            properties: BTreeMap::new(),
        })],
        predicate: None,
        predicate_steps: Vec::new(),
        edge_predicates: Vec::new(),
        optional: true,
        hash_join: Some(GraphMatchHashJoin {
            key: "f".into(),
            build_conjuncts: Vec::new(),
            residual_order: Vec::new(),
            residual_placed: 0,
            probe_conjuncts: 0,
        }),
        id_set_conjuncts: Vec::new(),
        seeded_union: Vec::new(),
    };
    let dummy_input = PhysicalPlan::SeqNodeScan {
        variable: "f".into(),
        label: "Person".into(),
    };

    let spill_dir = std::env::temp_dir().join(format!(
        "hawdb-gm-hash-join-post-build-spill-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    std::fs::create_dir_all(&spill_dir).unwrap();
    let memory = ExecutionMemoryConfig {
        query_memory_bytes: nz(4 * 1024 * 1024),
        blocking_operator_bytes: nz(256 * 1024),
        batch_payload_bytes: nz(128 * 1024),
        batch_rows: nz(16),
        max_spill_bytes: NonZeroU64::new(16 * 1024 * 1024).unwrap(),
        max_spill_runs: nz(64),
        min_spill_free_bytes: NonZeroU64::MIN,
        spill_directory: spill_dir.clone(),
        ..ExecutionMemoryConfig::default()
    };

    // Case 1: build fits in memory (finish_build releases `keys`), probe #1
    // matches in memory, pressure drops to 0 and triggers spill across matching
    // probes once feedback refreshes, and the final probe is an unmatched
    // optional row routed through `keys.is_none() && table.is_spilled()`.
    let target = Arc::new(Target(AtomicU64::new(u64::MAX)));
    let task = RuntimeTaskContext::default().with_memory_target(target.clone());
    let ledger = QueryMemoryLedger::new(memory.query_memory_bytes);
    let observer = QueryExecutionObserver::new(&dummy_input);
    let parameters = BTreeMap::new();
    let mut external = NoExternalReadOperator;
    let external = BatchExternalReadAdapter::new(&mut external);
    let pressure_matches: Vec<Binding> = (0..80)
        .map(|index| imported_node_probe(2 + index, 1 + (index % 40)))
        .collect();
    let mut source = PressureProbeSource {
        batches: vec![
            (None, vec![imported_node_probe(1, 1)]),
            (Some(0), pressure_matches),
            (None, vec![imported_node_probe(1000, 100)]),
        ],
        target: target.clone(),
    };
    let mut rows = Vec::new();
    let batch_ctx = BatchReadContext {
        catalog: &catalog,
        store: &store,
        memory: &memory,
        memory_ledger: &ledger,
        parameters: &parameters,
        external: &external,
        observer: &observer,
        host_scorer: None,
        task_context: Some(&task),
    };
    crate::graph_match::stream_graph_match_spec(
        crate::graph_match::GraphMatchExecutionSpec {
            program: &program,
            input: Some(&dummy_input),
            drop_import_column: true,
        },
        &mut source,
        &store,
        batch_ctx.kernel_context(),
        ExecutionLimit::unlimited(),
        &mut |batch| {
            rows.extend(batch);
            Ok(BatchControl::Continue)
        },
    )
    .unwrap();

    let reports = observer.into_reports();
    let join_report = reports
        .blocking_memory
        .into_iter()
        .find(|report| report.operator == "GraphMatchExec hash join")
        .expect("hash join blocking memory report");
    assert!(
        join_report.spill_run_count > 0,
        "expected post-finish_build pressure to spill the hash join"
    );
    assert_eq!(rows.len(), 82);
    rows.sort_by_key(|row| match row.values["tag"] {
        Value::Int(tag) => tag,
        ref other => panic!("unexpected tag: {other:?}"),
    });
    // Matched rows (both pre-spill and post-spill) dropped the unreferenced
    // import column `f` and bound node `f`.
    for (idx, row) in rows[..81].iter().enumerate() {
        assert!(!row.values.contains_key("f"));
        let expected_id = if idx == 0 {
            1
        } else {
            1 + ((idx as u64 - 1) % 40)
        };
        assert_eq!(row.nodes.get("f").unwrap().id, NodeId(expected_id));
    }
    // Unmatched optional row was padded after spilling to disk.
    let unmatched = rows.last().unwrap();
    assert_eq!(unmatched.values.get("tag"), Some(&Value::Int(1000)));
    assert!(unmatched.nodes.get("f").is_none());
    assert_eq!(unmatched.values.get("tag_match"), Some(&Value::Null));
    assert_eq!(ledger.snapshot().used_bytes, 0);
    assert_eq!(memory.spill_pool_snapshot().unwrap().active_runs, 0);

    // Case 2: missing imported node after the post-finish_build spill transition
    // still fails with "bound node disappeared during MATCH".
    let target = Arc::new(Target(AtomicU64::new(u64::MAX)));
    let task = RuntimeTaskContext::default().with_memory_target(target.clone());
    let ledger = QueryMemoryLedger::new(memory.query_memory_bytes);
    let observer = QueryExecutionObserver::new(&dummy_input);
    let pressure_matches: Vec<Binding> = (0..80)
        .map(|index| imported_node_probe(1 + index, 1 + (index % 40)))
        .collect();
    let mut source = PressureProbeSource {
        batches: vec![
            (Some(0), pressure_matches),
            (None, vec![imported_node_probe(1000, 999)]),
        ],
        target,
    };
    let batch_ctx = BatchReadContext {
        catalog: &catalog,
        store: &store,
        memory: &memory,
        memory_ledger: &ledger,
        parameters: &parameters,
        external: &external,
        observer: &observer,
        host_scorer: None,
        task_context: Some(&task),
    };
    let err = crate::graph_match::stream_graph_match_spec(
        crate::graph_match::GraphMatchExecutionSpec {
            program: &program,
            input: Some(&dummy_input),
            drop_import_column: true,
        },
        &mut source,
        &store,
        batch_ctx.kernel_context(),
        ExecutionLimit::unlimited(),
        &mut |_batch| Ok(BatchControl::Continue),
    )
    .unwrap_err();
    assert!(
        err.to_string()
            .contains("bound node disappeared during MATCH"),
        "unexpected error: {err}"
    );
    assert_eq!(ledger.snapshot().used_bytes, 0);
    assert_eq!(memory.spill_pool_snapshot().unwrap().active_runs, 0);
    std::fs::remove_dir_all(&spill_dir).unwrap();
}

#[test]
fn skip_dropped_import_node_value_preserves_semantics_and_skips_materialization() {
    use hawdb_plan_cypher::{
        GraphBindingImport, GraphEntityKind, GraphMatchHashJoin, GraphMatchNode, GraphMatchProgram,
        GraphMatchStep,
    };

    let mut catalog = Catalog::default();
    let person = catalog.get_or_create_label("Person");
    let store = store::ReadFixture {
        nodes: vec![
            NodeRecord {
                id: NodeId(1),
                labels: [person].into_iter().collect(),
                properties: BTreeMap::from([
                    ("id".into(), Value::Int(10)),
                    ("bio".into(), Value::String("wide-payload-1".into())),
                ]),
            },
            NodeRecord {
                id: NodeId(2),
                labels: [person].into_iter().collect(),
                properties: BTreeMap::from([
                    ("id".into(), Value::Int(20)),
                    ("bio".into(), Value::String("wide-payload-2".into())),
                ]),
            },
        ],
        relationships: Vec::new(),
        ..Default::default()
    };
    let make_program =
        |predicate: Option<Predicate>, residual_order: Vec<usize>| GraphMatchProgram {
            imports: vec![GraphBindingImport {
                variable: "f".into(),
                column: "f".into(),
                kind: GraphEntityKind::Node,
            }],
            introduced: Vec::new(),
            projected_nodes: BTreeMap::from([(
                "f".into(),
                std::collections::BTreeSet::from(["id".to_string()]),
            )]),
            projected_relationships: BTreeMap::new(),
            steps: vec![GraphMatchStep::Node(GraphMatchNode {
                variable: "f".into(),
                label: "Person".into(),
                properties: BTreeMap::new(),
            })],
            predicate,
            predicate_steps: Vec::new(),
            edge_predicates: Vec::new(),
            optional: false,
            hash_join: Some(GraphMatchHashJoin {
                key: "f".into(),
                build_conjuncts: Vec::new(),
                residual_order,
                residual_placed: 0,
                probe_conjuncts: 0,
            }),
            id_set_conjuncts: Vec::new(),
            seeded_union: Vec::new(),
        };
    let same_name_proj = Box::new(PhysicalPlan::ProjectExec {
        items: vec![Projection {
            name: "f".into(),
            expression: ProjectionExpression::Variable {
                variable: "f".into(),
            },
        }],
        input: Box::new(PhysicalPlan::SeqNodeScan {
            variable: "f".into(),
            label: "Person".into(),
        }),
    });
    let rename_proj = Box::new(PhysicalPlan::ProjectExec {
        items: vec![Projection {
            name: "g".into(),
            expression: ProjectionExpression::Variable {
                variable: "f".into(),
            },
        }],
        input: Box::new(PhysicalPlan::SeqNodeScan {
            variable: "f".into(),
            label: "Person".into(),
        }),
    });
    let shadow_proj = Box::new(PhysicalPlan::ProjectExec {
        items: vec![Projection {
            name: "f".into(),
            expression: ProjectionExpression::MapLiteral(vec![(
                "id".into(),
                ProjectionExpression::Literal(Value::Int(99)),
            )]),
        }],
        input: Box::new(PhysicalPlan::SeqNodeScan {
            variable: "f".into(),
            label: "Person".into(),
        }),
    });
    let wrap_gm = |input: Box<PhysicalPlan>, predicate: Option<Predicate>| {
        let residual_order = if predicate.is_some() {
            vec![0]
        } else {
            Vec::new()
        };
        PhysicalPlan::ProjectExec {
            items: vec![Projection {
                name: "fid".into(),
                expression: ProjectionExpression::Property {
                    variable: "f".into(),
                    property: "id".into(),
                },
            }],
            input: Box::new(PhysicalPlan::GraphMatchExec {
                program: make_program(predicate, residual_order),
                input: Some(input),
            }),
        }
    };
    fn inner_proj(plan: &PhysicalPlan) -> &PhysicalPlan {
        match plan {
            PhysicalPlan::ProjectExec { input, .. } => match input.as_ref() {
                PhysicalPlan::GraphMatchExec {
                    input: Some(inner), ..
                } => inner.as_ref(),
                other => other,
            },
            other => other,
        }
    }

    // (a) Same-name pass-through (`WITH f`) is annotated skippable, produces
    // exact output with GraphMatchExec internal predicates, and settles ledger.
    let skip_plan = wrap_gm(same_name_proj.clone(), None);
    let ann_skip =
        crate::plan_analysis::PlanMemoryAnnotations::analyze(&skip_plan, &catalog, &store, true);
    assert_eq!(
        ann_skip.project_skip_slot_values(inner_proj(&skip_plan)),
        Some(&std::collections::BTreeSet::from(["f".to_string()]))
    );

    let pred_plan = wrap_gm(
        same_name_proj,
        Some(Predicate::PropertyEq {
            variable: "f".into(),
            property: "id".into(),
            value: Value::Int(20),
        }),
    );
    let ann_pred =
        crate::plan_analysis::PlanMemoryAnnotations::analyze(&pred_plan, &catalog, &store, true);
    assert_eq!(
        ann_pred.project_skip_slot_values(inner_proj(&pred_plan)),
        Some(&std::collections::BTreeSet::from(["f".to_string()]))
    );

    let memory = ExecutionMemoryConfig::default();
    let ledger = QueryMemoryLedger::new(memory.query_memory_bytes);
    let mut fids = Vec::new();
    run_plan_with_observer(
        &skip_plan,
        TestRun {
            catalog: &catalog,
            store: &store,
            memory: &memory,
            ledger: &ledger,
            observer: &QueryExecutionObserver::new(&skip_plan),
            host_scorer: None,
            execution_limit: ExecutionLimit::unlimited(),
        },
        &mut |batch| {
            for row in batch {
                fids.push(row.values.get("fid").cloned().unwrap());
            }
            Ok(BatchControl::Continue)
        },
    )
    .unwrap();
    fids.sort_by_key(|v| match v {
        Value::Int(i) => *i,
        _ => -1,
    });
    assert_eq!(fids, vec![Value::Int(10), Value::Int(20)]);
    assert_eq!(ledger.snapshot().used_bytes, 0);

    let mut pred_fids = Vec::new();
    run_plan_with_observer(
        &pred_plan,
        TestRun {
            catalog: &catalog,
            store: &store,
            memory: &memory,
            ledger: &ledger,
            observer: &QueryExecutionObserver::new(&pred_plan),
            host_scorer: None,
            execution_limit: ExecutionLimit::unlimited(),
        },
        &mut |batch| {
            for row in batch {
                pred_fids.push(row.values.get("fid").cloned().unwrap());
            }
            Ok(BatchControl::Continue)
        },
    )
    .unwrap();
    assert_eq!(pred_fids, vec![Value::Int(20)]);
    assert_eq!(ledger.snapshot().used_bytes, 0);

    // (b) Rename (`WITH f AS g`) and (d-shadow) map literal (`WITH {id:99} AS f`)
    // are never marked skippable.
    let rename_plan = wrap_gm(rename_proj, None);
    let ann_rename =
        crate::plan_analysis::PlanMemoryAnnotations::analyze(&rename_plan, &catalog, &store, true);
    assert!(ann_rename
        .project_skip_slot_values(inner_proj(&rename_plan))
        .is_none());
    let shadow_plan = wrap_gm(shadow_proj, None);
    let ann_shadow =
        crate::plan_analysis::PlanMemoryAnnotations::analyze(&shadow_plan, &catalog, &store, true);
    assert!(ann_shadow
        .project_skip_slot_values(inner_proj(&shadow_plan))
        .is_none());

    // Direct transform check:
    // - row with node slot only -> skips writing values["f"], keeps nodes["f"]
    // - OPTIONAL MATCH NULL row (no node slot) -> writes values["f"] = Value::Null
    // - shadowed row (values["f"] already present) -> preserves shadowed value
    struct VecSource(Vec<Binding>);
    impl crate::pipeline::BindingBatchSource for VecSource {
        fn execute(
            &mut self,
            _: &PhysicalPlan,
            _: ExecutionLimit,
            emit: &mut dyn FnMut(BindingBatch) -> Result<BatchControl>,
        ) -> Result<BatchControl> {
            let mut batch = BindingBatch::with_capacity(self.0.len());
            for row in std::mem::take(&mut self.0) {
                batch.push(row);
            }
            emit(batch)
        }
    }
    let node_row = Binding {
        values: BTreeMap::new(),
        nodes: crate::binding::GraphSlots::from(BTreeMap::from([(
            "f".to_string(),
            store.nodes[0].clone(),
        )])),
        relationships: crate::binding::GraphSlots::default(),
    };
    let null_row = Binding {
        values: BTreeMap::from([("f".to_string(), Value::Null)]),
        nodes: crate::binding::GraphSlots::default(),
        relationships: crate::binding::GraphSlots::default(),
    };
    let shadowed_row = Binding {
        values: BTreeMap::from([("f".to_string(), Value::Int(99))]),
        nodes: crate::binding::GraphSlots::from(BTreeMap::from([(
            "f".to_string(),
            store.nodes[1].clone(),
        )])),
        relationships: crate::binding::GraphSlots::default(),
    };
    let skip_set = std::collections::BTreeSet::from(["f".to_string()]);
    let live_set = std::collections::BTreeSet::from(["f".to_string()]);
    let items = vec![Projection {
        name: "f".into(),
        expression: ProjectionExpression::Variable {
            variable: "f".into(),
        },
    }];
    let dummy = PhysicalPlan::SeqNodeScan {
        variable: "f".into(),
        label: "Person".into(),
    };
    let parameters = BTreeMap::new();
    let mut external = NoExternalReadOperator;
    let external = BatchExternalReadAdapter::new(&mut external);
    let observer = QueryExecutionObserver::new(&dummy);
    let batch_ctx = BatchReadContext {
        catalog: &catalog,
        store: &store,
        memory: &memory,
        memory_ledger: &ledger,
        parameters: &parameters,
        external: &external,
        observer: &observer,
        host_scorer: None,
        task_context: None,
    };
    let mut out = Vec::new();
    let mut source = VecSource(vec![node_row, null_row, shadowed_row]);
    crate::transform::stream_projection_batches_with_slot_policy(
        &items,
        &dummy,
        crate::transform::ProjectionSlotPolicy {
            live_slots: Some(&live_set),
            skip_slot_values: Some(&skip_set),
        },
        &mut source,
        batch_ctx.kernel_context(),
        ExecutionLimit::unlimited(),
        &mut |batch| {
            out.extend(batch);
            Ok(BatchControl::Continue)
        },
    )
    .unwrap();
    assert_eq!(out.len(), 3);
    assert!(!out[0].values.contains_key("f"));
    assert_eq!(out[0].nodes.get("f").map(|n| n.id), Some(NodeId(1)));
    assert_eq!(out[1].values.get("f"), Some(&Value::Null));
    assert!(out[1].nodes.get("f").is_none());
    // Shadowed row was not skipped; it matches the unskipped evaluator verbatim.
    assert!(out[2].values.contains_key("f"));
    assert_eq!(
        out[2].values.get("f"),
        Some(&crate::expression::node_value(&store.nodes[1], &catalog))
    );
    assert_eq!(out[2].nodes.get("f").map(|n| n.id), Some(NodeId(2)));
    assert_eq!(ledger.snapshot().used_bytes, 0);
}

#[test]
fn dropped_gm_import_preserves_projected_scan_demand_and_sibling_needs() {
    use hawdb_plan_cypher::{
        GraphBindingImport, GraphEntityKind, GraphMatchHashJoin, GraphMatchNode, GraphMatchProgram,
        GraphMatchStep, Projection, ProjectionExpression,
    };

    let mut catalog = Catalog::default();
    let person = catalog.get_or_create_label("Person");
    let store = store::ReadFixture {
        supports_projected_node_scans: true,
        nodes: vec![
            NodeRecord {
                id: NodeId(1),
                labels: [person].into_iter().collect(),
                properties: BTreeMap::from([
                    ("id".into(), Value::Int(10)),
                    ("extra".into(), Value::String("keep".into())),
                    ("unused".into(), Value::String("drop".into())),
                ]),
            },
            NodeRecord {
                id: NodeId(2),
                labels: [person].into_iter().collect(),
                properties: BTreeMap::from([
                    ("id".into(), Value::Int(20)),
                    ("extra".into(), Value::String("also".into())),
                    ("unused".into(), Value::String("drop2".into())),
                ]),
            },
        ],
        relationships: Vec::new(),
        ..Default::default()
    };
    let make_program = |projected_props: &[&str]| GraphMatchProgram {
        imports: vec![GraphBindingImport {
            variable: "f".into(),
            column: "f".into(),
            kind: GraphEntityKind::Node,
        }],
        introduced: Vec::new(),
        projected_nodes: BTreeMap::from([(
            "f".into(),
            projected_props.iter().map(|s| (*s).to_string()).collect(),
        )]),
        projected_relationships: BTreeMap::new(),
        steps: vec![GraphMatchStep::Node(GraphMatchNode {
            variable: "f".into(),
            label: "Person".into(),
            properties: BTreeMap::new(),
        })],
        predicate: None,
        predicate_steps: Vec::new(),
        edge_predicates: Vec::new(),
        optional: false,
        hash_join: Some(GraphMatchHashJoin {
            key: "f".into(),
            build_conjuncts: Vec::new(),
            residual_order: Vec::new(),
            residual_placed: 0,
            probe_conjuncts: 0,
        }),
        id_set_conjuncts: Vec::new(),
        seeded_union: Vec::new(),
    };
    let build_plan =
        |inner_items: Vec<Projection>, outer_items: Vec<Projection>, wrap_distinct: bool| {
            let gm = PhysicalPlan::GraphMatchExec {
                program: make_program(&["id"]),
                input: Some(Box::new(PhysicalPlan::ProjectExec {
                    items: inner_items,
                    input: Box::new(PhysicalPlan::SeqNodeScan {
                        variable: "f".into(),
                        label: "Person".into(),
                    }),
                })),
            };
            let middle = if wrap_distinct {
                PhysicalPlan::DistinctExec {
                    input: Box::new(gm),
                }
            } else {
                gm
            };
            PhysicalPlan::ProjectExec {
                items: outer_items,
                input: Box::new(middle),
            }
        };
    fn inner_scan(plan: &PhysicalPlan) -> &PhysicalPlan {
        let mut cursor = plan;
        loop {
            match cursor {
                PhysicalPlan::SeqNodeScan { .. } => return cursor,
                PhysicalPlan::ProjectExec { input, .. }
                | PhysicalPlan::DistinctExec { input }
                | PhysicalPlan::GraphMatchExec {
                    input: Some(input), ..
                } => cursor = input.as_ref(),
                other => panic!("unexpected plan node: {other:?}"),
            }
        }
    }
    let pass_f = Projection {
        name: "f".into(),
        expression: ProjectionExpression::Variable {
            variable: "f".into(),
        },
    };
    let ret_fid = Projection {
        name: "fid".into(),
        expression: ProjectionExpression::Property {
            variable: "f".into(),
            property: "id".into(),
        },
    };

    // (a) `WITH f MATCH (f)... RETURN f.id` keeps Need::Properties({"id"}).
    let proj_plan = build_plan(vec![pass_f.clone()], vec![ret_fid.clone()], false);
    let ann_proj =
        crate::plan_analysis::PlanMemoryAnnotations::analyze(&proj_plan, &catalog, &store, true);
    assert_eq!(
        ann_proj.node_property_projection(inner_scan(&proj_plan)),
        Some(&std::collections::BTreeSet::from(["id".to_string()]))
    );

    // (b) `WITH f, f AS m` (sibling whole-node expression) still promotes `f` to Need::Whole (None).
    let whole_plan = build_plan(
        vec![
            pass_f.clone(),
            Projection {
                name: "m".into(),
                expression: ProjectionExpression::Variable {
                    variable: "f".into(),
                },
            },
        ],
        vec![
            ret_fid.clone(),
            Projection {
                name: "m".into(),
                expression: ProjectionExpression::Column("m".into()),
            },
        ],
        false,
    );
    let ann_whole =
        crate::plan_analysis::PlanMemoryAnnotations::analyze(&whole_plan, &catalog, &store, true);
    assert_eq!(
        ann_whole.node_property_projection(inner_scan(&whole_plan)),
        None
    );

    // (c) `WITH f, f.extra AS e` merges sibling property demand -> {"extra", "id"}.
    let merge_plan = build_plan(
        vec![
            pass_f.clone(),
            Projection {
                name: "e".into(),
                expression: ProjectionExpression::Property {
                    variable: "f".into(),
                    property: "extra".into(),
                },
            },
        ],
        vec![
            ret_fid.clone(),
            Projection {
                name: "e".into(),
                expression: ProjectionExpression::Column("e".into()),
            },
        ],
        false,
    );
    let ann_merge =
        crate::plan_analysis::PlanMemoryAnnotations::analyze(&merge_plan, &catalog, &store, true);
    assert_eq!(
        ann_merge.node_property_projection(inner_scan(&merge_plan)),
        Some(&std::collections::BTreeSet::from([
            "extra".to_string(),
            "id".to_string(),
        ]))
    );

    // (d) Unseparated DistinctExec above GraphMatchExec disables skipping -> Need::Whole.
    let distinct_plan = build_plan(vec![pass_f.clone()], vec![ret_fid], true);
    let ann_distinct = crate::plan_analysis::PlanMemoryAnnotations::analyze(
        &distinct_plan,
        &catalog,
        &store,
        true,
    );
    assert_eq!(
        ann_distinct.node_property_projection(inner_scan(&distinct_plan)),
        None
    );

    // (e) Zero-property `RETURN id(f)` keeps empty projected property set.
    let labels_plan = PhysicalPlan::ProjectExec {
        items: vec![Projection {
            name: "fid".into(),
            expression: ProjectionExpression::Id {
                variable: "f".into(),
            },
        }],
        input: Box::new(PhysicalPlan::GraphMatchExec {
            program: make_program(&[]),
            input: Some(Box::new(PhysicalPlan::ProjectExec {
                items: vec![pass_f],
                input: Box::new(PhysicalPlan::SeqNodeScan {
                    variable: "f".into(),
                    label: "Person".into(),
                }),
            })),
        }),
    };
    let ann_labels =
        crate::plan_analysis::PlanMemoryAnnotations::analyze(&labels_plan, &catalog, &store, true);
    assert_eq!(
        ann_labels.node_property_projection(inner_scan(&labels_plan)),
        Some(&std::collections::BTreeSet::new())
    );
}

#[test]
fn fused_scan_hash_join_probe_matches_unfused_with_residual_and_budget() {
    use crate::batch::tests::store::ReadFixture;
    use crate::pipeline::BindingBatchSource;
    use hawdb_plan_cypher::{
        ComparisonOp, GraphBindingImport, GraphEntityKind, GraphMatchHashJoin, GraphMatchNode,
        GraphMatchProgram, GraphMatchStep,
    };
    use std::collections::BTreeSet;

    struct ToggleFusedSource<'a> {
        allow_fused: bool,
        store: &'a ReadFixture,
        catalog: &'a Catalog,
        calls: std::cell::Cell<usize>,
    }

    impl BindingBatchSource for ToggleFusedSource<'_> {
        fn execute(
            &mut self,
            input: &PhysicalPlan,
            _: ExecutionLimit,
            emit: &mut dyn FnMut(BindingBatch) -> Result<BatchControl>,
        ) -> Result<BatchControl> {
            self.calls.set(self.calls.get() + 1);
            let (variable, label, include_value_col) = match input {
                PhysicalPlan::SeqNodeScan { variable, label } => (variable, label, false),
                PhysicalPlan::ProjectExec { input: inner, .. } => {
                    let PhysicalPlan::SeqNodeScan { variable, label } = inner.as_ref() else {
                        panic!("unexpected wrapped input plan: {inner:?}");
                    };
                    (variable, label, true)
                }
                other => panic!("unexpected input plan: {other:?}"),
            };
            let label_id = self.catalog.label_id(label).expect("label");
            let mut rows = Vec::new();
            for node in &self.store.nodes {
                if node.labels.contains(&label_id) {
                    let mut values = BTreeMap::new();
                    if include_value_col {
                        values.insert(
                            variable.clone(),
                            crate::expression::node_value(node, self.catalog),
                        );
                    }
                    rows.push(Binding {
                        values,
                        nodes: crate::binding::GraphSlots::singleton(variable, node.clone()),
                        relationships: crate::binding::GraphSlots::new(),
                    });
                }
            }
            emit(rows)
        }

        fn allows_fused_resident_node_scan(&self) -> bool {
            self.allow_fused
        }
    }

    let mut catalog = Catalog::default();
    let person = catalog.get_or_create_label("Person");
    let org = catalog.get_or_create_label("Org");
    let work_at = catalog.get_or_create_rel_type("WORK_AT");
    let mut nodes = Vec::new();
    for id in 1..=6u64 {
        nodes.push(NodeRecord {
            id: NodeId(id),
            labels: BTreeSet::from([person]),
            properties: BTreeMap::from([
                ("id".to_string(), Value::Int(id as i64)),
                ("age".to_string(), Value::Int(20 + id as i64 * 10)),
            ]),
        });
    }
    nodes.push(NodeRecord {
        id: NodeId(100),
        labels: BTreeSet::from([org]),
        properties: BTreeMap::from([("id".to_string(), Value::Int(100))]),
    });
    // Only persons 2, 4, 6 connect to Org(100); persons 1, 3, 5 miss.
    let relationships = vec![2u64, 4, 6]
        .into_iter()
        .enumerate()
        .map(|(i, p)| RelRecord {
            id: RelId(1 + i as u64),
            source: NodeId(p),
            target: NodeId(100),
            rel_type: work_at,
            properties: BTreeMap::from([("year".to_string(), Value::Int(2020 + i as i64))]),
        })
        .collect();
    let store = ReadFixture {
        nodes,
        relationships,
        supports_projected_node_scans: true,
        ..Default::default()
    };
    let input = PhysicalPlan::SeqNodeScan {
        variable: "f".to_string(),
        label: "Person".to_string(),
    };
    let make_program = |residual: bool| GraphMatchProgram {
        steps: vec![
            GraphMatchStep::Node(GraphMatchNode {
                variable: "o".to_string(),
                label: "Org".to_string(),
                properties: BTreeMap::new(),
            }),
            GraphMatchStep::Expand {
                source: "o".to_string(),
                relationship: Some("w".to_string()),
                rel_type: "WORK_AT".to_string(),
                rel_types: Vec::new(),
                properties: BTreeMap::new(),
                direction: RelationshipDirection::Incoming,
                min_hops: 1,
                max_hops: 1,
                target: GraphMatchNode {
                    variable: "f".to_string(),
                    label: String::new(),
                    properties: BTreeMap::new(),
                },
                hop_predicate: None,
                materialize_relationships: false,
                path_variable: None,
            },
        ],
        imports: vec![GraphBindingImport {
            variable: "f".to_string(),
            column: "f".to_string(),
            kind: GraphEntityKind::Node,
        }],
        introduced: vec!["o".to_string(), "w".to_string()],
        optional: false,
        predicate: residual.then_some(Predicate::PropertyCompare {
            variable: "f".to_string(),
            property: "age".to_string(),
            op: ComparisonOp::Gte,
            value: Value::Int(60),
        }),
        predicate_steps: Vec::new(),
        edge_predicates: Vec::new(),
        hash_join: Some(GraphMatchHashJoin {
            key: "f".to_string(),
            build_conjuncts: Vec::new(),
            residual_order: if residual { vec![0] } else { Vec::new() },
            residual_placed: usize::from(residual),
            probe_conjuncts: 0,
        }),
        projected_nodes: BTreeMap::from([
            ("o".to_string(), BTreeSet::from(["id".to_string()])),
            (
                "f".to_string(),
                BTreeSet::from(["id".to_string(), "age".to_string()]),
            ),
        ]),
        projected_relationships: BTreeMap::from([(
            "w".to_string(),
            BTreeSet::from(["year".to_string()]),
        )]),
        seeded_union: Vec::new(),
        id_set_conjuncts: Vec::new(),
    };

    for (residual, expected_ids) in [(false, vec![2u64, 4, 6]), (true, vec![4, 6])] {
        let program = make_program(residual);
        let run = |allow_fused: bool, budget_bytes: usize| {
            let memory = ExecutionMemoryConfig {
                query_memory_bytes: NonZeroUsize::new(budget_bytes).unwrap(),
                blocking_operator_bytes: NonZeroUsize::new(budget_bytes).unwrap(),
                batch_payload_bytes: NonZeroUsize::new(budget_bytes).unwrap(),
                ..ExecutionMemoryConfig::default()
            };
            let ledger = QueryMemoryLedger::new(memory.query_memory_bytes);
            let parameters = BTreeMap::new();
            let mut external = NoExternalReadOperator;
            let external = BatchExternalReadAdapter::new(&mut external);
            let observer = QueryExecutionObserver::new(&input);
            let mut source = ToggleFusedSource {
                allow_fused,
                store: &store,
                catalog: &catalog,
                calls: std::cell::Cell::new(0),
            };
            let mut rows = Vec::new();
            let batch_ctx = BatchReadContext {
                catalog: &catalog,
                store: &store,
                memory: &memory,
                memory_ledger: &ledger,
                parameters: &parameters,
                external: &external,
                observer: &observer,
                host_scorer: None,
                task_context: None,
            };
            let res = crate::graph_match::stream_graph_match_spec(
                crate::graph_match::GraphMatchExecutionSpec {
                    program: &program,
                    input: Some(&input),
                    drop_import_column: false,
                },
                &mut source,
                &store,
                batch_ctx.kernel_context(),
                ExecutionLimit::unlimited(),
                &mut |batch| {
                    rows.extend(batch);
                    Ok(BatchControl::Continue)
                },
            );
            (res, rows, source.calls.get(), observer, ledger)
        };

        let (unfused_res, unfused_rows, unfused_calls, _, unfused_ledger) =
            run(false, 4 * 1024 * 1024);
        unfused_res.expect("unfused hash join");
        assert_eq!(unfused_calls, 1);

        let (fused_res, fused_rows, fused_calls, fused_observer, fused_ledger) =
            run(true, 4 * 1024 * 1024);
        fused_res.expect("fused hash join");
        assert_eq!(fused_calls, 0, "fused path must bypass source.execute");
        let mut unfused_ids: Vec<u64> = unfused_rows
            .iter()
            .map(|r| r.nodes.get("f").unwrap().id.0)
            .collect();
        let mut fused_ids: Vec<u64> = fused_rows
            .iter()
            .map(|r| r.nodes.get("f").unwrap().id.0)
            .collect();
        unfused_ids.sort_unstable();
        fused_ids.sort_unstable();
        assert_eq!(fused_ids, expected_ids);
        assert_eq!(fused_ids, unfused_ids);
        let reports = fused_observer.into_reports();
        assert!(
            !reports.scan_pruning.is_empty(),
            "fused path must emit ScanPruningReport"
        );
        assert_eq!(reports.pipeline_memory.borrowed_node_projection_rows, 6);
        drop(unfused_rows);
        drop(fused_rows);
        assert_eq!(unfused_ledger.snapshot().used_bytes, 0);
        assert_eq!(fused_ledger.snapshot().used_bytes, 0);

        // Tight budget fails closed and returns used_bytes cleanly to 0.
        let (tight_res, tight_rows, _, _, tight_ledger) = run(true, 128);
        assert!(tight_res.is_err());
        drop(tight_rows);
        assert_eq!(tight_ledger.snapshot().used_bytes, 0);
    }

    // Also cover `MATCH (f:Person) WITH f MATCH (f)-...`, where a pass-through
    // single-column `ProjectExec` wraps `SeqNodeScan`.
    let wrapped_input = PhysicalPlan::ProjectExec {
        items: vec![Projection {
            name: "f".to_string(),
            expression: ProjectionExpression::Variable {
                variable: "f".to_string(),
            },
        }],
        input: Box::new(input),
    };
    let program = make_program(true);
    let memory = ExecutionMemoryConfig {
        query_memory_bytes: NonZeroUsize::new(4 * 1024 * 1024).unwrap(),
        blocking_operator_bytes: NonZeroUsize::new(4 * 1024 * 1024).unwrap(),
        batch_payload_bytes: NonZeroUsize::new(4 * 1024 * 1024).unwrap(),
        ..ExecutionMemoryConfig::default()
    };
    let ledger = QueryMemoryLedger::new(memory.query_memory_bytes);
    let parameters = BTreeMap::new();
    let mut external = NoExternalReadOperator;
    let external = BatchExternalReadAdapter::new(&mut external);
    let observer = QueryExecutionObserver::new(&wrapped_input);
    let mut source = ToggleFusedSource {
        allow_fused: true,
        store: &store,
        catalog: &catalog,
        calls: std::cell::Cell::new(0),
    };
    let mut rows = Vec::new();
    let batch_ctx = BatchReadContext {
        catalog: &catalog,
        store: &store,
        memory: &memory,
        memory_ledger: &ledger,
        parameters: &parameters,
        external: &external,
        observer: &observer,
        host_scorer: None,
        task_context: None,
    };
    crate::graph_match::stream_graph_match_spec(
        crate::graph_match::GraphMatchExecutionSpec {
            program: &program,
            input: Some(&wrapped_input),
            drop_import_column: true,
        },
        &mut source,
        &store,
        batch_ctx.kernel_context(),
        ExecutionLimit::unlimited(),
        &mut |batch| {
            rows.extend(batch);
            Ok(BatchControl::Continue)
        },
    )
    .expect("wrapped pass-through fused hash join");
    assert_eq!(source.calls.get(), 0, "wrapped ProjectExec must fuse");
    let mut ids: Vec<u64> = rows
        .iter()
        .map(|r| r.nodes.get("f").unwrap().id.0)
        .collect();
    ids.sort_unstable();
    assert_eq!(ids, vec![4, 6]);
    assert_eq!(
        observer
            .into_reports()
            .pipeline_memory
            .borrowed_node_projection_rows,
        6
    );
    drop(rows);
    assert_eq!(ledger.snapshot().used_bytes, 0);

    // When `drop_import_column` is false, a pass-through `ProjectExec` must NOT
    // fuse because the unfused path preserves `values[import.column]`.
    let ledger = QueryMemoryLedger::new(memory.query_memory_bytes);
    let observer = QueryExecutionObserver::new(&wrapped_input);
    let mut source = ToggleFusedSource {
        allow_fused: true,
        store: &store,
        catalog: &catalog,
        calls: std::cell::Cell::new(0),
    };
    let mut rows = Vec::new();
    let batch_ctx = BatchReadContext {
        catalog: &catalog,
        store: &store,
        memory: &memory,
        memory_ledger: &ledger,
        parameters: &parameters,
        external: &external,
        observer: &observer,
        host_scorer: None,
        task_context: None,
    };
    crate::graph_match::stream_graph_match_spec(
        crate::graph_match::GraphMatchExecutionSpec {
            program: &program,
            input: Some(&wrapped_input),
            drop_import_column: false,
        },
        &mut source,
        &store,
        batch_ctx.kernel_context(),
        ExecutionLimit::unlimited(),
        &mut |batch| {
            rows.extend(batch);
            Ok(BatchControl::Continue)
        },
    )
    .expect("wrapped ProjectExec with drop_import_column=false");
    assert_eq!(
        source.calls.get(),
        1,
        "wrapped ProjectExec must fall back to unfused when drop_import_column=false"
    );
    assert_eq!(rows.len(), 2);
    assert!(
        rows.iter().all(|r| r.values.contains_key("f")),
        "unfused path must preserve projected import column when drop_import_column=false"
    );
    drop(rows);
    assert_eq!(ledger.snapshot().used_bytes, 0);
}
