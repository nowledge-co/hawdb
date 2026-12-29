// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

//! Identity group keys at the operator boundary (#1615): shared records,
//! exact ledger settlement, divergent records of one entity and the spill
//! key codec.

use super::*;
use crate::expression::with_legacy_map_keys;
use crate::observer::NoopExecutionObserver;
use hawdb_core::{LabelId, RelTypeId};
use hawdb_plan_cypher::ProjectionExpression;
use hawdb_storage_contracts::{NodeId, NodeRecord, RelId, RelRecord};
use std::sync::Arc;

struct Rows(Vec<BindingBatch>);

impl BindingBatchSource for Rows {
    fn execute(
        &mut self,
        _input: &PhysicalPlan,
        _execution_limit: ExecutionLimit,
        emit: &mut dyn FnMut(BindingBatch) -> Result<BatchControl>,
    ) -> Result<BatchControl> {
        for batch in std::mem::take(&mut self.0) {
            if emit(batch)? == BatchControl::Stop {
                return Ok(BatchControl::Stop);
            }
        }
        Ok(BatchControl::Continue)
    }
}

fn catalog() -> (Catalog, LabelId) {
    let mut catalog = Catalog::default();
    let label = catalog.get_or_create_label("Item");
    (catalog, label)
}

fn node(id: u64, value: i64) -> NodeRecord {
    NodeRecord {
        id: NodeId(id),
        labels: [catalog().1].into_iter().collect(),
        properties: BTreeMap::from([
            ("v".to_string(), Value::Int(value)),
            ("text".to_string(), Value::String("t".repeat(64))),
        ]),
    }
}

fn row(node: NodeRecord) -> Binding {
    let mut binding = Binding::values(BTreeMap::new());
    binding.nodes.insert("n".to_string(), node);
    binding
}

fn group_by_n(function: AggregateFunction) -> (Vec<Projection>, Vec<Aggregation>) {
    (
        vec![Projection {
            expression: ProjectionExpression::Variable {
                variable: "n".to_string(),
            },
            name: "n".to_string(),
        }],
        vec![Aggregation {
            function,
            target: match function {
                AggregateFunction::Collect => AggregateTarget::Property {
                    variable: "n".to_string(),
                    property: "v".to_string(),
                },
                _ => AggregateTarget::All,
            },
            distinct: false,
            name: "out".to_string(),
        }],
    )
}

struct Run {
    rows: Result<Vec<Binding>>,
    used_bytes: usize,
    peak_bytes: usize,
}

fn run(
    rows: Vec<Binding>,
    function: AggregateFunction,
    graph_keys: GraphGroupKeys,
    memory: &ExecutionMemoryConfig,
) -> Run {
    let (group_keys, items) = group_by_n(function);
    let (catalog, _) = catalog();
    let ledger = QueryMemoryLedger::new(memory.query_memory_bytes);
    let mut output = Vec::new();
    let result = stream_grouped_aggregate_batches(
        &PhysicalPlan::EmptyExec,
        &group_keys,
        &items,
        graph_keys,
        &mut Rows(rows.chunks(4).map(<[Binding]>::to_vec).collect()),
        BlockingExecutionContext {
            catalog: &catalog,
            memory,
            memory_ledger: &ledger,
            task_context: None,
            observer: &NoopExecutionObserver,
            graph: None,
        },
        ExecutionLimit::unlimited(),
        &mut |batch| {
            output.extend(batch);
            Ok(BatchControl::Continue)
        },
    );
    let snapshot = ledger.snapshot();
    Run {
        rows: result.map(|_| output),
        used_bytes: snapshot.used_bytes,
        peak_bytes: snapshot.peak_bytes,
    }
}

#[test]
fn shared_records_leave_uncopied_and_charge_each_group_once() {
    let memory = ExecutionMemoryConfig::default();
    let first = row(node(7, 1));
    for function in [AggregateFunction::Count, AggregateFunction::Collect] {
        for graph_keys in [GraphGroupKeys::Values, GraphGroupKeys::Slots] {
            let context = format!("{function:?} {graph_keys:?}");
            // Every row shares the first row's record, as a match does.
            let single = run(vec![first.clone()], function, graph_keys, &memory);
            let many = run(vec![first.clone(); 64], function, graph_keys, &memory);
            assert_eq!((single.used_bytes, many.used_bytes), (0, 0), "{context}");
            let rows = many.rows.unwrap();
            assert_eq!(rows.len(), 1, "{context}");
            if graph_keys == GraphGroupKeys::Slots {
                let record = rows[0].nodes.get_shared_record("n").expect("slot output");
                assert!(
                    crate::binding::SharedGraphRecord::ptr_eq(
                        &record,
                        &first.nodes.get_shared_record("n").unwrap()
                    ),
                    "{context}"
                );
                assert!(!rows[0].values.contains_key("n"), "{context}");
            } else {
                assert!(rows[0].nodes.is_empty(), "{context}");
                assert_eq!(
                    rows[0].values["n"],
                    crate::expression::node_value(first.nodes.get("n").unwrap(), &catalog().0),
                    "{context}"
                );
            }
            // The group state charges the record once, however many rows
            // share it: COUNT state does not grow with the row count.
            if function == AggregateFunction::Count {
                assert_eq!(single.peak_bytes, many.peak_bytes, "{context}");
            }
            // The observed peak is an exact admission boundary.
            let exact = ExecutionMemoryConfig {
                query_memory_bytes: NonZeroUsize::new(many.peak_bytes).unwrap(),
                ..memory.clone()
            };
            let fitted = run(vec![first.clone(); 64], function, graph_keys, &exact);
            assert_eq!(fitted.rows.unwrap(), rows, "{context}");
            assert_eq!((fitted.used_bytes, fitted.peak_bytes), (0, many.peak_bytes));
            let below = ExecutionMemoryConfig {
                query_memory_bytes: NonZeroUsize::new(many.peak_bytes - 1).unwrap(),
                ..memory.clone()
            };
            let refused = run(vec![first.clone(); 64], function, graph_keys, &below);
            // The output batch reports a refused ownership transfer as an
            // execution error that names the query budget.
            let error = refused.rows.unwrap_err();
            assert!(
                matches!(error, HawDBError::ResourceBudgetExceeded(_))
                    || error.to_string().contains(&format!(
                        "exceeding query_memory_bytes {}",
                        many.peak_bytes - 1
                    )),
                "{context}: {error:?}"
            );
            assert_eq!(refused.used_bytes, 0, "{context}");
        }
    }
}

/// Inside one statement, rows of the same entity can carry different records
/// when a write lands between them. Cypher groups by the entity, so these
/// rows form one group that keeps the first row's record; the map key used
/// before #1615 split them into one group per distinct record. The current
/// mutation binder admits no aggregation after a write, so this pins the
/// operator contract that such a plan would inherit.
#[test]
fn divergent_records_of_one_entity_form_one_group_with_the_first_record() {
    let memory = ExecutionMemoryConfig::default();
    let rows = vec![
        row(node(7, 1)),
        row(node(7, 2)),
        row(node(8, 1)),
        row(node(7, 3)),
    ];
    for graph_keys in [GraphGroupKeys::Values, GraphGroupKeys::Slots] {
        let output = run(rows.clone(), AggregateFunction::Count, graph_keys, &memory)
            .rows
            .unwrap();
        let groups = output
            .iter()
            .map(|binding| {
                let record = match graph_keys {
                    GraphGroupKeys::Values => {
                        let Value::Map(values) = &binding.values["n"] else {
                            panic!("expected a node map");
                        };
                        (values["_id"].clone(), values["v"].clone())
                    }
                    _ => {
                        let node = binding.nodes.get("n").unwrap();
                        (Value::Int(node.id.0 as i64), node.properties["v"].clone())
                    }
                };
                (record, binding.values["out"].clone())
            })
            .collect::<Vec<_>>();
        assert_eq!(
            groups,
            vec![
                ((Value::Int(7), Value::Int(1)), Value::Int(3)),
                ((Value::Int(8), Value::Int(1)), Value::Int(1)),
            ],
            "{graph_keys:?}"
        );
    }
    let legacy = with_legacy_map_keys(|| {
        run(
            rows,
            AggregateFunction::Count,
            GraphGroupKeys::Values,
            &memory,
        )
    });
    assert_eq!(legacy.rows.unwrap().len(), 4);
}

#[test]
fn spill_key_codec_round_trips_records_and_refuses_misplaced_slots() {
    let node = Arc::new(node(3, 9));
    let relationship = Arc::new(RelRecord {
        id: RelId(u64::MAX),
        source: NodeId(1),
        target: NodeId(2),
        rel_type: RelTypeId(4),
        properties: BTreeMap::from([("w".to_string(), Value::Float(0.5))]),
    });
    let key = vec![
        GroupKeyValue::Value(Value::Null),
        GroupKeyValue::Node(crate::binding::SharedGraphRecord::from_arc(Arc::clone(
            &node,
        ))),
        GroupKeyValue::Value(Value::List(vec![Value::Null])),
        GroupKeyValue::Relationship(crate::binding::SharedGraphRecord::from_arc(Arc::clone(
            &relationship,
        ))),
    ];
    let encoded = compact::encode_compact_group_binding(key.clone(), vec![AggregateInput::Present]);
    // Through the spill file codec, as a run writes and reads it.
    let encoded = crate::spill::round_trip_binding_for_tests(&encoded).unwrap();
    let decoded = compact::decode_compact_group_binding(5, encoded.clone(), 1).unwrap();
    assert_eq!(decoded.key, key);
    let GroupKeyValue::Node(decoded_node) = &decoded.key[1] else {
        panic!("expected a node key");
    };
    assert_eq!(decoded_node.as_ref(), node.as_ref());
    let GroupKeyValue::Relationship(decoded_relationship) = &decoded.key[3] else {
        panic!("expected a relationship key");
    };
    assert_eq!(decoded_relationship.as_ref(), relationship.as_ref());
    assert_eq!(decoded.key[0], GroupKeyValue::Value(Value::Null));

    for (name, reason) in [
        ("4", "outside its key"),
        ("2", "non-null key value"),
        ("01", "outside"),
    ] {
        let mut invalid = encoded.clone();
        invalid
            .nodes
            .insert(name.to_string(), node.as_ref().clone());
        let error = compact::decode_compact_group_binding(5, invalid, 1)
            .err()
            .expect("misplaced slot");
        assert!(error.to_string().contains(reason), "{name}: {error}");
    }
    let mut collision = encoded;
    collision
        .nodes
        .insert("3".to_string(), node.as_ref().clone());
    assert!(compact::decode_compact_group_binding(5, collision, 1).is_err());
}

#[test]
fn fused_resident_node_scan_aggregate_matches_source_and_accounts_memory() {
    use crate::batch::tests::store::ReadFixture;
    use hawdb_storage_contracts::scan::ScanPruningReport;
    use std::cell::Cell;

    struct RecordingObserver {
        reports: Cell<usize>,
        last_output_count: Cell<usize>,
    }
    impl ExecutionObserver for RecordingObserver {
        fn record_scan_pruning_report(&self, report: ScanPruningReport) {
            self.reports.set(self.reports.get() + 1);
            self.last_output_count.set(report.output_count);
        }
    }
    struct PanicIfCalled;
    impl BindingBatchSource for PanicIfCalled {
        fn execute(
            &mut self,
            _: &PhysicalPlan,
            _: ExecutionLimit,
            _: &mut dyn FnMut(BindingBatch) -> Result<BatchControl>,
        ) -> Result<BatchControl> {
            panic!("fused resident node-scan aggregate must not call source.execute");
        }

        fn allows_fused_resident_node_scan(&self) -> bool {
            true
        }
    }

    let mut cat = Catalog::default();
    let label = cat.get_or_create_label("Person");
    let mut nodes = Vec::new();
    for i in 0..48u64 {
        let mut props = BTreeMap::from([("grp".to_string(), Value::Int((i % 4) as i64))]);
        if i % 7 == 0 {
            props.insert("tag".to_string(), Value::Null);
        } else if i % 9 != 0 {
            props.insert("tag".to_string(), Value::String(format!("tag_{}", i % 5)));
        }
        nodes.push(NodeRecord {
            id: NodeId(i + 1),
            labels: [label].into_iter().collect(),
            properties: props,
        });
    }
    let fixture = ReadFixture {
        nodes: nodes.clone(),
        allow_borrowed_scan: true,
        supports_projected_node_scans: true,
        ..Default::default()
    };
    let group_keys = vec![Projection {
        expression: ProjectionExpression::Property {
            variable: "p".to_string(),
            property: "grp".to_string(),
        },
        name: "g".to_string(),
    }];
    let items = vec![
        Aggregation {
            function: AggregateFunction::Count,
            target: AggregateTarget::Property {
                variable: "p".to_string(),
                property: "tag".to_string(),
            },
            distinct: true,
            name: "c".to_string(),
        },
        Aggregation {
            function: AggregateFunction::Count,
            target: AggregateTarget::All,
            distinct: false,
            name: "n".to_string(),
        },
        Aggregation {
            function: AggregateFunction::Count,
            target: AggregateTarget::Expression(ProjectionExpression::Id {
                variable: "p".to_string(),
            }),
            distinct: true,
            name: "ids".to_string(),
        },
        Aggregation {
            function: AggregateFunction::Count,
            target: AggregateTarget::Expression(ProjectionExpression::Literal(Value::Int(1))),
            distinct: false,
            name: "lits".to_string(),
        },
    ];
    let scan_plan = PhysicalPlan::SeqNodeScan {
        variable: "p".to_string(),
        label: "Person".to_string(),
    };

    let run_case =
        |fused: bool, memory: &ExecutionMemoryConfig, task_context: Option<&RuntimeTaskContext>| {
            let ledger = QueryMemoryLedger::new(memory.query_memory_bytes);
            let observer = RecordingObserver {
                reports: Cell::new(0),
                last_output_count: Cell::new(0),
            };
            let mut out = Vec::new();
            let ctx = BlockingExecutionContext {
                catalog: &cat,
                memory,
                memory_ledger: &ledger,
                task_context,
                observer: &observer,
                graph: fused.then_some(&fixture as &dyn crate::store::GraphExecutionRead),
            };
            let result = if fused {
                let mut source = PanicIfCalled;
                stream_grouped_aggregate_batches(
                    &scan_plan,
                    &group_keys,
                    &items,
                    GraphGroupKeys::Values,
                    &mut source,
                    ctx,
                    ExecutionLimit::unlimited(),
                    &mut |batch| {
                        out.extend(batch);
                        Ok(BatchControl::Continue)
                    },
                )
            } else {
                let mut batch = BindingBatch::with_capacity(nodes.len());
                for node in &nodes {
                    let mut binding = Binding::values(BTreeMap::new());
                    binding.nodes.insert("p".to_string(), node.clone());
                    batch.push(binding);
                }
                let mut source = Rows(vec![batch]);
                stream_grouped_aggregate_batches(
                    &scan_plan,
                    &group_keys,
                    &items,
                    GraphGroupKeys::Values,
                    &mut source,
                    ctx,
                    ExecutionLimit::unlimited(),
                    &mut |batch| {
                        out.extend(batch);
                        Ok(BatchControl::Continue)
                    },
                )
            };
            out.sort_by_key(|b| match b.values.get("g") {
                Some(Value::Int(v)) => *v,
                _ => i64::MIN,
            });
            (
                result.map(|_| out),
                ledger.snapshot().used_bytes,
                observer.reports.get(),
                observer.last_output_count.get(),
            )
        };

    // 1. In-memory parity + ScanPruningReport + zero ledger leak.
    let mem = ExecutionMemoryConfig::default();
    let (fused_rows, fused_used, reports, count) = run_case(true, &mem, None);
    let (ref_rows, ref_used, _, _) = run_case(false, &mem, None);
    assert_eq!(fused_used, 0);
    assert_eq!(ref_used, 0);
    assert_eq!(reports, 1);
    assert_eq!(count, nodes.len());
    assert_eq!(fused_rows.unwrap(), ref_rows.unwrap());

    // 2. Tight-budget spill path parity + zero ledger leak.
    let tight = ExecutionMemoryConfig {
        blocking_operator_bytes: NonZeroUsize::new(4096).unwrap(),
        ..ExecutionMemoryConfig::default()
    };
    let (fused_spill, fused_spill_used, _, _) = run_case(true, &tight, None);
    let (ref_spill, ref_spill_used, _, _) = run_case(false, &tight, None);
    assert_eq!(fused_spill_used, 0);
    assert_eq!(ref_spill_used, 0);
    assert_eq!(fused_spill.unwrap(), ref_spill.unwrap());

    // 4. All-count-distinct duplicate-hit fast path (`contains_borrowed`) parity + zero leak.
    let single_distinct = [items[0].clone()];
    let run_single = |fused: bool| {
        let ledger = QueryMemoryLedger::new(mem.query_memory_bytes);
        let observer = RecordingObserver {
            reports: Cell::new(0),
            last_output_count: Cell::new(0),
        };
        let mut out = Vec::new();
        let ctx = BlockingExecutionContext {
            catalog: &cat,
            memory: &mem,
            memory_ledger: &ledger,
            task_context: None,
            observer: &observer,
            graph: fused.then_some(&fixture as &dyn crate::store::GraphExecutionRead),
        };
        if fused {
            let mut source = PanicIfCalled;
            stream_grouped_aggregate_batches(
                &scan_plan,
                &group_keys,
                &single_distinct,
                GraphGroupKeys::Values,
                &mut source,
                ctx,
                ExecutionLimit::unlimited(),
                &mut |batch| {
                    out.extend(batch);
                    Ok(BatchControl::Continue)
                },
            )
            .unwrap();
        } else {
            let mut batch = BindingBatch::with_capacity(nodes.len());
            for node in &nodes {
                let mut binding = Binding::values(BTreeMap::new());
                binding.nodes.insert("p".to_string(), node.clone());
                batch.push(binding);
            }
            let mut source = Rows(vec![batch]);
            stream_grouped_aggregate_batches(
                &scan_plan,
                &group_keys,
                &single_distinct,
                GraphGroupKeys::Values,
                &mut source,
                ctx,
                ExecutionLimit::unlimited(),
                &mut |batch| {
                    out.extend(batch);
                    Ok(BatchControl::Continue)
                },
            )
            .unwrap();
        }
        out.sort_by_key(|b| match b.values.get("g") {
            Some(Value::Int(v)) => *v,
            _ => i64::MIN,
        });
        (out, ledger.snapshot().used_bytes)
    };
    let (fused_d, used_fd) = run_single(true);
    let (ref_d, used_rd) = run_single(false);
    assert_eq!(used_fd, 0);
    assert_eq!(used_rd, 0);
    assert_eq!(fused_d, ref_d);

    // 3. Cancelled RuntimeTaskContext stops cleanly and settles ledger to zero.
    let token = hawdb_core::RuntimeCancellationToken::new();
    token.cancel();
    let stopped = hawdb_core::RuntimeTaskContext::new(token, None);
    let (cancel_res, cancel_used, _, _) = run_case(true, &mem, Some(&stopped));
    assert!(matches!(cancel_res, Err(HawDBError::RuntimeTaskStopped(_))));
    assert_eq!(cancel_used, 0);

    // 4. QueryExecutionObserver / EXPLAIN ANALYZE records child scan actual_rows.
    {
        let ledger = QueryMemoryLedger::new(mem.query_memory_bytes);
        let observer = crate::observer::QueryExecutionObserver::new(&scan_plan);
        let ctx = BlockingExecutionContext {
            catalog: &cat,
            memory: &mem,
            memory_ledger: &ledger,
            task_context: None,
            observer: &observer,
            graph: Some(&fixture as &dyn crate::store::GraphExecutionRead),
        };
        let mut source = PanicIfCalled;
        stream_grouped_aggregate_batches(
            &scan_plan,
            &group_keys,
            &items,
            GraphGroupKeys::Values,
            &mut source,
            ctx,
            ExecutionLimit::unlimited(),
            &mut |_| Ok(BatchControl::Continue),
        )
        .unwrap();
        let reports = observer.into_reports();
        assert_eq!(reports.operator_cardinality.len(), 1);
        assert_eq!(
            reports.operator_cardinality[0].actual_rows,
            Some(nodes.len())
        );
        assert_eq!(ledger.snapshot().used_bytes, 0);
    }

    // 5. NodeProjectionScanExec missing a referenced property in `required_properties`
    //    must fall back to `source.execute` instead of reading unprojected attributes.
    {
        struct CountingSource {
            calls: usize,
            allow_fused: bool,
        }
        impl BindingBatchSource for CountingSource {
            fn execute(
                &mut self,
                _: &PhysicalPlan,
                _: ExecutionLimit,
                _: &mut dyn FnMut(BindingBatch) -> Result<BatchControl>,
            ) -> Result<BatchControl> {
                self.calls += 1;
                Ok(BatchControl::Continue)
            }

            fn allows_fused_resident_node_scan(&self) -> bool {
                self.allow_fused
            }
        }
        let partial_proj_plan = PhysicalPlan::NodeProjectionScanExec {
            variable: "p".to_string(),
            label: "Person".to_string(),
            access: hawdb_plan_cypher::NodeProjectionAccess::LabelScan,
            required_properties: vec!["grp".to_string()], // omits "tag"
            predicate: None,
            items: Vec::new(),
        };
        let ledger = QueryMemoryLedger::new(mem.query_memory_bytes);
        let observer = crate::observer::NoopExecutionObserver;
        let ctx = BlockingExecutionContext {
            catalog: &cat,
            memory: &mem,
            memory_ledger: &ledger,
            task_context: None,
            observer: &observer,
            graph: Some(&fixture as &dyn crate::store::GraphExecutionRead),
        };
        let mut source = CountingSource {
            calls: 0,
            allow_fused: true,
        };
        stream_grouped_aggregate_batches(
            &partial_proj_plan,
            &group_keys,
            &items,
            GraphGroupKeys::Values,
            &mut source,
            ctx,
            ExecutionLimit::unlimited(),
            &mut |_| Ok(BatchControl::Continue),
        )
        .unwrap();
        assert_eq!(source.calls, 1);

        // 6. Custom BindingBatchSource with default allows_fused_resident_node_scan() == false
        //    is never silently bypassed even when graph: Some(&fixture) is present.
        let mut custom_source = CountingSource {
            calls: 0,
            allow_fused: false,
        };
        stream_grouped_aggregate_batches(
            &scan_plan,
            &group_keys,
            &items,
            GraphGroupKeys::Values,
            &mut custom_source,
            ctx,
            ExecutionLimit::unlimited(),
            &mut |_| Ok(BatchControl::Continue),
        )
        .unwrap();
        assert_eq!(custom_source.calls, 1);
    }
}
