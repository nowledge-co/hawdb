// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

//! Canonical graph relevance producer. No projection or host-supplied score
//! participates in identity, relevance, or the private scoring annotations.

use super::*;
use crate::expression::{
    evaluate_predicate_with_prepared_context, PredicateEvaluationContext, PreparedPredicate,
};
use crate::graph_seed::GraphSeedScorer;
use crate::store::admit_graph_read;
use hawdb_storage_contracts::read_view::{AdmittedVec, GraphReadAdmission, GraphReadAllocation};
use std::cmp::Ordering;
use std::sync::Arc;

pub(super) struct GraphSeedScanSpec<'a> {
    pub plan: &'a PhysicalPlan,
    pub query_parameter: &'a str,
    pub label: &'a str,
    pub variable: &'a str,
    pub score_column: &'a str,
    pub top_k: usize,
    pub node_visibility_predicate: Option<&'a Predicate>,
}

struct Candidate {
    node: NodeRecord,
    score: f64,
    allocation: Box<dyn GraphReadAllocation>,
}

fn candidate_order(left: &Candidate, right: &Candidate) -> Ordering {
    right
        .score
        .total_cmp(&left.score)
        .then(left.node.id.cmp(&right.node.id))
}

impl GraphSeedScanSpec<'_> {
    pub(super) fn stream(
        self,
        context: BatchReadContext<'_>,
        execution_limit: ExecutionLimit,
        emit: &mut dyn FnMut(BindingBatch) -> Result<BatchControl>,
    ) -> Result<BatchControl> {
        runtime_checkpoint(context.task_context)?;
        let Some(Value::String(query)) = context.parameters.get(self.query_parameter) else {
            return Err(HawDBError::Semantic(
                "graph seed query must be a string parameter".into(),
            ));
        };
        let Some(label_id) = context.catalog.label_id(self.label) else {
            return Ok(BatchControl::Continue);
        };
        if self.top_k == 0 || execution_limit.output_rows == Some(0) {
            return Ok(BatchControl::Continue);
        }
        let account = context.memory_ledger.account(
            QueryMemoryClass::BlockingState,
            "GraphSeedScan",
            context.memory.blocking_operator_bytes,
        );
        let source_account = context
            .kernel_context()
            .source_account_retaining("GraphSeedScan source", account.clone());
        let scorer = GraphSeedScorer::new(query, &source_account, context.task_context)?;
        if scorer.is_empty() {
            return Ok(BatchControl::Continue);
        }
        let var_key: Arc<str> = Arc::from(self.variable);
        let prepared_predicate = self.node_visibility_predicate.map(|predicate| {
            PreparedPredicate::with_memory_account(
                predicate,
                context.catalog,
                Some(&source_account),
            )
        });
        let mut allocate_slots = |bytes| admit_graph_read(&account, context.task_context, bytes);
        let mut candidates =
            AdmittedVec::<Candidate>::new(&GraphReadAdmission::new(&mut allocate_slots))?;
        let mut visited = 0usize;
        let required_properties = crate::plan_analysis::active_node_property_projection(self.plan);
        let mut admit_node = |bytes: usize| {
            runtime_checkpoint(context.task_context)?;
            // Maps, aliases, private annotations, and overlapping output row
            // capacity remain covered through the downstream callback.
            let bytes = bytes
                .checked_add(4096)
                .and_then(|bytes| bytes.checked_add(self.variable.len()))
                .and_then(|bytes| bytes.checked_add(self.score_column.len()))
                .ok_or_else(|| HawDBError::Execution("graph seed binding size overflow".into()))?;
            admit_graph_read(&source_account, context.task_context, bytes).map(Some)
        };
        {
            let mut visit_node = |node: NodeRecord, allocation: Box<dyn GraphReadAllocation>| {
                runtime_checkpoint(context.task_context)?;
                visited = visited.saturating_add(1);
                let node = if let Some(predicate) = self.node_visibility_predicate {
                    let mut nodes = crate::binding::GraphSlots::new();
                    nodes.insert_inline_shared(&var_key, node);
                    let mut binding = Binding {
                        values: BTreeMap::new(),
                        nodes,
                        relationships: crate::binding::GraphSlots::new(),
                    };
                    if !evaluate_predicate_with_prepared_context(
                        predicate,
                        &binding,
                        &PredicateEvaluationContext {
                            catalog: context.catalog,
                            store: context.store,
                            observer: context.observer,
                            adjacency_memory: crate::store::AdjacencyReadMemory {
                                budget_bytes: context.memory.query_memory_bytes.get(),
                                account: Some(&source_account),
                            },
                            task_context: context.task_context,
                            prepared: prepared_predicate.as_ref(),
                        },
                    )? {
                        return Ok(ScanControl::Continue);
                    }
                    binding
                        .nodes
                        .remove(self.variable)
                        .expect("canonical producer owns its node")
                } else {
                    node
                };
                let score = scorer.score(&node)?.score;
                if score <= 0.0 {
                    return Ok(ScanControl::Continue);
                }
                let mut candidate = Candidate {
                    node,
                    score,
                    allocation,
                };
                if candidates.as_slice().len() < self.top_k {
                    candidate.allocation.retain_state()?;
                    candidates.try_push(candidate)?;
                } else {
                    let (index, worst) = candidates
                        .as_slice()
                        .iter()
                        .enumerate()
                        .max_by(|(_, left), (_, right)| candidate_order(left, right))
                        .expect("nonzero topK is full");
                    if candidate_order(&candidate, worst).is_lt() {
                        // The displaced node is no longer retained. Drop it
                        // before transferring the replacement so a full K-row
                        // state is never spuriously charged as K + 1.
                        drop(candidates.swap_remove(index));
                        candidate.allocation.retain_state()?;
                        candidates.try_push(candidate)?;
                    }
                }
                Ok(ScanControl::Continue)
            };
            let mut allocator =
                hawdb_storage_contracts::read_view::ControlledGraphReadAllocator::new(
                    &mut admit_node,
                    context.task_context,
                );
            if let Some(required_properties) = required_properties.as_ref() {
                context.store.visit_projected_nodes_with_allocation(
                    Some(label_id),
                    required_properties,
                    &mut allocator,
                    &mut |input| {
                        let (projected, allocation) = input.into_parts();
                        visit_node(
                            NodeRecord {
                                id: projected.id,
                                labels: projected.labels,
                                properties: projected.properties,
                            },
                            allocation,
                        )
                    },
                )?;
            } else {
                context.store.visit_nodes_with_allocation(
                    Some(label_id),
                    &mut allocator,
                    &mut |input| {
                        let (node, allocation) = input.into_parts();
                        visit_node(node, allocation)
                    },
                )?;
            }
        }
        drop(prepared_predicate);
        runtime_checkpoint(context.task_context)?;
        context
            .observer
            .record_scan_pruning_report(ScanPruningReport {
                target_kind: ScanPruningTargetKind::Node,
                label_id: Some(label_id),
                rel_type_id: None,
                strategy: ScanPruningStrategy::FullLabelScan,
                pruned: false,
                exact_empty: visited == 0,
                candidate_count_before_pruning: visited,
                pruned_candidate_count: 0,
                candidate_count_before_filter: visited,
                output_count: candidates.as_slice().len(),
                filtered_out_count: visited.saturating_sub(candidates.as_slice().len()),
            });
        let (mut candidates, _candidate_slots) = candidates.into_parts();
        candidates.sort_unstable_by(candidate_order);
        let mut allocate_permits = |bytes| admit_graph_read(&account, context.task_context, bytes);
        let mut permits = AdmittedVec::<Box<dyn GraphReadAllocation>>::new(
            &GraphReadAdmission::new(&mut allocate_permits),
        )?;
        let mut output = AccountedBindingBatch::with_ledger(
            "GraphSeedScan",
            context.memory.batch_rows.get(),
            context.memory.batch_payload_bytes,
            context.memory_ledger,
        );
        for candidate in candidates
            .into_iter()
            .take(execution_limit.output_rows.unwrap_or(usize::MAX))
        {
            runtime_checkpoint(context.task_context)?;
            let mut values =
                BTreeMap::from([(self.score_column.to_string(), Value::Float(candidate.score))]);
            if context.observer.seed_graph_scoring_input().is_some() {
                crate::scoring::annotate_seed(&mut values, candidate.score);
            }
            let mut nodes = crate::binding::GraphSlots::new();
            nodes.insert_inline_shared(&var_key, candidate.node);
            let binding = Binding {
                values,
                nodes,
                relationships: crate::binding::GraphSlots::new(),
            };
            let bytes = binding_memory_bytes(&binding);
            output.check_row_size(bytes)?;
            if output.would_exceed_payload(bytes) && !output.is_empty() {
                let control = output.emit(emit)?;
                permits.clear();
                if control == BatchControl::Stop {
                    return Ok(control);
                }
            }
            permits.try_push(candidate.allocation)?;
            if output.push(binding, emit)? == BatchControl::Stop {
                return Ok(BatchControl::Stop);
            }
            if output.is_full() {
                let control = output.emit(emit)?;
                permits.clear();
                if control == BatchControl::Stop {
                    return Ok(control);
                }
            }
        }
        runtime_checkpoint(context.task_context)?;
        output.emit(emit)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::external::NoExternalReadOperator;
    use hawdb_storage_contracts::NodeId;

    #[test]
    fn graph_seed_prepared_predicate_and_direct_scoring_preserve_order_and_ledger() {
        let mut catalog = Catalog::default();
        let doc = catalog.get_or_create_label("Doc");
        let nodes: Vec<NodeRecord> = (0u64..20)
            .map(|id| {
                let text = if id % 4 == 0 {
                    "graph database"
                } else if id % 2 == 0 {
                    "graph"
                } else {
                    "unrelated topic"
                };
                NodeRecord {
                    id: NodeId(id),
                    labels: [doc].into_iter().collect(),
                    properties: BTreeMap::from([
                        ("tenant".to_string(), Value::String(format!("t{}", id % 16))),
                        ("body".to_string(), Value::String(text.to_string())),
                    ]),
                }
            })
            .collect();
        let store = crate::batch::tests::store::ReadFixture {
            nodes,
            ..Default::default()
        };
        let parameters =
            BTreeMap::from([("q".to_string(), Value::String("graph database".to_string()))]);
        let memory = ExecutionMemoryConfig {
            query_memory_bytes: NonZeroUsize::new(2 * 1024 * 1024).unwrap(),
            blocking_operator_bytes: NonZeroUsize::new(1024 * 1024).unwrap(),
            batch_rows: NonZeroUsize::new(8).unwrap(),
            batch_payload_bytes: NonZeroUsize::new(256 * 1024).unwrap(),
            ..Default::default()
        };
        let tenants_10: Vec<Value> = [0, 2, 4, 6, 8, 10, 12, 14, 15, 13]
            .into_iter()
            .map(|v| Value::String(format!("t{v}")))
            .collect();

        for (predicate, top_k, expected_ids) in [
            (
                Some(Predicate::PropertyIn {
                    variable: "n".into(),
                    property: "tenant".into(),
                    values: tenants_10,
                }),
                4,
                vec![0u64, 4, 8, 12],
            ),
            (
                Some(Predicate::PropertyEq {
                    variable: "n".into(),
                    property: "tenant".into(),
                    value: Value::String("t2".into()),
                }),
                4,
                vec![2u64, 18],
            ),
            (None, 6, vec![0u64, 4, 8, 12, 16, 2]),
        ] {
            let plan = PhysicalPlan::GraphSeedScan {
                query_parameter: "q".into(),
                label: "Doc".into(),
                variable: "n".into(),
                score_column: "score".into(),
                top_k,
                node_visibility_predicate: predicate,
            };
            let mut ext = NoExternalReadOperator;
            let adapter = BatchExternalReadAdapter::new(&mut ext);
            let observer = QueryExecutionObserver::new(&plan);
            let ledger = QueryMemoryLedger::new(memory.query_memory_bytes);
            let mut rows = Vec::new();
            execute_binding_batches(
                &plan,
                BatchReadContext {
                    catalog: &catalog,
                    store: &store,
                    memory: &memory,
                    memory_ledger: &ledger,
                    parameters: &parameters,
                    external: &adapter,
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
            let got_ids: Vec<u64> = rows.iter().map(|r| r.nodes["n"].id.0).collect();
            assert_eq!(got_ids, expected_ids);
            for window in rows.windows(2) {
                let (Value::Float(a), Value::Float(b)) =
                    (&window[0].values["score"], &window[1].values["score"])
                else {
                    panic!("expected float score");
                };
                assert!(a >= b);
            }
            assert_eq!(ledger.snapshot().used_bytes, 0);
        }
    }
}
