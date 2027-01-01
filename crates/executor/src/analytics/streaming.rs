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
use crate::binding::value_memory_bytes;
use hawdb_analytics::{AnalyticsEdgeSource, StreamingGraph};
use hawdb_storage_contracts::{adjacency::AdjacencyDirection, NodeId};

// Includes original IDs, member vectors, overlapping contraction state, dense
// neighbor membership, algorithm scratch, and Vec capacity growth. Results are
// accounted separately, including all requested hierarchy levels.
const LOUVAIN_NODE_STATE_BYTES: usize = 576;
const PAGE_RANK_NODE_STATE_BYTES: usize = 192;

struct EdgeSource<'a> {
    context: GraphAlgorithmContext<'a>,
    rel_types: &'a [String],
    relationship_predicates:
        &'a BTreeMap<String, hawdb_storage_contracts::projection::ProjectedRelationshipPredicate>,
    record_budget: usize,
    record_account: crate::QueryMemoryAccount,
}

impl AnalyticsEdgeSource for EdgeSource<'_> {
    fn visit_neighbors(
        &self,
        node: NodeId,
        undirected: bool,
        visitor: &mut dyn FnMut(NodeId) -> Result<()>,
    ) -> Result<()> {
        runtime_checkpoint(self.context.task_context)?;
        let mut ordinal = 0usize;
        let mut scan = |direction, rel_type| {
            let mut admit = |bytes| {
                if bytes > self.record_budget {
                    return Err(HawDBError::Execution(format!("GraphAlgorithm streaming adjacency record requires {bytes} bytes, exceeding query_memory_bytes {}", self.record_budget)));
                }
                crate::store::admit_graph_read(
                    &self.record_account,
                    self.context.task_context,
                    bytes,
                )
                .map(Some)
            };
            let control = if self.relationship_predicates.is_empty() {
                self.context
                    .store
                    .visit_ordered_adjacency_entries_with_allocation(
                        (node, Some(rel_type), direction),
                        crate::store::AdjacencyReadMemory {
                            budget_bytes: self.record_budget,
                            account: Some(&self.record_account),
                        },
                        &mut hawdb_storage_contracts::read_view::ControlledGraphReadAllocator::new(
                            &mut admit,
                            self.context.task_context,
                        ),
                        &mut |entry| {
                            if ordinal.is_multiple_of(1024) {
                                runtime_checkpoint(self.context.task_context)?;
                            }
                            ordinal = ordinal.saturating_add(1);
                            visitor(entry.neighbor_id)?;
                            Ok(ScanControl::Continue)
                        },
                    )?
            } else {
                self.context
                    .store
                    .visit_ordered_adjacent_relationships_with_allocation(
                        node,
                        Some(rel_type),
                        direction,
                        crate::store::AdjacencyReadMemory {
                            budget_bytes: self.record_budget,
                            account: Some(&self.record_account),
                        },
                        &mut hawdb_storage_contracts::read_view::ControlledGraphReadAllocator::new(
                            &mut admit,
                            self.context.task_context,
                        ),
                        &mut |input| {
                            let (relationship, _allocation) = input.into_parts();
                            if ordinal.is_multiple_of(1024) {
                                runtime_checkpoint(self.context.task_context)?;
                            }
                            ordinal = ordinal.saturating_add(1);
                            if self
                                .context
                                .catalog
                                .rel_type_name(relationship.rel_type)
                                .and_then(|name| self.relationship_predicates.get(name))
                                .is_some_and(|predicate| {
                                    !predicate.matches(&relationship.properties)
                                })
                            {
                                return Ok(ScanControl::Continue);
                            }
                            visitor(match direction {
                                AdjacencyDirection::Outgoing => relationship.target,
                                AdjacencyDirection::Incoming => relationship.source,
                            })?;
                            Ok(ScanControl::Continue)
                        },
                    )?
            };
            if control == ScanControl::Stop {
                return Err(HawDBError::Execution(
                    "streaming analytics adjacency scan is incomplete".into(),
                ));
            }
            Ok(())
        };
        for kind in self.context.catalog.rel_types() {
            if !self.rel_types.is_empty() && !self.rel_types.iter().any(|name| name == &kind.name) {
                continue;
            }
            scan(AdjacencyDirection::Outgoing, kind.id)?;
            if undirected {
                scan(AdjacencyDirection::Incoming, kind.id)?;
            }
        }
        runtime_checkpoint(self.context.task_context)
    }
}

impl GraphAlgorithmSpec<'_> {
    pub(super) fn stream_external_with_identity(
        self,
        context: GraphAlgorithmContext<'_>,
        execution_limit: ExecutionLimit,
        identity: GraphAlgorithmIdentity,
        emit: &mut dyn FnMut(BindingBatch) -> Result<BatchControl>,
    ) -> Result<BatchControl> {
        let definition = context
            .store
            .projected_graph_definition(self.graph_name)
            .ok_or_else(|| {
                HawDBError::Execution(format!(
                    "projected graph '{}' does not exist",
                    self.graph_name
                ))
            })?;
        self.validate_options()?;
        let visibility = self
            .node_visibility_predicate
            .as_ref()
            .map(property_filter_from_predicate)
            .transpose()?;
        let state_account = context.memory_ledger.account(
            QueryMemoryClass::BlockingState,
            "GraphAlgorithm",
            context.memory.blocking_operator_bytes,
        );
        let mut tracker = OperatorMemoryTracker::with_account(
            context.memory.blocking_operator_bytes,
            state_account.clone(),
        );
        let source_account = context.memory_ledger.source_account_retaining(
            "GraphAlgorithm streaming source",
            context.memory.query_memory_bytes,
            state_account,
        );
        let mut node_count = 0;
        let result = (|| {
            runtime_checkpoint(context.task_context)?;
            let levels = match self.algorithm {
                GraphAlgorithmKind::PageRank => 1,
                GraphAlgorithmKind::Louvain => {
                    if self.louvain_options()?.hierarchy {
                        self.louvain_options()?.max_levels.max(1)
                    } else {
                        1
                    }
                }
            };
            let result_per_node = match self.algorithm {
                GraphAlgorithmKind::PageRank => {
                    std::mem::size_of::<hawdb_analytics::PageRankScore>() * 2
                }
                GraphAlgorithmKind::Louvain => {
                    std::mem::size_of::<hawdb_analytics::HierarchicalCommunityAssignment>()
                        .saturating_mul(levels)
                        .saturating_mul(2)
                }
            };
            let state_per_node = match self.algorithm {
                GraphAlgorithmKind::PageRank => PAGE_RANK_NODE_STATE_BYTES,
                GraphAlgorithmKind::Louvain => LOUVAIN_NODE_STATE_BYTES,
            };
            let per_node = state_per_node.saturating_add(result_per_node);
            let mut nodes = Vec::new();
            let mut ordinal = 0usize;
            let mut consume = |node: NodeRecord| {
                if ordinal.is_multiple_of(1024) {
                    runtime_checkpoint(context.task_context)?;
                }
                ordinal = ordinal.saturating_add(1);
                if !(definition.node_labels.is_empty()
                    || node.labels.iter().any(|label| {
                        context.catalog.label_name(*label).is_some_and(|name| {
                            definition
                                .node_labels
                                .iter()
                                .any(|selected| selected == name)
                        })
                    }))
                    || visibility
                        .as_ref()
                        .is_some_and(|filter| !node_matches_property_filter(&node, filter))
                {
                    return Ok(ScanControl::Continue);
                }
                charge_graph_algorithm_memory("streaming", "node scan", &mut tracker, per_node)?;
                nodes.push(node.id);
                Ok(ScanControl::Continue)
            };
            let mut admit = |bytes| {
                crate::store::admit_graph_read(&source_account, context.task_context, bytes)
                    .map(Some)
            };
            let required_properties = visibility
                .as_ref()
                .map(crate::traversal::property_filter_required_properties)
                .unwrap_or_default();
            let control = context.store.visit_projected_nodes_with_allocation(
                None,
                &required_properties,
                &mut hawdb_storage_contracts::read_view::ControlledGraphReadAllocator::new(
                    &mut admit,
                    context.task_context,
                ),
                &mut |input| {
                    let (node, _allocation) = input.into_parts();
                    consume(NodeRecord {
                        id: node.id,
                        labels: node.labels,
                        properties: node.properties,
                    })
                },
            )?;
            if control == ScanControl::Stop {
                return Err(HawDBError::Execution(
                    "streaming analytics node scan is incomplete".into(),
                ));
            }
            nodes.sort_unstable();
            node_count = nodes.len();
            let source = EdgeSource {
                context,
                rel_types: &definition.rel_types,
                relationship_predicates: &definition.relationship_predicates,
                record_budget: context.memory.query_memory_bytes.get(),
                record_account: source_account.clone(),
            };
            let graph = StreamingGraph::new(
                &source,
                nodes,
                matches!(self.algorithm, GraphAlgorithmKind::Louvain),
            )?;
            let result_rows: Result<_> = match self.algorithm {
                GraphAlgorithmKind::PageRank => {
                    let rows = graph
                        .page_rank_procedure(self.page_rank_options()?, context.task_context)
                        .map(AlgorithmRows::PageRank);
                    drop(graph);
                    rows
                }
                GraphAlgorithmKind::Louvain => graph
                    .louvain_procedure(self.louvain_options()?, context.task_context)
                    .map(AlgorithmRows::Louvain),
            };
            let rows = result_rows?;
            // All graph computation has completed before any result is emitted.
            // Drop graph state, retaining only the admitted scalar result vector.
            tracker.reset();
            let result_bytes = rows.memory_bytes();
            charge_graph_algorithm_memory("streaming", "result", &mut tracker, result_bytes)?;
            // Hydrate once per original node before emitting, so a late lookup
            // failure cannot expose a prefix of identity-bearing algorithm rows.
            // Canonical output identities use the query allowance independently
            // of the scalar algorithm result vector's retained-state cap.
            let mut identity_tracker = OperatorMemoryTracker::with_account(
                context.memory.query_memory_bytes,
                context.memory_ledger.account(
                    QueryMemoryClass::ResultMaterialization,
                    "GraphAlgorithm streaming identity staging",
                    context.memory.query_memory_bytes,
                ),
            );
            let mut identities = BTreeMap::new();
            if !identity.is_empty() {
                identity_tracker.try_charge(1024)?;
                for (ordinal, node) in rows
                    .node_ids()
                    .take(execution_limit.output_rows.unwrap_or(usize::MAX))
                    .enumerate()
                {
                    if ordinal.is_multiple_of(1024) {
                        runtime_checkpoint(context.task_context)?;
                    }
                    if identities.contains_key(&node) {
                        continue;
                    }
                    let mut values = BTreeMap::new();
                    let hydration = append_node_identity(
                        &mut values,
                        context,
                        node,
                        &definition.node_labels,
                        identity,
                        &source_account,
                    )?;
                    let values = [
                        values.remove("node_id"),
                        values.remove("node_label"),
                        values.remove("node_labels"),
                    ];
                    let bytes = identity_entries(&values).fold(
                        std::mem::size_of::<(NodeId, [Option<Value>; 3])>().saturating_mul(3),
                        |bytes, (_, value)| bytes.saturating_add(value_memory_bytes(value)),
                    );
                    identity_tracker.try_charge(bytes)?;
                    identities.insert(node, values);
                    drop(hydration);
                }
            }
            let mut batch = Vec::new();
            let mut batch_bytes = 0usize;
            let mut batch_spare_slot_bytes = 0usize;
            let mut output_tracker = OperatorMemoryTracker::with_account(
                context.memory.query_memory_bytes,
                context.memory_ledger.account(
                    QueryMemoryClass::ResultMaterialization,
                    "GraphAlgorithm streaming output",
                    context.memory.query_memory_bytes,
                ),
            );
            // Identity-bearing results must reject every row and output admission
            // before the first callback, including a large identity at the end.
            let staged_output = !identity.is_empty();
            if staged_output {
                let mut peak = 0usize;
                let mut bytes = 0usize;
                let mut count = 0usize;
                for (ordinal, node) in rows
                    .node_ids()
                    .take(execution_limit.output_rows.unwrap_or(usize::MAX))
                    .enumerate()
                {
                    if ordinal.is_multiple_of(1024) {
                        runtime_checkpoint(context.task_context)?;
                    }
                    let row_bytes = rows.binding_bytes(self.score_column, &identities[&node]);
                    check_algorithm_row_payload(
                        row_bytes,
                        context.memory.batch_payload_bytes.get(),
                    )?;
                    if count == context.memory.batch_rows.get()
                        || bytes.saturating_add(row_bytes)
                            > context.memory.batch_payload_bytes.get()
                    {
                        peak = peak.max(bytes);
                        bytes = 0;
                        count = 0;
                    }
                    bytes = bytes.saturating_add(row_bytes);
                    count += 1;
                }
                output_tracker.try_charge(peak.max(bytes))?;
            }
            for (ordinal, mut row) in rows
                .bindings(self.score_column)
                .take(execution_limit.output_rows.unwrap_or(usize::MAX))
                .enumerate()
            {
                if ordinal.is_multiple_of(1024) {
                    runtime_checkpoint(context.task_context)?;
                }
                let identity = if !identity.is_empty() {
                    let Some(Value::Int(node)) = row.values.get("node") else {
                        return Err(HawDBError::StorageIntegrity(
                            "graph algorithm returned an invalid node identity".into(),
                        ));
                    };
                    Some(&identities[&NodeId(*node as u64)])
                } else {
                    None
                };
                let bytes = crate::binding::binding_memory_bytes_with_values(
                    &row,
                    row.values
                        .iter()
                        .map(|(name, value)| (name.as_str(), value))
                        .chain(identity.into_iter().flat_map(identity_entries)),
                );
                check_algorithm_row_payload(bytes, context.memory.batch_payload_bytes.get())?;
                let mut net_bytes = if staged_output {
                    bytes
                } else {
                    crate::pipeline::net_binding_row_bytes(bytes, batch_spare_slot_bytes)
                };
                if !batch.is_empty()
                    && (batch.len() == context.memory.batch_rows.get()
                        || batch_bytes.saturating_add(net_bytes)
                            > context.memory.batch_payload_bytes.get()
                        || (!staged_output && output_tracker.would_exceed(net_bytes)))
                {
                    let control = emit(std::mem::take(&mut batch))?;
                    if !staged_output {
                        output_tracker.reset();
                    }
                    batch_bytes = 0;
                    batch_spare_slot_bytes = 0;
                    if control == BatchControl::Stop {
                        return Ok(BatchControl::Stop);
                    }
                    runtime_checkpoint(context.task_context)?;
                    net_bytes = bytes;
                }
                if !staged_output {
                    output_tracker.try_charge(net_bytes)?;
                }
                if let Some(values) = identity {
                    row.values.extend(
                        identity_entries(values)
                            .map(|(name, value)| (name.to_string(), value.clone())),
                    );
                }
                batch_bytes = batch_bytes.saturating_add(net_bytes);
                if staged_output {
                    crate::pipeline::grow_binding_batch_prepaid(
                        &mut batch,
                        context.memory.batch_rows.get(),
                        batch_bytes,
                        output_tracker
                            .used_bytes
                            .min(context.memory.batch_payload_bytes.get()),
                    );
                } else {
                    let added_spare = crate::pipeline::consume_or_grow_binding_slot_for_tracker(
                        &mut batch,
                        context.memory.batch_rows.get(),
                        context.memory.batch_payload_bytes.get(),
                        batch_bytes,
                        &mut output_tracker,
                        &mut batch_spare_slot_bytes,
                    );
                    batch_bytes = batch_bytes.saturating_add(added_spare);
                }
                batch.push(row);
            }
            if !batch.is_empty() {
                let control = emit(batch)?;
                runtime_checkpoint(context.task_context)?;
                return Ok(control);
            }
            Ok(BatchControl::Continue)
        })();
        let mut report = graph_algorithm_memory_report(&tracker, node_count, context.memory);
        report.operator = "GraphAlgorithmStreaming".into();
        context.observer.record_blocking_memory_report(report);
        result
    }
}

fn identity_entries(values: &[Option<Value>; 3]) -> impl Iterator<Item = (&str, &Value)> {
    ["node_id", "node_label", "node_labels"]
        .into_iter()
        .zip(values)
        .filter_map(|(name, value)| value.as_ref().map(|value| (name, value)))
}

enum AlgorithmRows {
    PageRank(Vec<hawdb_analytics::PageRankScore>),
    Louvain(Vec<hawdb_analytics::HierarchicalCommunityAssignment>),
}

impl AlgorithmRows {
    fn node_ids(&self) -> Box<dyn Iterator<Item = NodeId> + '_> {
        match self {
            Self::PageRank(rows) => Box::new(rows.iter().map(|row| row.node)),
            Self::Louvain(rows) => Box::new(rows.iter().map(|row| row.node)),
        }
    }

    fn memory_bytes(&self) -> usize {
        match self {
            Self::PageRank(rows) => {
                estimated_vec_memory_bytes::<hawdb_analytics::PageRankScore>(rows.len())
            }
            Self::Louvain(rows) => estimated_vec_memory_bytes::<
                hawdb_analytics::HierarchicalCommunityAssignment,
            >(rows.len()),
        }
    }

    fn binding_bytes(&self, score_column: &str, identity: &[Option<Value>; 3]) -> usize {
        let scalar = Value::Int(0);
        let score = if matches!(self, Self::Louvain(_)) {
            "louvain_id"
        } else {
            score_column
        };
        crate::binding::binding_memory_bytes_with_parts(
            [("node", &scalar), (score, &scalar)]
                .into_iter()
                .chain(matches!(self, Self::Louvain(_)).then_some(("level", &scalar)))
                .chain(identity_entries(identity)),
            std::iter::empty(),
            std::iter::empty(),
        )
    }

    fn bindings(self, score_column: &str) -> Box<dyn Iterator<Item = Binding> + '_> {
        match self {
            Self::PageRank(rows) => Box::new(rows.into_iter().map(|row| Binding {
                values: BTreeMap::from([
                    ("node".into(), Value::Int(row.node.0 as i64)),
                    (score_column.into(), Value::Float(row.score)),
                ]),
                nodes: BTreeMap::new().into(),
                relationships: BTreeMap::new().into(),
            })),
            Self::Louvain(rows) => Box::new(rows.into_iter().map(|row| Binding {
                values: BTreeMap::from([
                    ("node".into(), Value::Int(row.node.0 as i64)),
                    ("level".into(), Value::Int(row.level as i64)),
                    ("louvain_id".into(), Value::Int(row.community.0 as i64)),
                ]),
                nodes: BTreeMap::new().into(),
                relationships: BTreeMap::new().into(),
            })),
        }
    }
}
