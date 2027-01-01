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

//! Storage-implementation-neutral node scan and lookup operators.

pub(crate) mod owned;

#[cfg(test)]
#[path = "scan/binding_tests.rs"]
mod binding_tests;

use crate::binding::{
    binding_memory_bytes, binding_memory_bytes_with_parts, binding_payload_bytes_with_parts,
    node_memory_bytes, projected_node_binding_memory_bytes, Binding, GraphSlots,
};
use crate::expression::{
    evaluate_predicate_with_context, evaluate_projection_in_graph, prepare_borrowed_projection,
    property_filter_from_predicate, push_borrowed_projection, push_borrowed_projection_filtered,
    ExpressionGraph, PreparedProjectionExpressions, ProjectedValue, SmallBorrowedProjection,
};
use crate::kernel::{push_bounded_operator_binding, OperatorMemoryTracker};
use crate::observer::ExecutionObserver;
use crate::pipeline::{
    runtime_checkpoint, AccountedBindingBatch, BatchControl, BindingBatch, FilteredBatchControl,
};
use crate::predicate::{
    label_ids_for_pattern, node_matches_label_pattern, node_matches_property_filter,
};
use crate::store::{AdjacencyReadMemory, GraphExecutionRead, ScanControl};
use crate::traversal::{
    projected_node_scoped, visit_zero_hop_expand_target, BoundedExpandSpec, OneHopRelationshipSpec,
};
use crate::{ExecutionLimit, QueryMemoryAccount};
use hawdb_core::{
    Catalog, HawDBError, LabelId, RelTypeId, RelationshipDirection, Result, RuntimeTaskContext,
    Value,
};
use hawdb_plan_cypher::{
    ComparisonOp, ExactPropertySeekBranch, NodeProjectionAccess, Predicate, Projection,
    ProjectionExpression,
};
use hawdb_storage_contracts::{
    adjacency::AdjacencyDirection,
    mutation::PropertyFilter,
    scan::{
        RangeBound, ScanPredicate, ScanPruningReport, ScanPruningStrategy, ScanPruningTargetKind,
    },
    NodeId, NodeRecord, ProjectedNodeRecord, RelRecord,
};
use std::collections::{BTreeMap, BTreeSet};
use std::num::NonZeroUsize;

#[derive(Clone, Copy)]
pub struct NodeScanSpec<'a> {
    pub variable: &'a str,
    pub label: &'a str,
    pub property_filter: Option<&'a PropertyFilter>,
}

#[derive(Clone, Copy)]
pub struct NodeProjectionScanSpec<'a> {
    pub variable: &'a str,
    pub label: &'a str,
    pub access: &'a NodeProjectionAccess,
    pub required_properties: &'a [String],
    pub predicate: Option<&'a Predicate>,
    pub items: &'a [Projection],
}

#[derive(Clone, Copy)]
pub struct NodeScanContext<'a> {
    pub catalog: &'a Catalog,
    pub store: &'a dyn GraphExecutionRead,
    pub execution_limit: ExecutionLimit,
    pub memory_budget: NonZeroUsize,
    pub memory_account: &'a QueryMemoryAccount,
    pub batch_memory_budget: NonZeroUsize,
    pub batch_memory_account: &'a QueryMemoryAccount,
    pub batch_rows: usize,
    pub task_context: Option<&'a RuntimeTaskContext>,
}

impl<'a> NodeScanContext<'a> {
    /// The scan's store and budgets for expressions that read the graph.
    fn expression_graph(self, observer: &'a dyn ExecutionObserver) -> ExpressionGraph<'a> {
        ExpressionGraph {
            store: self.store,
            context: crate::graph_match::MatchContext {
                spill: None,
                catalog: self.catalog,
                observer,
                task_context: self.task_context,
                query_memory_bytes: self.memory_budget,
                blocking_operator_bytes: self.memory_budget,
            },
            account: Some(self.memory_account),
        }
    }

    fn source_account(self) -> QueryMemoryAccount {
        self.memory_account
            .clone()
            .with_retained_state(self.retained_account("Node scan retained read keys"))
    }

    fn retained_account(self, owner: &'static str) -> QueryMemoryAccount {
        self.memory_account
            .retained_state()
            .cloned()
            .unwrap_or_else(|| {
                self.memory_account.sibling(
                    crate::QueryMemoryClass::BlockingState,
                    owner,
                    self.memory_budget,
                )
            })
    }

    fn pruned_scan(
        self,
        label_id: Option<LabelId>,
        filter: Option<&PropertyFilter>,
    ) -> Result<crate::store::PrunedNodeScan<'a>> {
        self.store.scan_nodes_with_filter_pruning_admitted(
            self.catalog,
            label_id,
            filter,
            &mut |bytes| {
                crate::store::admit_graph_read(self.memory_account, self.task_context, bytes)
            },
        )
    }

    fn shared_pruned_scan(
        self,
        label_id: Option<LabelId>,
        filter: Option<&PropertyFilter>,
    ) -> Result<Option<crate::store::SharedPrunedNodeScan<'a>>> {
        self.store.scan_shared_nodes_with_filter_pruning_admitted(
            self.catalog,
            label_id,
            filter,
            &mut |bytes| {
                crate::store::admit_graph_read(self.memory_account, self.task_context, bytes)
            },
        )
    }

    fn output_batch(self, operator: &'static str) -> AccountedBindingBatch {
        AccountedBindingBatch::with_account(
            operator,
            self.batch_rows,
            self.batch_memory_budget,
            self.batch_memory_account.clone(),
        )
    }

    fn visit_projected_property(
        self,
        label: LabelId,
        property: &str,
        values: &[Value],
        properties: &BTreeSet<String>,
        admit: &mut hawdb_storage_contracts::read_view::GraphReadAllocator<'_>,
        consumer: &mut dyn FnMut(ProjectedNodeRecord) -> Result<ScanControl>,
    ) -> Result<ScanControl> {
        if !self.store.is_out_of_core()
            && self.catalog.has_scalar_property_index(label, property)
            && let Some(control) = self
                .store
                .visit_indexed_projected_nodes_by_property_admitted(
                    label, property, values, properties, admit, consumer,
                )?
        {
            return Ok(control);
        }
        self.store.visit_projected_nodes_by_property_admitted(
            label, property, values, properties, admit, consumer,
        )
    }
}

#[derive(Default)]
pub struct AdjacencyExpandFilters<'a> {
    pub relationship_scan_filter: Option<&'a PropertyFilter>,
    pub target_scan_filter: Option<&'a PropertyFilter>,
}

pub(crate) struct ExpandReadContext<'a> {
    pub(crate) rel_type_id: Option<RelTypeId>,
    pub(crate) target_label_ids: Option<&'a [LabelId]>,
    pub(crate) target_properties: Option<&'a BTreeSet<String>>,
    pub(crate) rel_properties_projected: Option<&'a BTreeSet<String>>,
    pub(crate) filters: &'a AdjacencyExpandFilters<'a>,
    pub(crate) store: &'a dyn GraphExecutionRead,
    pub(crate) memory: AdjacencyReadMemory<'a>,
    pub(crate) task_context: Option<&'a RuntimeTaskContext>,
    pub(crate) observer: &'a dyn ExecutionObserver,
}

pub struct ExpandedBinding {
    pub binding: Binding,
    pub target_id: Option<NodeId>,
    pub hop: usize,
}

#[derive(Clone, Copy)]
pub struct AdjacencyExpandSpec<'a> {
    pub source_variable: &'a str,
    pub rel_variable: Option<&'a str>,
    pub rel_properties: &'a BTreeMap<String, Value>,
    pub direction: RelationshipDirection,
    pub target_variable: &'a str,
    pub min_hops: usize,
    pub max_hops: usize,
    pub optional: bool,
}

/// The complete borrowed output estimate travels to the owner that will retain
/// it. Source graph-read permits do not authorize these additional row copies.
pub(crate) struct ExpandedBindingPreview<'a> {
    pub(crate) input: &'a Binding,
    pub(crate) memory_bytes: usize,
    pub(crate) payload_bytes: usize,
    pub(crate) target_id: Option<NodeId>,
    pub(crate) hop: usize,
}

pub(crate) trait ExpandedBindingConsumer {
    /// Check limits, flush if needed and reserve output ownership before calling
    /// `create`. A normal Stop must not invoke the constructor.
    fn push(
        &mut self,
        preview: ExpandedBindingPreview<'_>,
        create: impl FnOnce(
            Option<&mut crate::binding::GraphSlotPairPool<NodeRecord>>,
        ) -> ExpandedBinding,
    ) -> Result<ScanControl>;
}

struct StandaloneExpandConsumer<'a> {
    memory: AdjacencyReadMemory<'a>,
    task_context: Option<&'a RuntimeTaskContext>,
    consumer: &'a mut dyn FnMut(ExpandedBinding) -> Result<ScanControl>,
}

impl ExpandedBindingConsumer for StandaloneExpandConsumer<'_> {
    fn push(
        &mut self,
        preview: ExpandedBindingPreview<'_>,
        create: impl FnOnce(
            Option<&mut crate::binding::GraphSlotPairPool<NodeRecord>>,
        ) -> ExpandedBinding,
    ) -> Result<ScanControl> {
        ensure_expanded_binding_fits(preview.memory_bytes, self.memory.budget_bytes)?;
        let _output = self
            .memory
            .admit_node(preview.memory_bytes, 0, self.task_context)?;
        (self.consumer)(create(None))
    }
}

#[allow(clippy::too_many_arguments)]
pub fn stream_expand_binding(
    binding: &Binding,
    spec: AdjacencyExpandSpec<'_>,
    rel_type_id: Option<RelTypeId>,
    target_label_ids: Option<&[LabelId]>,
    filters: &AdjacencyExpandFilters<'_>,
    store: &dyn GraphExecutionRead,
    memory: AdjacencyReadMemory<'_>,
    task_context: Option<&RuntimeTaskContext>,
    observer: &dyn ExecutionObserver,
    consumer: &mut dyn FnMut(ExpandedBinding) -> Result<ScanControl>,
) -> Result<ScanControl> {
    stream_expand_binding_admitted(
        binding,
        spec,
        ExpandReadContext {
            rel_type_id,
            target_label_ids,
            target_properties: None,
            rel_properties_projected: None,
            filters,
            store,
            memory,
            task_context,
            observer,
        },
        &mut StandaloneExpandConsumer {
            memory,
            task_context,
            consumer,
        },
    )
}

/// Reusable per-operator expand state (slot key caches and live `Weak` target
/// node records) valid within one immutable `GraphStore` snapshot.
#[derive(Default)]
pub(crate) struct ExpandScratch {
    target_cache: crate::traversal::TargetNodeCache,
    target_key: Option<std::sync::Arc<str>>,
    rel_key: Option<std::sync::Arc<str>>,
}

pub(crate) fn stream_expand_binding_admitted(
    binding: &Binding,
    spec: AdjacencyExpandSpec<'_>,
    context: ExpandReadContext<'_>,
    consumer: &mut impl ExpandedBindingConsumer,
) -> Result<ScanControl> {
    let mut scratch = ExpandScratch::default();
    stream_expand_binding_admitted_cached(binding, spec, context, &mut scratch, consumer)
}

pub(crate) fn stream_expand_binding_admitted_cached(
    binding: &Binding,
    spec: AdjacencyExpandSpec<'_>,
    context: ExpandReadContext<'_>,
    scratch: &mut ExpandScratch,
    consumer: &mut impl ExpandedBindingConsumer,
) -> Result<ScanControl> {
    let ExpandReadContext {
        rel_type_id,
        target_label_ids,
        target_properties,
        rel_properties_projected,
        filters,
        store,
        memory,
        task_context,
        observer,
    } = context;
    runtime_checkpoint(task_context)?;
    if has_null_expand_constraint(binding, &spec) {
        return stream_unmatched_expand_binding(binding, &spec, consumer);
    }
    let source = binding.nodes.get(spec.source_variable).ok_or_else(|| {
        HawDBError::Execution(format!(
            "missing variable '{}' during expand",
            spec.source_variable
        ))
    })?;
    let bound_target_id = binding.nodes.get(spec.target_variable).map(|node| node.id);
    let bound_relationship_id = spec
        .rel_variable
        .and_then(|name| binding.relationships.get(name))
        .map(|relationship| relationship.id);
    let mut matched = false;
    let ExpandScratch {
        target_cache,
        target_key,
        rel_key,
    } = scratch;
    let control = if rel_type_id.is_none()
        || spec.rel_variable.is_some()
        || !spec.rel_properties.is_empty()
        || filters.relationship_scan_filter.is_some()
        // Directed anonymous one-hop matches need only neighbor and edge IDs.
        // Share the batch's projected target cache for incoming edges too.
        || (spec.direction == RelationshipDirection::Undirected
            && spec.min_hops == 1
            && spec.max_hops == 1)
    {
        crate::traversal::visit_one_hop_relationships_projected(
            store,
            OneHopRelationshipSpec {
                source: source.id,
                rel_type_id,
                target_label_ids,
                rel_properties: spec.rel_properties,
                relationship_scan_filter: filters.relationship_scan_filter,
                direction: spec.direction,
            },
            memory,
            observer,
            task_context,
            crate::traversal::OneHopProjection {
                target_properties,
                rel_properties: rel_properties_projected,
            },
            &mut |relationship, target| {
                runtime_checkpoint(task_context)?;
                if bound_relationship_id.is_some_and(|id| id != relationship.id)
                    || bound_target_id.is_some_and(|node_id| node_id != target.id)
                    || filters
                        .target_scan_filter
                        .is_some_and(|filter| !node_matches_property_filter(&target, filter))
                {
                    return Ok(ScanControl::Continue);
                }
                let target_id = target.id;
                let relationship_output = spec.rel_variable.map(|name| (name, &relationship));
                let preview = expanded_binding_preview(
                    binding,
                    Some((spec.target_variable, &target)),
                    relationship_output,
                    [None, None],
                    Some(target_id),
                    1,
                );
                matched = true;
                consumer.push(preview, |node_slot_pool| ExpandedBinding {
                    binding: owned_expanded_binding_pooled(
                        binding,
                        Some((spec.target_variable, target)),
                        spec.rel_variable.map(|name| (name, relationship)),
                        Some(&mut *target_key),
                        Some(&mut *rel_key),
                        node_slot_pool,
                    ),
                    target_id: Some(target_id),
                    hop: 1,
                })
            },
        )?
    } else {
        let Some(rel_type_id) = rel_type_id else {
            return Err(HawDBError::Execution(
                "typed bounded expand is missing a relationship type".to_string(),
            ));
        };
        crate::traversal::visit_bounded_expand_target_arcs_projected(
            store,
            BoundedExpandSpec {
                source: source.id,
                rel_type_id,
                direction: spec.direction,
                target_label_ids,
                min_hops: spec.min_hops,
                max_hops: spec.max_hops,
            },
            target_properties,
            target_cache,
            memory,
            task_context,
            &mut |target, hop| {
                let (control, target_matched) = stream_expanded_node_arc_binding(
                    binding, &spec, filters, target, hop, target_key, consumer,
                )?;
                matched |= target_matched;
                Ok(control)
            },
        )?
    };
    if control == ScanControl::Stop {
        return Ok(ScanControl::Stop);
    }
    if !matched {
        return stream_unmatched_expand_binding(binding, &spec, consumer);
    }
    Ok(ScanControl::Continue)
}

fn has_null_expand_constraint(binding: &Binding, spec: &AdjacencyExpandSpec<'_>) -> bool {
    [
        Some(spec.source_variable),
        Some(spec.target_variable),
        spec.rel_variable,
    ]
    .into_iter()
    .flatten()
    .any(|name| binding.values.get(name) == Some(&Value::Null))
}

fn expanded_binding_preview<'a>(
    binding: &'a Binding,
    target: Option<(&str, &NodeRecord)>,
    relationship: Option<(&str, &RelRecord)>,
    null_variables: [Option<&str>; 2],
    target_id: Option<NodeId>,
    hop: usize,
) -> ExpandedBindingPreview<'a> {
    let values = || {
        binding
            .values
            .iter()
            .map(|(name, value)| (name.as_str(), value))
            .chain(
                null_variables
                    .into_iter()
                    .flatten()
                    .map(|name| (name, &Value::Null)),
            )
    };
    let nodes = || {
        binding
            .nodes
            .iter()
            .filter(|(name, _)| target.is_none_or(|(replacement, _)| *name != replacement))
            .chain(target)
    };
    let relationships = || {
        binding
            .relationships
            .iter()
            .filter(|(name, _)| relationship.is_none_or(|(replacement, _)| *name != replacement))
            .chain(relationship)
    };
    ExpandedBindingPreview {
        input: binding,
        memory_bytes: binding_memory_bytes_with_parts(values(), nodes(), relationships()),
        payload_bytes: binding_payload_bytes_with_parts(values(), nodes(), relationships()),
        target_id,
        hop,
    }
}

#[cfg(test)]
fn owned_expanded_binding(
    binding: &Binding,
    target: Option<(&str, NodeRecord)>,
    relationship: Option<(&str, RelRecord)>,
    target_key: Option<&mut Option<std::sync::Arc<str>>>,
    rel_key: Option<&mut Option<std::sync::Arc<str>>>,
) -> Binding {
    owned_expanded_binding_pooled(binding, target, relationship, target_key, rel_key, None)
}

fn owned_expanded_binding_pooled(
    binding: &Binding,
    target: Option<(&str, NodeRecord)>,
    relationship: Option<(&str, RelRecord)>,
    target_key: Option<&mut Option<std::sync::Arc<str>>>,
    rel_key: Option<&mut Option<std::sync::Arc<str>>>,
    node_slot_pool: Option<&mut crate::binding::GraphSlotPairPool<NodeRecord>>,
) -> Binding {
    let nodes = match (target, node_slot_pool) {
        (Some((name, node)), Some(pool)) => binding
            .nodes
            .with_replaced_shared_pooled(name, target_key, node, pool),
        (Some((name, node)), None) => binding.nodes.with_replaced_shared(name, target_key, node),
        (None, _) => binding.nodes.clone(),
    };
    let relationships = match relationship {
        Some((name, row)) => binding
            .relationships
            .with_replaced_shared(name, rel_key, row),
        None => binding.relationships.clone(),
    };
    Binding {
        values: binding.values.clone(),
        nodes,
        relationships,
    }
}

fn owned_expanded_binding_arc(
    binding: &Binding,
    target: Option<(&str, std::sync::Arc<NodeRecord>)>,
    relationship: Option<(&str, RelRecord)>,
    target_key: Option<&mut Option<std::sync::Arc<str>>>,
    rel_key: Option<&mut Option<std::sync::Arc<str>>>,
    node_slot_pool: Option<&mut crate::binding::GraphSlotPairPool<NodeRecord>>,
) -> Binding {
    let nodes = match (target, node_slot_pool) {
        (Some((name, node)), Some(pool)) => binding
            .nodes
            .with_replaced_shared_arc_pooled(name, target_key, node, pool),
        (Some((name, node)), None) => binding
            .nodes
            .with_replaced_shared_arc(name, target_key, node),
        (None, _) => binding.nodes.clone(),
    };
    let relationships = match relationship {
        Some((name, row)) => binding
            .relationships
            .with_replaced_shared(name, rel_key, row),
        None => binding.relationships.clone(),
    };
    Binding {
        values: binding.values.clone(),
        nodes,
        relationships,
    }
}

fn stream_expanded_node_arc_binding(
    binding: &Binding,
    spec: &AdjacencyExpandSpec<'_>,
    filters: &AdjacencyExpandFilters<'_>,
    target: std::sync::Arc<NodeRecord>,
    hop: usize,
    target_key: &mut Option<std::sync::Arc<str>>,
    consumer: &mut impl ExpandedBindingConsumer,
) -> Result<(ScanControl, bool)> {
    if binding
        .nodes
        .get(spec.target_variable)
        .is_some_and(|node| node.id != target.id)
        || filters
            .target_scan_filter
            .is_some_and(|filter| !node_matches_property_filter(&target, filter))
    {
        return Ok((ScanControl::Continue, false));
    }
    let target_id = target.id;
    let preview = expanded_binding_preview(
        binding,
        Some((spec.target_variable, &target)),
        None,
        [None, None],
        Some(target_id),
        hop,
    );
    consumer
        .push(preview, |node_slot_pool| ExpandedBinding {
            binding: owned_expanded_binding_arc(
                binding,
                Some((spec.target_variable, target)),
                None,
                Some(target_key),
                None,
                node_slot_pool,
            ),
            target_id: Some(target_id),
            hop,
        })
        .map(|control| (control, true))
}

fn stream_expanded_node_binding(
    binding: &Binding,
    spec: &AdjacencyExpandSpec<'_>,
    filters: &AdjacencyExpandFilters<'_>,
    target: NodeRecord,
    hop: usize,
    target_key: &mut Option<std::sync::Arc<str>>,
    consumer: &mut impl ExpandedBindingConsumer,
) -> Result<(ScanControl, bool)> {
    if binding
        .nodes
        .get(spec.target_variable)
        .is_some_and(|node| node.id != target.id)
        || filters
            .target_scan_filter
            .is_some_and(|filter| !node_matches_property_filter(&target, filter))
    {
        return Ok((ScanControl::Continue, false));
    }
    let target_id = target.id;
    let preview = expanded_binding_preview(
        binding,
        Some((spec.target_variable, &target)),
        None,
        [None, None],
        Some(target_id),
        hop,
    );
    consumer
        .push(preview, |node_slot_pool| ExpandedBinding {
            binding: owned_expanded_binding_pooled(
                binding,
                Some((spec.target_variable, target)),
                None,
                Some(target_key),
                None,
                node_slot_pool,
            ),
            target_id: Some(target_id),
            hop,
        })
        .map(|control| (control, true))
}

pub(crate) struct ZeroHopExpandContext<'a> {
    pub(crate) store: &'a dyn GraphExecutionRead,
    pub(crate) target_label_ids: Option<&'a [LabelId]>,
    pub(crate) filters: &'a AdjacencyExpandFilters<'a>,
    pub(crate) memory: AdjacencyReadMemory<'a>,
    pub(crate) task_context: Option<&'a RuntimeTaskContext>,
}

pub(crate) fn stream_zero_hop_expand_binding(
    binding: &Binding,
    spec: &AdjacencyExpandSpec<'_>,
    context: ZeroHopExpandContext<'_>,
    consumer: &mut impl ExpandedBindingConsumer,
) -> Result<ScanControl> {
    runtime_checkpoint(context.task_context)?;
    if spec.min_hops != 0 || has_null_expand_constraint(binding, spec) {
        return stream_unmatched_expand_binding(binding, spec, consumer);
    }
    let source = binding.nodes.get(spec.source_variable).ok_or_else(|| {
        HawDBError::Execution(format!(
            "missing variable '{}' during expand",
            spec.source_variable
        ))
    })?;
    let mut matched = false;
    let mut target_key: Option<std::sync::Arc<str>> = None;
    let control = visit_zero_hop_expand_target(
        context.store,
        source.id,
        context.target_label_ids,
        spec.max_hops,
        context.memory,
        context.task_context,
        &mut |target, hop| {
            let (control, target_matched) = stream_expanded_node_binding(
                binding,
                spec,
                context.filters,
                target,
                hop,
                &mut target_key,
                consumer,
            )?;
            matched |= target_matched;
            Ok(control)
        },
    )?;
    if control == ScanControl::Stop || matched {
        return Ok(control);
    }
    stream_unmatched_expand_binding(binding, spec, consumer)
}

/// OPTIONAL extends only new variables; existing node/relationship bindings
/// remain constraints on the pattern, even when the complete pattern misses.
pub(crate) fn stream_unmatched_expand_binding(
    binding: &Binding,
    spec: &AdjacencyExpandSpec<'_>,
    consumer: &mut impl ExpandedBindingConsumer,
) -> Result<ScanControl> {
    if !spec.optional {
        return Ok(ScanControl::Continue);
    }
    let is_new = |name: &str| {
        !binding.values.contains_key(name)
            && !binding.nodes.contains_key(name)
            && !binding.relationships.contains_key(name)
    };
    let null_variables = [
        is_new(spec.target_variable).then_some(spec.target_variable),
        spec.rel_variable
            .filter(|name| *name != spec.target_variable && is_new(name)),
    ];
    let preview = expanded_binding_preview(binding, None, None, null_variables, None, 0);
    consumer.push(preview, |_| {
        let mut next = binding.clone();
        for name in null_variables.into_iter().flatten() {
            set_null_node_binding(&mut next, name);
        }
        ExpandedBinding {
            binding: next,
            target_id: None,
            hop: 0,
        }
    })
}

fn set_null_node_binding(binding: &mut Binding, variable: &str) {
    binding.nodes.remove(variable);
    binding.relationships.remove(variable);
    binding.values.insert(variable.to_string(), Value::Null);
}

pub fn adjacency_exists(
    store: &dyn GraphExecutionRead,
    source: NodeId,
    target: NodeId,
    rel_type_id: RelTypeId,
    direction: RelationshipDirection,
    task_context: Option<&RuntimeTaskContext>,
) -> Result<bool> {
    adjacency_exists_with_memory(
        store,
        source,
        target,
        rel_type_id,
        direction,
        AdjacencyReadMemory {
            budget_bytes: crate::memory::DEFAULT_BLOCKING_OPERATOR_MEMORY_BYTES,
            account: None,
        },
        task_context,
    )
}

pub(crate) fn adjacency_exists_with_memory(
    store: &dyn GraphExecutionRead,
    source: NodeId,
    target: NodeId,
    rel_type_id: RelTypeId,
    direction: RelationshipDirection,
    memory: AdjacencyReadMemory<'_>,
    task_context: Option<&RuntimeTaskContext>,
) -> Result<bool> {
    runtime_checkpoint(task_context)?;
    let mut found = false;
    let mut visit_direction = |adjacency_direction: AdjacencyDirection| {
        let mut visit = |input: hawdb_storage_contracts::read_view::AdmittedRelationshipRecord| {
            let (relationship, _allocation) = input.into_parts();
            runtime_checkpoint(task_context)?;
            let matches = match adjacency_direction {
                AdjacencyDirection::Outgoing => {
                    relationship.source == source && relationship.target == target
                }
                AdjacencyDirection::Incoming => {
                    relationship.target == source && relationship.source == target
                }
            };
            if matches {
                found = true;
                Ok(ScanControl::Stop)
            } else {
                Ok(ScanControl::Continue)
            }
        };
        store.visit_ordered_adjacent_relationships_with_allocation(
            source,
            Some(rel_type_id),
            adjacency_direction,
            memory,
            &mut hawdb_storage_contracts::read_view::ControlledGraphReadAllocator::new(
                &mut |bytes| memory.admit_node(bytes, 0, task_context).map(Some),
                task_context,
            ),
            &mut visit,
        )
    };
    match direction {
        RelationshipDirection::Outgoing => {
            visit_direction(AdjacencyDirection::Outgoing)?;
        }
        RelationshipDirection::Incoming => {
            visit_direction(AdjacencyDirection::Incoming)?;
        }
        RelationshipDirection::Undirected => {
            if visit_direction(AdjacencyDirection::Outgoing)? == ScanControl::Continue {
                visit_direction(AdjacencyDirection::Incoming)?;
            }
        }
    }
    Ok(found)
}

pub(crate) fn ensure_expanded_binding_fits(bytes: usize, memory_budget_bytes: usize) -> Result<()> {
    if bytes > memory_budget_bytes {
        return Err(HawDBError::Execution(format!(
            "AdjacencyExpandExec result uses {bytes} bytes, exceeding blocking_operator_bytes {memory_budget_bytes}"
        )));
    }
    Ok(())
}

pub fn stream_node_scan_batches(
    spec: NodeScanSpec<'_>,
    context: NodeScanContext<'_>,
    predicate: &mut dyn FnMut(&Binding) -> Result<bool>,
    observer: &dyn ExecutionObserver,
    emit: &mut dyn FnMut(BindingBatch) -> Result<BatchControl>,
) -> Result<BatchControl> {
    owned::stream(spec, context, predicate, observer, emit)
}

pub fn stream_node_projection_scan_batches(
    spec: NodeProjectionScanSpec<'_>,
    context: NodeScanContext<'_>,
    observer: &dyn ExecutionObserver,
    emit: &mut dyn FnMut(BindingBatch) -> Result<BatchControl>,
) -> Result<BatchControl> {
    stream_node_projection_scan_batches_filtered(spec, context, observer, None, emit)
}

pub type BindingPredicate<'a> = &'a mut dyn FnMut(&Binding) -> Result<bool>;

pub fn stream_node_projection_scan_batches_filtered(
    spec: NodeProjectionScanSpec<'_>,
    context: NodeScanContext<'_>,
    observer: &dyn ExecutionObserver,
    mut post_filter: Option<BindingPredicate<'_>>,
    emit: &mut dyn FnMut(BindingBatch) -> Result<BatchControl>,
) -> Result<BatchControl> {
    let source_account = context.source_account();
    let context = NodeScanContext {
        memory_account: &source_account,
        ..context
    };
    let exact_label = exact_scan_label_id(context.catalog, spec.label);
    let exact_label_id = exact_label.flatten();
    let label_ids = label_ids_for_pattern(context.catalog, spec.label);
    let required_properties = spec
        .required_properties
        .iter()
        .cloned()
        .collect::<BTreeSet<_>>();
    let resident_eligible = !context
        .task_context
        .is_some_and(RuntimeTaskContext::has_work_limit)
        && spec.access.is_label_scan()
        && !context.store.is_out_of_core()
        && exact_label.is_some_and(|label_id| {
            context
                .store
                .node_count_for_label(label_id)
                .saturating_mul(std::mem::size_of::<&NodeRecord>())
                <= context.memory_account.budget_bytes().get()
        });
    let property_filter = if resident_eligible && exact_label.is_some() {
        spec.predicate
            .and_then(|predicate| property_filter_from_predicate(predicate).ok())
    } else {
        None
    };
    let simple_items_only = !spec.items.is_empty()
        && spec.items.iter().all(|item| match &item.expression {
            ProjectionExpression::Property { variable, property } => {
                variable == spec.variable && required_properties.contains(property)
            }
            ProjectionExpression::Id { variable } => variable == spec.variable,
            ProjectionExpression::Literal(_) => true,
            _ => false,
        });
    let simple_predicate_eligible = match spec.predicate {
        None => true,
        Some(predicate) => {
            property_filter.is_some()
                && predicate_matches_exact_property_filter(
                    predicate,
                    spec.variable,
                    &required_properties,
                )
        }
    };
    let simple_only = simple_items_only && simple_predicate_eligible;
    let predicate_projected_only = spec.predicate.is_none_or(|predicate| {
        predicate_reads_only_projected_node_fields(predicate, spec.variable, &required_properties)
    });
    let items_projected_only = spec.items.iter().all(|item| {
        expr_reads_only_projected_node_fields(&item.expression, spec.variable, &required_properties)
    });
    let shared_whole_node_eligible = spec.items.is_empty() && post_filter.is_none();
    let shared_projected_items_eligible =
        !spec.items.is_empty() && !simple_only && items_projected_only;
    let mut resident_shared_scan = if resident_eligible
        && predicate_projected_only
        && (shared_whole_node_eligible || shared_projected_items_eligible)
        && let Some(label_id) = exact_label
    {
        context.shared_pruned_scan(label_id, property_filter.as_ref())?
    } else {
        None
    };
    let mut resident_scan = if resident_shared_scan.is_none()
        && resident_eligible
        && let Some(label_id) = exact_label
    {
        Some(context.pruned_scan(label_id, property_filter.as_ref())?)
    } else {
        None
    };
    if resident_scan.is_some()
        && simple_only
        && let Some(scan) = resident_scan.take()
    {
        let simple_filter = SimpleScanFilter {
            required_properties: &required_properties,
            property_filter: if spec.predicate.is_some() {
                property_filter.as_ref()
            } else {
                None
            },
        };
        return stream_simple_node_projection_scan(
            spec,
            context,
            scan,
            simple_filter,
            observer,
            post_filter,
            emit,
        );
    }
    let mut batch = context.output_batch("NodeProjectionScanExec");
    let mut emitted = 0usize;
    let mut visited = 0usize;
    let variable_key: std::sync::Arc<str> = std::sync::Arc::from(spec.variable);
    let prepared_spec_predicate = spec.predicate.map(|predicate| {
        crate::expression::PreparedPredicate::with_memory_account(
            predicate,
            context.catalog,
            Some(context.memory_account),
        )
    });
    if shared_whole_node_eligible && let Some(shared_scan) = resident_shared_scan.take() {
        observer.record_scan_pruning_report(shared_scan.report.clone());
        let mut control = ScanControl::Continue;
        // Share immutable resident NodeRecord handles while evaluating predicates
        // and emitting whole-node rows; strict subsets fall back to
        // `project_node_record_ref` only after passing the predicate so filtered
        // rows allocate nothing and unprojected properties never leak (#2341).
        for node in shared_scan.nodes {
            let record = node.as_record();
            runtime_checkpoint(context.task_context)?;
            let input_bytes =
                projected_node_binding_memory_bytes(spec.variable, record, &required_properties);
            let _input_memory = context.memory_account.reserve(input_bytes)?;
            visited = visited.saturating_add(1);
            let has_unprojected = record
                .properties
                .keys()
                .any(|key| !required_properties.contains(key));
            let binding = node_binding_resident(&variable_key, node);
            if let Some(predicate) = prepared_spec_predicate.as_ref()
                && !predicate.evaluate_with_context(
                    context.catalog,
                    context.store,
                    &binding,
                    observer,
                    AdjacencyReadMemory {
                        budget_bytes: context.memory_account.budget_bytes().get(),
                        account: Some(context.memory_account),
                    },
                    context.task_context,
                )?
            {
                continue;
            }
            let binding = if has_unprojected {
                let record = binding
                    .nodes
                    .get(spec.variable)
                    .expect("resident node slot");
                let projected =
                    hawdb_core::ids::project_node_record_ref(record, &required_properties);
                node_binding_shared(
                    &variable_key,
                    NodeRecord {
                        id: projected.id,
                        labels: projected.labels,
                        properties: projected.properties,
                    },
                )
            } else {
                binding
            };
            if batch.push(binding, emit)? == BatchControl::Stop {
                control = ScanControl::Stop;
                break;
            }
            emitted = emitted.saturating_add(1);
            if batch.is_full() && batch.emit(emit)? == BatchControl::Stop {
                control = ScanControl::Stop;
                break;
            }
            if context.execution_limit.is_reached(emitted) {
                control = ScanControl::Stop;
                break;
            }
        }
        if batch.emit(emit)? == BatchControl::Stop {
            return Ok(BatchControl::Stop);
        }
        return Ok(if control == ScanControl::Stop {
            BatchControl::Stop
        } else {
            BatchControl::Continue
        });
    }
    let small_projection = SmallBorrowedProjection::new(spec.items);
    let small_unique_projection = if small_projection.is_none() {
        SmallBorrowedProjection::new_unique(spec.items)
    } else {
        None
    };
    let prepared = PreparedProjectionExpressions::new(
        spec.items,
        context.memory_account,
        context.task_context,
        observer,
    )?;
    let graph = context.expression_graph(observer);
    let mut visit_binding = |binding: Binding| {
        runtime_checkpoint(context.task_context)?;
        visited = visited.saturating_add(1);
        if exact_label.is_none()
            && binding
                .nodes
                .get(spec.variable)
                .is_some_and(|node| !node_matches_label_pattern(node, label_ids.as_deref()))
        {
            return Ok(ScanControl::Continue);
        }
        if let Some(predicate) = prepared_spec_predicate.as_ref()
            && !predicate.evaluate_with_context(
                context.catalog,
                context.store,
                &binding,
                observer,
                AdjacencyReadMemory {
                    budget_bytes: context.memory_account.budget_bytes().get(),
                    account: Some(context.memory_account),
                },
                context.task_context,
            )?
        {
            return Ok(ScanControl::Continue);
        }
        let control = if let Some(filter) = post_filter.as_deref_mut() {
            if spec.items.is_empty() {
                if !filter(&binding)? {
                    return Ok(ScanControl::Continue);
                }
                if batch.push(binding, emit)? == BatchControl::Stop {
                    FilteredBatchControl::Stop
                } else {
                    FilteredBatchControl::Accepted
                }
            } else if let Some(projection) = &small_projection {
                projection.push_filtered(
                    &mut batch,
                    context.memory_account,
                    |expression| {
                        evaluate_projection_in_graph(
                            expression,
                            context.catalog,
                            &binding,
                            Some(context.memory_account),
                            Some(&graph),
                        )
                    },
                    filter,
                    context.task_context,
                    emit,
                )?
            } else if let Some(projection) = &small_unique_projection {
                projection.push_filtered(
                    &mut batch,
                    context.memory_account,
                    |expression| {
                        prepared.evaluate_in_graph(
                            expression,
                            context.catalog,
                            &binding,
                            Some(context.memory_account),
                            observer,
                            Some(&graph),
                        )
                    },
                    filter,
                    context.task_context,
                    emit,
                )?
            } else {
                push_borrowed_projection_filtered(
                    &mut batch,
                    || {
                        prepare_borrowed_projection(
                            spec.items,
                            context.memory_account,
                            None,
                            |expression| {
                                prepared.evaluate_in_graph(
                                    expression,
                                    context.catalog,
                                    &binding,
                                    Some(context.memory_account),
                                    observer,
                                    Some(&graph),
                                )
                            },
                        )
                    },
                    filter,
                    context.task_context,
                    emit,
                )?
            }
        } else {
            let batch_control = if spec.items.is_empty() {
                batch.push(binding, emit)?
            } else if let Some(projection) = &small_projection {
                projection.push(
                    &mut batch,
                    context.memory_account,
                    |expression| {
                        evaluate_projection_in_graph(
                            expression,
                            context.catalog,
                            &binding,
                            Some(context.memory_account),
                            Some(&graph),
                        )
                    },
                    context.task_context,
                    emit,
                )?
            } else if let Some(projection) = &small_unique_projection {
                projection.push(
                    &mut batch,
                    context.memory_account,
                    |expression| {
                        prepared.evaluate_in_graph(
                            expression,
                            context.catalog,
                            &binding,
                            Some(context.memory_account),
                            observer,
                            Some(&graph),
                        )
                    },
                    context.task_context,
                    emit,
                )?
            } else {
                push_borrowed_projection(
                    &mut batch,
                    || {
                        prepare_borrowed_projection(
                            spec.items,
                            context.memory_account,
                            None,
                            |expression| {
                                prepared.evaluate_in_graph(
                                    expression,
                                    context.catalog,
                                    &binding,
                                    Some(context.memory_account),
                                    observer,
                                    Some(&graph),
                                )
                            },
                        )
                    },
                    context.task_context,
                    emit,
                )?
            };
            if batch_control == BatchControl::Stop {
                FilteredBatchControl::Stop
            } else {
                FilteredBatchControl::Accepted
            }
        };
        match control {
            FilteredBatchControl::Stop => return Ok(ScanControl::Stop),
            FilteredBatchControl::Rejected => return Ok(ScanControl::Continue),
            FilteredBatchControl::Accepted => {}
        }
        emitted = emitted.saturating_add(1);
        if batch.is_full() && batch.emit(emit)? == BatchControl::Stop {
            return Ok(ScanControl::Stop);
        }
        Ok(if context.execution_limit.is_reached(emitted) {
            ScanControl::Stop
        } else {
            ScanControl::Continue
        })
    };
    if let Some(shared_scan) = resident_shared_scan.take() {
        observer.record_scan_pruning_report(shared_scan.report.clone());
        let mut control = ScanControl::Continue;
        // Borrow immutable resident NodeRecord handles directly when both the
        // predicate and all projections are allow-listed to read only projected
        // fields of `spec.variable`, avoiding per-row `project_node_record_ref`
        // clones before filtering/projection (#2341).
        for node in shared_scan.nodes {
            let record = node.as_record();
            let input_bytes =
                projected_node_binding_memory_bytes(spec.variable, record, &required_properties);
            let _input_memory = context.memory_account.reserve(input_bytes)?;
            control = visit_binding(node_binding_resident(&variable_key, node))?;
            if control == ScanControl::Stop {
                break;
            }
        }
        if batch.emit(emit)? == BatchControl::Stop {
            return Ok(BatchControl::Stop);
        }
        return Ok(if control == ScanControl::Stop {
            BatchControl::Stop
        } else {
            BatchControl::Continue
        });
    }
    let mut visit = |node: ProjectedNodeRecord| {
        let node = NodeRecord {
            id: node.id,
            labels: node.labels,
            properties: node.properties,
        };
        visit_binding(node_binding_shared(&variable_key, node))
    };
    if let Some(scan) = resident_scan {
        observer.record_scan_pruning_report(scan.report.clone());
        let mut control = ScanControl::Continue;
        for node in scan.nodes {
            let node = node.as_ref();
            let input_bytes =
                projected_node_binding_memory_bytes(spec.variable, node, &required_properties);
            let _input_memory = context.memory_account.reserve(input_bytes)?;
            // Reuse `project_node_record_ref` to insert directly into the map
            // and avoid `BTreeMap::from_iter`'s staging `Vec<(String, Value)>`
            // allocation per resident row (#2341).
            control = visit(hawdb_core::ids::project_node_record_ref(
                node,
                &required_properties,
            ))?;
            if control == ScanControl::Stop {
                break;
            }
        }
        if batch.emit(emit)? == BatchControl::Stop {
            return Ok(BatchControl::Stop);
        }
        return Ok(if control == ScanControl::Stop {
            BatchControl::Stop
        } else {
            BatchControl::Continue
        });
    }
    let mut admit = |bytes: usize| -> Result<
        Box<dyn hawdb_storage_contracts::read_view::GraphReadAllocation>,
    > {
        runtime_checkpoint(context.task_context)?;
        if bytes == 0 {
            return crate::store::admit_graph_read(context.memory_account, context.task_context, 0);
        }
        let owned_bytes = bytes
            .saturating_add(std::mem::size_of::<crate::binding::Binding>())
            .saturating_add(spec.variable.len())
            .saturating_add(crate::binding::graph_slot_memory_bytes(1));
        crate::store::admit_graph_read(context.memory_account, context.task_context, owned_bytes)
    };
    let control = match (exact_label_id, spec.access) {
        (_, NodeProjectionAccess::IdSeek) => {
            let value = spec
                .predicate
                .and_then(|predicate| predicate.required_identity_equality(spec.variable))
                .ok_or_else(|| {
                    HawDBError::Execution("missing identity equality for node seek".into())
                })?;
            if let Value::Int(id) = value
                && let Some(node) = projected_node_scoped(
                    context.store,
                    NodeId(*id as u64),
                    label_ids.as_deref(),
                    &required_properties,
                    &mut |bytes| {
                        runtime_checkpoint(context.task_context)?;
                        let owned_bytes = if bytes == 0 {
                            0
                        } else {
                            bytes
                                .saturating_add(std::mem::size_of::<crate::binding::Binding>())
                                .saturating_add(spec.variable.len())
                                .saturating_add(crate::binding::graph_slot_memory_bytes(1))
                        };
                        crate::store::admit_graph_read_lease(
                            context.memory_account,
                            context.task_context,
                            owned_bytes,
                        )
                        .map(Some)
                    },
                    context.task_context,
                )?
            {
                visit(ProjectedNodeRecord {
                    id: node.id,
                    labels: node.labels,
                    properties: node.properties,
                })?
            } else {
                ScanControl::Continue
            }
        }
        (_, NodeProjectionAccess::LabelScan) => context.store.visit_projected_nodes_admitted(
            exact_label_id,
            &required_properties,
            &mut hawdb_storage_contracts::read_view::GraphReadAllocator::new(
                &mut admit,
                context.task_context,
            ),
            &mut visit,
        )?,
        (Some(label_id), NodeProjectionAccess::PropertyUnion { branches }) => {
            let key_account = context.retained_account("NodeProjectionScanExec union keys");
            let mut allocate_keys =
                |bytes| crate::store::admit_graph_read(&key_account, context.task_context, bytes);
            let key_admission =
                hawdb_storage_contracts::read_view::GraphReadAdmission::new(&mut allocate_keys);
            let mut seen = hawdb_storage_contracts::read_view::AdmittedKeySet::new(&key_admission)?;
            let mut control = ScanControl::Continue;
            for branch in branches {
                control = context.visit_projected_property(
                    label_id,
                    &branch.property,
                    &branch.values,
                    &required_properties,
                    &mut hawdb_storage_contracts::read_view::GraphReadAllocator::new(
                        &mut admit,
                        context.task_context,
                    ),
                    &mut |node| {
                        if !seen.try_insert(node.id)? {
                            return Ok(ScanControl::Continue);
                        }
                        visit(node)
                    },
                )?;
                if control == ScanControl::Stop {
                    break;
                }
            }
            control
        }
        (Some(label_id), NodeProjectionAccess::PropertyValues { property, values }) => context
            .visit_projected_property(
                label_id,
                property,
                values,
                &required_properties,
                &mut hawdb_storage_contracts::read_view::GraphReadAllocator::new(
                    &mut admit,
                    context.task_context,
                ),
                &mut visit,
            )?,
        (Some(label_id), access) => context.store.visit_projected_nodes_by_access_admitted(
            label_id,
            access,
            &required_properties,
            &mut hawdb_storage_contracts::read_view::GraphReadAllocator::new(
                &mut admit,
                context.task_context,
            ),
            &mut visit,
        )?,
        (None, _) => ScanControl::Continue,
    };
    let candidate_count = context.store.node_count_for_label(exact_label_id);
    let pruned = !spec.access.is_label_scan();
    observer.record_scan_pruning_report(ScanPruningReport {
        target_kind: ScanPruningTargetKind::Node,
        label_id: exact_label_id,
        rel_type_id: None,
        strategy: node_projection_access_strategy(spec.access),
        pruned,
        exact_empty: visited == 0,
        candidate_count_before_pruning: candidate_count,
        pruned_candidate_count: candidate_count.saturating_sub(visited),
        candidate_count_before_filter: visited,
        output_count: emitted,
        filtered_out_count: visited.saturating_sub(emitted),
    });
    if batch.emit(emit)? == BatchControl::Stop {
        return Ok(BatchControl::Stop);
    }
    Ok(if control == ScanControl::Stop {
        BatchControl::Stop
    } else {
        BatchControl::Continue
    })
}

fn simple_node_projection_value<'a>(
    node: &'a NodeRecord,
    expression: &'a ProjectionExpression,
) -> ProjectedValue<'a> {
    match expression {
        ProjectionExpression::Property { property, .. } => node
            .properties
            .get(property)
            .map(ProjectedValue::borrowed)
            .unwrap_or_else(|| ProjectedValue::scalar(Value::Null)),
        ProjectionExpression::Id { .. } => ProjectedValue::scalar(Value::Int(node.id.0 as i64)),
        ProjectionExpression::Literal(value) => ProjectedValue::borrowed(value),
        _ => unreachable!("simple projection eligibility checks expressions"),
    }
}

struct SimpleScanFilter<'a> {
    required_properties: &'a BTreeSet<String>,
    property_filter: Option<&'a PropertyFilter>,
}

/// Returns `true` only when `property_filter_from_predicate(predicate)` has
/// exact three-valued Kleene parity with `evaluate_predicate_truth` over a
/// resident `&NodeRecord` reading exclusively `id` or properties in
/// `required_properties` from `scan_variable` (#2341).
fn predicate_matches_exact_property_filter(
    predicate: &Predicate,
    scan_variable: &str,
    required_properties: &BTreeSet<String>,
) -> bool {
    const MAX_INLINE_IN_VALUES: usize = 16;
    match predicate {
        Predicate::And(predicates) | Predicate::Or(predicates) => predicates.iter().all(|pred| {
            predicate_matches_exact_property_filter(pred, scan_variable, required_properties)
        }),
        Predicate::Not(predicate) => {
            predicate_matches_exact_property_filter(predicate, scan_variable, required_properties)
        }
        Predicate::IdEq { variable, value }
        | Predicate::IdNotEq { variable, value }
        | Predicate::IdCompare {
            variable, value, ..
        } => variable == scan_variable && !matches!(value, Value::Null),
        Predicate::IdIn { variable, values } => {
            variable == scan_variable && values.len() <= MAX_INLINE_IN_VALUES
        }
        Predicate::PropertyEq {
            variable, property, ..
        }
        | Predicate::PropertyNotEq {
            variable, property, ..
        }
        | Predicate::PropertyCompare {
            variable, property, ..
        } => variable == scan_variable && required_properties.contains(property),
        Predicate::PropertyListContains {
            variable,
            property,
            value,
        } => {
            variable == scan_variable
                && required_properties.contains(property)
                && !matches!(value, Value::Null)
        }
        Predicate::PropertyContains {
            variable, property, ..
        }
        | Predicate::PropertyStartsWith {
            variable, property, ..
        }
        | Predicate::PropertyEndsWith {
            variable, property, ..
        }
        | Predicate::PropertyRegexMatch {
            variable, property, ..
        }
        | Predicate::PropertyIsNull { variable, property }
        | Predicate::PropertyIsNotNull { variable, property } => {
            variable == scan_variable && required_properties.contains(property)
        }
        Predicate::PropertyIn {
            variable,
            property,
            values,
        } => {
            variable == scan_variable
                && required_properties.contains(property)
                && values.len() <= MAX_INLINE_IN_VALUES
        }
        // `PropertyEq`, `PropertyNotEq`, and `PropertyCompare` match
        // `PreparedPredicate` under Kleene logic even for `Value::Null`
        // literals (`storage-contracts`'s `leaf_truth` and `range_bounds_truth`
        // return `None` before matching). Keep `!matches!(value, Value::Null)`
        // on `Id*` and `PropertyListContains` until verified separately.
        // Exclude `Expression*` (e.g. `ExpressionRegexMatch` errors on non-strings),
        // `PropertyListContainsLower` (uses executor `contains_lowercase_needle`),
        // `ConstantBool`, and relationship existence predicates.
        Predicate::ConstantBool(_)
        | Predicate::PropertyListContainsLower { .. }
        | Predicate::ExpressionEq { .. }
        | Predicate::ExpressionNotEq { .. }
        | Predicate::ExpressionCompare { .. }
        | Predicate::ExpressionContains { .. }
        | Predicate::ExpressionRegexMatch { .. }
        | Predicate::ExpressionIn { .. }
        | Predicate::RelationshipExists { .. }
        | Predicate::BoundRelationshipExists { .. } => false,
    }
}

fn stream_simple_node_projection_scan(
    spec: NodeProjectionScanSpec<'_>,
    context: NodeScanContext<'_>,
    scan: crate::store::PrunedNodeScan<'_>,
    simple_filter: SimpleScanFilter<'_>,
    observer: &dyn ExecutionObserver,
    mut post_filter: Option<BindingPredicate<'_>>,
    emit: &mut dyn FnMut(BindingBatch) -> Result<BatchControl>,
) -> Result<BatchControl> {
    observer.record_scan_pruning_report(scan.report);
    runtime_checkpoint(context.task_context)?;
    if context.execution_limit.is_reached(0) {
        return Ok(BatchControl::Stop);
    }
    let mut batch = context.output_batch("NodeProjectionScanExec");
    let mut emitted = 0usize;
    let small_projection = SmallBorrowedProjection::new(spec.items);
    for input in scan.nodes {
        runtime_checkpoint(context.task_context)?;
        // Hydrating sources keep their own read boundary. Preserve the old
        // selected-input allowance when the iterator supplies an owned record.
        let _owned_input = if matches!(input, std::borrow::Cow::Owned(_)) {
            Some(
                context
                    .memory_account
                    .reserve(projected_node_binding_memory_bytes(
                        spec.variable,
                        input.as_ref(),
                        simple_filter.required_properties,
                    ))?,
            )
        } else {
            None
        };
        let node = input.as_ref();
        if let Some(filter) = simple_filter.property_filter
            && !crate::predicate::node_matches_property_filter(node, filter)
        {
            continue;
        }
        observer.record_borrowed_node_projection_rows(1);
        let control = if let Some(filter) = post_filter.as_deref_mut() {
            if let Some(projection) = &small_projection {
                projection.push_filtered(
                    &mut batch,
                    context.memory_account,
                    |expression| Ok(simple_node_projection_value(node, expression)),
                    filter,
                    context.task_context,
                    emit,
                )?
            } else {
                push_borrowed_projection_filtered(
                    &mut batch,
                    || {
                        prepare_borrowed_projection(
                            spec.items,
                            context.memory_account,
                            None,
                            |expression| Ok(simple_node_projection_value(node, expression)),
                        )
                    },
                    filter,
                    context.task_context,
                    emit,
                )?
            }
        } else {
            let batch_control = if let Some(projection) = &small_projection {
                projection.push(
                    &mut batch,
                    context.memory_account,
                    |expression| Ok(simple_node_projection_value(node, expression)),
                    context.task_context,
                    emit,
                )?
            } else {
                push_borrowed_projection(
                    &mut batch,
                    || {
                        prepare_borrowed_projection(
                            spec.items,
                            context.memory_account,
                            None,
                            |expression| Ok(simple_node_projection_value(node, expression)),
                        )
                    },
                    context.task_context,
                    emit,
                )?
            };
            if batch_control == BatchControl::Stop {
                FilteredBatchControl::Stop
            } else {
                FilteredBatchControl::Accepted
            }
        };
        match control {
            FilteredBatchControl::Stop => return Ok(BatchControl::Stop),
            FilteredBatchControl::Rejected => continue,
            FilteredBatchControl::Accepted => {}
        }
        emitted = emitted.saturating_add(1);
        if batch.is_full() && batch.emit(emit)? == BatchControl::Stop {
            return Ok(BatchControl::Stop);
        }
        if context.execution_limit.is_reached(emitted) {
            batch.emit(emit)?;
            return Ok(BatchControl::Stop);
        }
    }
    batch.emit(emit)
}

fn node_projection_access_strategy(access: &NodeProjectionAccess) -> ScanPruningStrategy {
    match access {
        NodeProjectionAccess::LabelScan => ScanPruningStrategy::FullLabelScan,
        NodeProjectionAccess::IdSeek => ScanPruningStrategy::IdEq,
        NodeProjectionAccess::PropertyValues { property, values } if values.len() == 1 => {
            ScanPruningStrategy::PropertyEq {
                property: property.clone(),
            }
        }
        NodeProjectionAccess::PropertyValues { property, .. } => ScanPruningStrategy::PropertyIn {
            property: property.clone(),
        },
        NodeProjectionAccess::PropertyUnion { .. } => ScanPruningStrategy::OrUnion,
        NodeProjectionAccess::CompositeEquality { predicates } => {
            ScanPruningStrategy::CompositePropertyEq {
                properties: predicates
                    .iter()
                    .map(|(property, _)| property.clone())
                    .collect(),
            }
        }
        NodeProjectionAccess::CompositeRange { seek } => {
            ScanPruningStrategy::CompositePropertyRange {
                properties: seek.index_properties.clone(),
            }
        }
        NodeProjectionAccess::CompositeOrdered { seek } => {
            ScanPruningStrategy::CompositePropertyOrdered {
                properties: seek.index_properties.clone(),
                descending: seek.descending,
                continuation: seek.after.is_some(),
            }
        }
        NodeProjectionAccess::PropertyRange { property, .. } => {
            ScanPruningStrategy::PropertyRange {
                property: property.clone(),
            }
        }
        NodeProjectionAccess::FullText { property, .. } => ScanPruningStrategy::FullText {
            property: property.clone(),
        },
    }
}

pub fn execute_node_scan(
    spec: NodeScanSpec<'_>,
    context: NodeScanContext<'_>,
    predicate: &mut dyn FnMut(&Binding) -> Result<bool>,
    observer: &dyn ExecutionObserver,
) -> Result<Vec<Binding>> {
    owned::materialize(spec, context, predicate, observer)
}

/// Budgeted full-node index operators share the ordinary scan batch owner.
pub fn stream_node_access_batches(
    variable: &str,
    label: &str,
    access: &NodeProjectionAccess,
    context: NodeScanContext<'_>,
    emit: &mut dyn FnMut(BindingBatch) -> Result<BatchControl>,
) -> Result<BatchControl> {
    stream_node_access_batches_filtered(variable, label, access, context, &mut |_| Ok(true), emit)
}

pub fn stream_node_access_batches_filtered(
    variable: &str,
    label: &str,
    access: &NodeProjectionAccess,
    context: NodeScanContext<'_>,
    predicate: &mut dyn FnMut(&Binding) -> Result<bool>,
    emit: &mut dyn FnMut(BindingBatch) -> Result<BatchControl>,
) -> Result<BatchControl> {
    let Some(label_id) = context.catalog.label_id(label) else {
        return Ok(BatchControl::Continue);
    };
    owned::stream_visited(
        NodeScanSpec {
            variable,
            label,
            property_filter: None,
        },
        context,
        predicate,
        emit,
        |admit, consumer| {
            context
                .store
                .visit_nodes_by_access_with_allocation(label_id, access, admit, consumer)
        },
    )
}

pub struct IndexNodeSeekSpec<'a> {
    pub variable: &'a str,
    pub label: &'a str,
    pub property: &'a str,
    pub values: &'a [Value],
}

pub fn stream_index_node_seek_batches(
    variable: &str,
    label: &str,
    property: &str,
    values: &[Value],
    context: NodeScanContext<'_>,
    observer: &dyn ExecutionObserver,
    emit: &mut dyn FnMut(BindingBatch) -> Result<BatchControl>,
) -> Result<BatchControl> {
    stream_index_node_seek_batches_filtered(
        IndexNodeSeekSpec {
            variable,
            label,
            property,
            values,
        },
        context,
        observer,
        &mut |_| Ok(true),
        emit,
    )
}

pub fn stream_index_node_seek_batches_filtered(
    spec: IndexNodeSeekSpec<'_>,
    context: NodeScanContext<'_>,
    observer: &dyn ExecutionObserver,
    predicate: &mut dyn FnMut(&Binding) -> Result<bool>,
    emit: &mut dyn FnMut(BindingBatch) -> Result<BatchControl>,
) -> Result<BatchControl> {
    let IndexNodeSeekSpec {
        variable,
        label,
        property,
        values,
    } = spec;
    let Some(label_id) = context.catalog.label_id(label) else {
        return Ok(BatchControl::Continue);
    };
    let mut matched = 0usize;
    let mut accepted = 0usize;
    let _access_copy = owned::admit_access_copy(
        context.memory_account,
        context.task_context,
        std::iter::once(property),
        values.iter(),
    )?;
    let access = NodeProjectionAccess::PropertyValues {
        property: property.to_owned(),
        values: values.to_vec(),
    };
    let control = owned::stream_visited(
        NodeScanSpec {
            variable,
            label,
            property_filter: None,
        },
        context,
        &mut |binding| {
            matched = matched.saturating_add(1);
            let keep = predicate(binding)?;
            if keep {
                accepted = accepted.saturating_add(1);
            }
            Ok(keep)
        },
        emit,
        |admit, consumer| {
            context
                .store
                .visit_nodes_by_access_with_allocation(label_id, &access, admit, consumer)
        },
    )?;
    let candidate_count_before_pruning = context.store.node_count_for_label(Some(label_id));
    let output_count = accepted.min(context.execution_limit.output_rows.unwrap_or(usize::MAX));
    observer.record_scan_pruning_report(ScanPruningReport {
        target_kind: ScanPruningTargetKind::Node,
        label_id: Some(label_id),
        rel_type_id: None,
        strategy: if values.len() == 1 {
            ScanPruningStrategy::PropertyEq {
                property: property.to_string(),
            }
        } else {
            ScanPruningStrategy::PropertyIn {
                property: property.to_string(),
            }
        },
        pruned: true,
        exact_empty: matched == 0,
        candidate_count_before_pruning,
        pruned_candidate_count: candidate_count_before_pruning.saturating_sub(matched),
        candidate_count_before_filter: matched,
        output_count,
        filtered_out_count: matched.saturating_sub(accepted),
    });
    Ok(control)
}

pub fn stream_index_node_union_seek_batches(
    variable: &str,
    label: &str,
    branches: &[ExactPropertySeekBranch],
    context: NodeScanContext<'_>,
    observer: &dyn ExecutionObserver,
    emit: &mut dyn FnMut(BindingBatch) -> Result<BatchControl>,
) -> Result<BatchControl> {
    stream_index_node_union_seek_batches_filtered(
        variable,
        label,
        branches,
        context,
        observer,
        &mut |_| Ok(true),
        emit,
    )
}

pub fn stream_index_node_union_seek_batches_filtered(
    variable: &str,
    label: &str,
    branches: &[ExactPropertySeekBranch],
    context: NodeScanContext<'_>,
    observer: &dyn ExecutionObserver,
    predicate: &mut dyn FnMut(&Binding) -> Result<bool>,
    emit: &mut dyn FnMut(BindingBatch) -> Result<BatchControl>,
) -> Result<BatchControl> {
    let Some(label_id) = context.catalog.label_id(label) else {
        return Ok(BatchControl::Continue);
    };
    // The outer union and cold storage reader can retain keys concurrently.
    // Attach once so public contexts also share one operator allowance.
    let source_account = context.source_account();
    let context = NodeScanContext {
        memory_account: &source_account,
        ..context
    };
    let key_account = context.retained_account("IndexNodeUnionSeekExec union keys");
    let mut allocate_keys =
        |bytes| crate::store::admit_graph_read(&key_account, context.task_context, bytes);
    let key_admission =
        hawdb_storage_contracts::read_view::GraphReadAdmission::new(&mut allocate_keys);
    let mut seen = hawdb_storage_contracts::read_view::AdmittedKeySet::new(&key_admission)?;
    let mut emitted = 0usize;
    let control = owned::stream_visited(
        NodeScanSpec {
            variable,
            label,
            property_filter: None,
        },
        context,
        &mut |binding| {
            let id = binding.nodes[variable].id;
            if !seen.try_insert(id)? {
                return Ok(false);
            }
            if !predicate(binding)? {
                return Ok(false);
            }
            emitted = emitted.saturating_add(1);
            Ok(true)
        },
        emit,
        |admit, consumer| {
            for branch in branches {
                let _access_copy = owned::admit_access_copy(
                    context.memory_account,
                    context.task_context,
                    std::iter::once(branch.property.as_str()),
                    branch.values.iter(),
                )?;
                let access = NodeProjectionAccess::PropertyValues {
                    property: branch.property.clone(),
                    values: branch.values.clone(),
                };
                let control = context
                    .store
                    .visit_nodes_by_access_with_allocation(label_id, &access, admit, consumer)?;
                if control == ScanControl::Stop {
                    return Ok(control);
                }
            }
            Ok(ScanControl::Continue)
        },
    )?;
    let candidate_count_before_pruning = context.store.node_count_for_label(Some(label_id));
    observer.record_scan_pruning_report(ScanPruningReport {
        target_kind: ScanPruningTargetKind::Node,
        label_id: Some(label_id),
        rel_type_id: None,
        strategy: ScanPruningStrategy::OrUnion,
        pruned: true,
        exact_empty: seen.is_empty(),
        candidate_count_before_pruning,
        pruned_candidate_count: candidate_count_before_pruning.saturating_sub(seen.len()),
        candidate_count_before_filter: seen.len(),
        output_count: emitted,
        filtered_out_count: seen.len().saturating_sub(emitted),
    });
    Ok(control)
}

#[derive(Clone, Copy)]
pub struct NodeColumnLookupSpec<'a> {
    pub variable: &'a str,
    pub label: &'a str,
    pub property: &'a str,
    pub column: &'a str,
    pub optional: bool,
    pub node_visibility_predicate: Option<&'a Predicate>,
}

pub(crate) struct OwnedLookupBindings {
    pub bindings: Vec<Binding>,
    pub allocations: hawdb_storage_contracts::read_view::AdmittedVec<
        Box<dyn hawdb_storage_contracts::read_view::GraphReadAllocation>,
    >,
}

pub fn execute_node_column_lookup(
    spec: NodeColumnLookupSpec<'_>,
    input: Vec<Binding>,
    context: NodeScanContext<'_>,
    observer: &dyn ExecutionObserver,
) -> Result<Vec<Binding>> {
    execute_node_column_lookup_owned(spec, input, context, observer).map(|output| output.bindings)
}

pub(crate) fn execute_node_column_lookup_owned(
    spec: NodeColumnLookupSpec<'_>,
    input: Vec<Binding>,
    context: NodeScanContext<'_>,
    observer: &dyn ExecutionObserver,
) -> Result<OwnedLookupBindings> {
    execute_node_column_lookup_owned_projected(spec, None, input, context, observer)
}

pub(crate) fn execute_node_column_lookup_owned_projected(
    spec: NodeColumnLookupSpec<'_>,
    required_properties: Option<&BTreeSet<String>>,
    input: Vec<Binding>,
    context: NodeScanContext<'_>,
    observer: &dyn ExecutionObserver,
) -> Result<OwnedLookupBindings> {
    let exact_label = exact_scan_label_id(context.catalog, spec.label).flatten();
    let source_account = context.source_account();
    let context = NodeScanContext {
        memory_account: &source_account,
        ..context
    };
    let label_ids = label_ids_for_pattern(context.catalog, spec.label);
    let key_account = context.retained_account("NodeColumnLookupExec keys");
    let mut allocate_keys =
        |bytes| crate::store::admit_graph_read(&key_account, context.task_context, bytes);
    let admission = hawdb_storage_contracts::read_view::GraphReadAdmission::new(&mut allocate_keys);
    // A row limit keeps the per-row path, which stops reading at the limit;
    // the batched access reads every match of the batch first (#1545).
    if let Some(label_id) = exact_label
        && context.execution_limit.output_rows.is_none()
    {
        return execute_batched_node_column_lookup(
            spec,
            required_properties,
            input,
            context,
            observer,
            BatchedLookup {
                label_id,
                label_ids: label_ids.as_deref(),
                admission: &admission,
            },
        );
    }
    let lookup_value_count = {
        let mut values = hawdb_storage_contracts::read_view::AdmittedKeySet::new(&admission)?;
        for binding in &input {
            let value = binding.values.get(spec.column).ok_or_else(|| {
                HawDBError::Execution(format!(
                    "missing column '{}' during node column lookup",
                    spec.column
                ))
            })?;
            if value != &Value::Null {
                values.try_insert(value)?;
            }
        }
        values.len()
    };
    let mut unique_ids = hawdb_storage_contracts::read_view::AdmittedKeySet::new(&admission)?;
    let mut output = Vec::new();
    let mut allocations = owned::allocation_vector(context)?;
    let mut tracker = OperatorMemoryTracker::new(context.memory_account.budget_bytes());
    let mut target_key: Option<std::sync::Arc<str>> = None;
    let mut node_slot_pool = crate::binding::GraphSlotPairPool::<NodeRecord>::new();
    let mut property_access = NodeProjectionAccess::PropertyValues {
        property: String::new(),
        values: Vec::new(),
    };
    let mut property_access_initialized = false;
    for binding in input {
        let expected = binding
            .values
            .get(spec.column)
            .expect("lookup column was validated");
        let mut matched = false;
        let mut admit = |bytes: usize| {
            crate::store::admit_graph_read(
                context.memory_account,
                context.task_context,
                bytes
                    .saturating_add(binding_memory_bytes(&binding))
                    .saturating_add(1024 + spec.variable.len()),
            )
            .map(Some)
        };
        let mut accept_node = |node: NodeRecord,
                               allocation: Box<
            dyn hawdb_storage_contracts::read_view::GraphReadAllocation,
        >|
         -> Result<ScanControl> {
            runtime_checkpoint(context.task_context)?;
            if !node_matches_label_pattern(&node, label_ids.as_deref())
                || node.properties.get(spec.property) != Some(expected)
            {
                return Ok(ScanControl::Continue);
            }
            unique_ids.try_insert(node.id)?;
            let next = owned_expanded_binding_pooled(
                &binding,
                Some((spec.variable, node)),
                None,
                Some(&mut target_key),
                None,
                Some(&mut node_slot_pool),
            );
            if let Some(predicate) = spec.node_visibility_predicate
                && !evaluate_predicate_with_context(
                    predicate,
                    context.catalog,
                    context.store,
                    &next,
                    observer,
                    AdjacencyReadMemory {
                        budget_bytes: context.memory_account.budget_bytes().get(),
                        account: Some(context.memory_account),
                    },
                    context.task_context,
                )?
            {
                return Ok(ScanControl::Continue);
            }
            allocations.try_push(allocation)?;
            push_bounded_operator_binding("NodeColumnLookupExec", &mut output, next, &mut tracker)?;
            matched = true;
            Ok(if context.execution_limit.is_reached(output.len()) {
                ScanControl::Stop
            } else {
                ScanControl::Continue
            })
        };
        if expected != &Value::Null {
            match (exact_label, required_properties) {
                (Some(label_id), Some(props)) if context.store.supports_projected_node_scans() => {
                    let _access_copy = owned::admit_access_copy(
                        context.memory_account,
                        context.task_context,
                        std::iter::once(spec.property),
                        std::iter::once(expected),
                    )?;
                    let NodeProjectionAccess::PropertyValues { property, values } =
                        &mut property_access
                    else {
                        unreachable!("reused lookup access is always PropertyValues");
                    };
                    if !property_access_initialized {
                        property.reserve_exact(spec.property.len());
                        property.push_str(spec.property);
                        values.reserve_exact(1);
                        property_access_initialized = true;
                    }
                    values.clear();
                    values.push(expected.clone());
                    let mut admit_proj = |bytes: usize| {
                        crate::store::admit_graph_read(
                            context.memory_account,
                            context.task_context,
                            bytes,
                        )
                    };
                    let mut allocator = hawdb_storage_contracts::read_view::GraphReadAllocator::new(
                        &mut admit_proj,
                        context.task_context,
                    );
                    let mut visit_proj = |projected: ProjectedNodeRecord| {
                        runtime_checkpoint(context.task_context)?;
                        let node = NodeRecord {
                            id: projected.id,
                            labels: projected.labels,
                            properties: projected.properties,
                        };
                        if !node_matches_label_pattern(&node, label_ids.as_deref())
                            || node.properties.get(spec.property) != Some(expected)
                        {
                            return Ok(ScanControl::Continue);
                        }
                        let allocation = crate::store::admit_graph_read(
                            context.memory_account,
                            context.task_context,
                            hawdb_core::ids::node_allocation_bytes(&node)
                                .saturating_add(binding_memory_bytes(&binding))
                                .saturating_add(1024 + spec.variable.len()),
                        )?;
                        accept_node(node, allocation)
                    };
                    let visit_result = context.store.visit_projected_nodes_by_access_admitted(
                        label_id,
                        &property_access,
                        props,
                        &mut allocator,
                        &mut visit_proj,
                    );
                    if let NodeProjectionAccess::PropertyValues { values, .. } =
                        &mut property_access
                    {
                        values.clear();
                    }
                    visit_result?;
                }
                (Some(label_id), _) => {
                    let _access_copy = owned::admit_access_copy(
                        context.memory_account,
                        context.task_context,
                        std::iter::once(spec.property),
                        std::iter::once(expected),
                    )?;
                    let NodeProjectionAccess::PropertyValues { property, values } =
                        &mut property_access
                    else {
                        unreachable!("reused lookup access is always PropertyValues");
                    };
                    if !property_access_initialized {
                        property.reserve_exact(spec.property.len());
                        property.push_str(spec.property);
                        values.reserve_exact(1);
                        property_access_initialized = true;
                    }
                    values.clear();
                    values.push(expected.clone());
                    let mut visit =
                        |input: hawdb_storage_contracts::read_view::AdmittedNodeRecord| {
                            let (node, allocation) = input.into_parts();
                            accept_node(node, allocation)
                        };
                    let visit_result = context.store.visit_nodes_by_access_with_allocation(
                        label_id,
                        &property_access,
                        &mut hawdb_storage_contracts::read_view::ControlledGraphReadAllocator::new(
                            &mut admit,
                            context.task_context,
                        ),
                        &mut visit,
                    );
                    if let NodeProjectionAccess::PropertyValues { values, .. } =
                        &mut property_access
                    {
                        values.clear();
                    }
                    visit_result?;
                }
                (None, Some(props)) => {
                    let mut visit_proj =
                        |input: hawdb_storage_contracts::read_view::AdmittedProjectedNode| {
                            let (projected, allocation) = input.into_parts();
                            accept_node(
                                NodeRecord {
                                    id: projected.id,
                                    labels: projected.labels,
                                    properties: projected.properties,
                                },
                                allocation,
                            )
                        };
                    context.store.visit_projected_nodes_with_allocation(
                        None,
                        props,
                        &mut hawdb_storage_contracts::read_view::ControlledGraphReadAllocator::new(
                            &mut admit,
                            context.task_context,
                        ),
                        &mut visit_proj,
                    )?;
                }
                (None, None) => {
                    let mut visit =
                        |input: hawdb_storage_contracts::read_view::AdmittedNodeRecord| {
                            let (node, allocation) = input.into_parts();
                            accept_node(node, allocation)
                        };
                    context.store.visit_nodes_with_allocation(
                        None,
                        &mut hawdb_storage_contracts::read_view::ControlledGraphReadAllocator::new(
                            &mut admit,
                            context.task_context,
                        ),
                        &mut visit,
                    )?;
                }
            }
        }
        if spec.optional && !matched && !context.execution_limit.is_reached(output.len()) {
            let allocation = crate::store::admit_graph_read(
                context.memory_account,
                context.task_context,
                binding_memory_bytes(&binding).saturating_add(1024 + spec.variable.len()),
            )?;
            let mut next = binding;
            set_null_node_binding(&mut next, spec.variable);
            allocations.try_push(allocation)?;
            push_bounded_operator_binding("NodeColumnLookupExec", &mut output, next, &mut tracker)?;
        }
        if context.execution_limit.is_reached(output.len()) {
            break;
        }
    }
    if let Some(label_id) = exact_label {
        record_node_column_lookup_report(
            label_id,
            spec.property,
            lookup_value_count,
            unique_ids.len(),
            output.len(),
            context.store,
            observer,
        );
    }
    Ok(OwnedLookupBindings {
        bindings: output,
        allocations,
    })
}

struct BatchedLookup<'a, 'b> {
    label_id: LabelId,
    label_ids: Option<&'a [LabelId]>,
    admission: &'a hawdb_storage_contracts::read_view::GraphReadAdmission<'b>,
}

/// A matched record and its scan admission, kept until the join completes.
struct LookupMatch {
    node: std::sync::Arc<NodeRecord>,
    _allocation: Option<Box<dyn hawdb_storage_contracts::read_view::GraphReadAllocation>>,
    sequence: usize,
}

/// One label access for every distinct lookup value of an input batch, then an
/// in-memory join.
///
/// The per-row path issues one `PropertyValues` access for each input row,
/// which is a label scan per row when the property has no index (#1544). Here
/// each input batch costs one access. The matched records stay admitted by the
/// scan until the join completes, and every output row is admitted separately,
/// as on the per-row path, so a batch holds its matches as well as its output.
/// Output keeps input order, and the scan order of the matches for each value.
fn execute_batched_node_column_lookup(
    spec: NodeColumnLookupSpec<'_>,
    required_properties: Option<&BTreeSet<String>>,
    input: Vec<Binding>,
    context: NodeScanContext<'_>,
    observer: &dyn ExecutionObserver,
    lookup: BatchedLookup<'_, '_>,
) -> Result<OwnedLookupBindings> {
    let mut values = hawdb_storage_contracts::read_view::AdmittedKeySet::new(lookup.admission)?;
    for binding in &input {
        let value = binding
            .values
            .get(spec.column)
            .expect("lookup column was validated");
        if value != &Value::Null {
            values.try_insert(value)?;
        }
    }
    let mut matches = hawdb_storage_contracts::read_view::AdmittedVec::new(lookup.admission)?;
    if !values.is_empty() {
        let _access_copy = owned::admit_access_copy(
            context.memory_account,
            context.task_context,
            std::iter::once(spec.property),
            values.iter().copied(),
        )?;
        let access = NodeProjectionAccess::PropertyValues {
            property: spec.property.to_owned(),
            values: values.iter().map(|value| (*value).clone()).collect(),
        };
        if context.store.supports_projected_node_scans()
            && let Some(props) = required_properties
        {
            let mut admit_proj = |bytes: usize| {
                crate::store::admit_graph_read(context.memory_account, context.task_context, bytes)
            };
            let mut allocator = hawdb_storage_contracts::read_view::GraphReadAllocator::new(
                &mut admit_proj,
                context.task_context,
            );
            let mut visit = |projected: ProjectedNodeRecord| {
                runtime_checkpoint(context.task_context)?;
                let node = NodeRecord {
                    id: projected.id,
                    labels: projected.labels,
                    properties: projected.properties,
                };
                let matched = node_matches_label_pattern(&node, lookup.label_ids)
                    && node
                        .properties
                        .get(spec.property)
                        .is_some_and(|value| values.contains(value));
                if matched {
                    let allocation = crate::store::admit_graph_read(
                        context.memory_account,
                        context.task_context,
                        hawdb_core::ids::node_allocation_bytes(&node),
                    )?;
                    let sequence = matches.as_slice().len();
                    matches.try_push(LookupMatch {
                        node: std::sync::Arc::new(node),
                        _allocation: Some(allocation),
                        sequence,
                    })?;
                }
                Ok(ScanControl::Continue)
            };
            context.store.visit_projected_nodes_by_access_admitted(
                lookup.label_id,
                &access,
                props,
                &mut allocator,
                &mut visit,
            )?;
        } else {
            let mut admit = |bytes: usize| {
                crate::store::admit_graph_read(context.memory_account, context.task_context, bytes)
                    .map(Some)
            };
            let mut visit = |record: hawdb_storage_contracts::read_view::AdmittedNodeRecord| {
                runtime_checkpoint(context.task_context)?;
                let (node, allocation) = record.into_parts();
                let matched = node_matches_label_pattern(&node, lookup.label_ids)
                    && node
                        .properties
                        .get(spec.property)
                        .is_some_and(|value| values.contains(value));
                if matched {
                    let sequence = matches.as_slice().len();
                    matches.try_push(LookupMatch {
                        node: std::sync::Arc::new(node),
                        _allocation: Some(allocation),
                        sequence,
                    })?;
                }
                Ok(ScanControl::Continue)
            };
            context.store.visit_nodes_by_access_with_allocation(
                lookup.label_id,
                &access,
                &mut hawdb_storage_contracts::read_view::ControlledGraphReadAllocator::new(
                    &mut admit,
                    context.task_context,
                ),
                &mut visit,
            )?;
        }
    }
    let lookup_value_count = values.len();
    drop(values);
    let key = spec.property;
    fn property<'m>(record: &'m LookupMatch, key: &str) -> &'m Value {
        record
            .node
            .properties
            .get(key)
            .expect("matched records carry the lookup property")
    }
    matches.as_mut_slice().sort_unstable_by(|left, right| {
        property(left, key)
            .cmp(property(right, key))
            .then(left.sequence.cmp(&right.sequence))
    });
    let matched = matches.as_slice();
    let mut unique_ids = hawdb_storage_contracts::read_view::AdmittedKeySet::new(lookup.admission)?;
    for record in matched {
        unique_ids.try_insert(record.node.id)?;
    }
    let mut output = Vec::new();
    let mut allocations = owned::allocation_vector(context)?;
    let mut tracker = OperatorMemoryTracker::new(context.memory_account.budget_bytes());
    let mut target_key: Option<std::sync::Arc<str>> = None;
    let mut node_slot_pool = crate::binding::GraphSlotPairPool::<NodeRecord>::new();
    'rows: for binding in input {
        runtime_checkpoint(context.task_context)?;
        let expected = binding
            .values
            .get(spec.column)
            .expect("lookup column was validated");
        let mut found = false;
        if expected != &Value::Null {
            let start = matched.partition_point(|record| property(record, key) < expected);
            for record in matched[start..]
                .iter()
                .take_while(|record| property(record, key) == expected)
            {
                let node = &record.node;
                let next = owned_expanded_binding_arc(
                    &binding,
                    Some((spec.variable, std::sync::Arc::clone(node))),
                    None,
                    Some(&mut target_key),
                    None,
                    Some(&mut node_slot_pool),
                );
                if let Some(predicate) = spec.node_visibility_predicate
                    && !evaluate_predicate_with_context(
                        predicate,
                        context.catalog,
                        context.store,
                        &next,
                        observer,
                        AdjacencyReadMemory {
                            budget_bytes: context.memory_account.budget_bytes().get(),
                            account: Some(context.memory_account),
                        },
                        context.task_context,
                    )?
                {
                    continue;
                }
                let allocation = crate::store::admit_graph_read(
                    context.memory_account,
                    context.task_context,
                    node_memory_bytes(node)
                        .saturating_add(binding_memory_bytes(&binding))
                        .saturating_add(1024 + spec.variable.len()),
                )?;
                allocations.try_push(allocation)?;
                push_bounded_operator_binding(
                    "NodeColumnLookupExec",
                    &mut output,
                    next,
                    &mut tracker,
                )?;
                found = true;
                if context.execution_limit.is_reached(output.len()) {
                    break 'rows;
                }
            }
        }
        if spec.optional && !found {
            let allocation = crate::store::admit_graph_read(
                context.memory_account,
                context.task_context,
                binding_memory_bytes(&binding).saturating_add(1024 + spec.variable.len()),
            )?;
            let mut next = binding;
            set_null_node_binding(&mut next, spec.variable);
            allocations.try_push(allocation)?;
            push_bounded_operator_binding("NodeColumnLookupExec", &mut output, next, &mut tracker)?;
            if context.execution_limit.is_reached(output.len()) {
                break;
            }
        }
    }
    record_node_column_lookup_report(
        lookup.label_id,
        spec.property,
        lookup_value_count,
        unique_ids.len(),
        output.len(),
        context.store,
        observer,
    );
    Ok(OwnedLookupBindings {
        bindings: output,
        allocations,
    })
}

fn record_node_column_lookup_report(
    label_id: LabelId,
    property: &str,
    lookup_value_count: usize,
    candidate_count_before_filter: usize,
    output_count: usize,
    store: &dyn GraphExecutionRead,
    observer: &dyn ExecutionObserver,
) {
    let candidate_count_before_pruning = store.node_count_for_label(Some(label_id));
    observer.record_scan_pruning_report(ScanPruningReport {
        target_kind: ScanPruningTargetKind::Node,
        label_id: Some(label_id),
        rel_type_id: None,
        strategy: if lookup_value_count == 0 {
            ScanPruningStrategy::Empty
        } else if lookup_value_count == 1 {
            ScanPruningStrategy::PropertyEq {
                property: property.to_string(),
            }
        } else {
            ScanPruningStrategy::PropertyIn {
                property: property.to_string(),
            }
        },
        pruned: true,
        exact_empty: candidate_count_before_filter == 0,
        candidate_count_before_pruning,
        pruned_candidate_count: candidate_count_before_pruning
            .saturating_sub(candidate_count_before_filter),
        candidate_count_before_filter,
        output_count,
        filtered_out_count: 0,
    });
}

pub fn single_node_binding(variable: &str, node: NodeRecord) -> Binding {
    node_binding(variable, node)
}

pub(crate) fn single_node_binding_shared(
    variable: &std::sync::Arc<str>,
    node: NodeRecord,
) -> Binding {
    node_binding_shared(variable, node)
}

/// Legacy placeholder constructor retained for source compatibility.
/// It does not encode NULL identity. Nullable graph bindings use `Value::Null`
/// in `Binding::values` and omit the node/relationship record.
pub fn null_lookup_node() -> NodeRecord {
    NodeRecord {
        id: NodeId(0),
        labels: BTreeSet::new(),
        properties: BTreeMap::new(),
    }
}

fn node_binding(variable: &str, node: NodeRecord) -> Binding {
    Binding {
        values: BTreeMap::new(),
        nodes: GraphSlots::singleton(variable, node),
        relationships: GraphSlots::new(),
    }
}

fn node_binding_shared(variable: &std::sync::Arc<str>, node: NodeRecord) -> Binding {
    Binding {
        values: BTreeMap::new(),
        nodes: GraphSlots::singleton_shared(std::sync::Arc::clone(variable), node),
        relationships: GraphSlots::new(),
    }
}

fn node_binding_resident(
    variable: &std::sync::Arc<str>,
    node: hawdb_core::ids::SharedNodeRecord,
) -> Binding {
    Binding {
        values: BTreeMap::new(),
        nodes: GraphSlots::singleton_resident(std::sync::Arc::clone(variable), node.into_raw_arc()),
        relationships: GraphSlots::new(),
    }
}

/// Returns `true` only when `expression` provably reads exclusively `id`,
/// `labels`, or properties in `required_properties` from `scan_variable`, so
/// evaluating it against an immutable resident `NodeRecord` cannot observe
/// unprojected properties (#2341).
fn expr_reads_only_projected_node_fields(
    expression: &ProjectionExpression,
    scan_variable: &str,
    required_properties: &BTreeSet<String>,
) -> bool {
    match expression {
        ProjectionExpression::Property { variable, property }
        | ProjectionExpression::DatePart {
            variable, property, ..
        }
        | ProjectionExpression::DefaultIfNullOrEq {
            variable, property, ..
        }
        | ProjectionExpression::DefaultIfNull {
            variable, property, ..
        }
        | ProjectionExpression::CasePropertyNotNullOrEq {
            variable, property, ..
        }
        | ProjectionExpression::CasePropertyEqualsRank {
            variable, property, ..
        }
        | ProjectionExpression::CaseLowerPropertyDefault {
            variable, property, ..
        } => variable == scan_variable && required_properties.contains(property),
        ProjectionExpression::CaseCoalesceDifferenceFloorZero { variable, terms } => {
            variable == scan_variable
                && terms
                    .iter()
                    .all(|term| required_properties.contains(&term.property))
        }
        ProjectionExpression::Id { variable } | ProjectionExpression::Label { variable, .. } => {
            variable == scan_variable
        }
        ProjectionExpression::Literal(_) => true,
        ProjectionExpression::Coalesce(expressions)
        | ProjectionExpression::List(expressions)
        | ProjectionExpression::ListFunction {
            arguments: expressions,
            ..
        }
        | ProjectionExpression::StringFunction {
            arguments: expressions,
            ..
        }
        | ProjectionExpression::TemporalFunction {
            arguments: expressions,
            ..
        } => expressions.iter().all(|expr| {
            expr_reads_only_projected_node_fields(expr, scan_variable, required_properties)
        }),
        ProjectionExpression::MapLiteral(entries) => entries.iter().all(|(_, expr)| {
            expr_reads_only_projected_node_fields(expr, scan_variable, required_properties)
        }),
        ProjectionExpression::VectorDistance { left, right, .. }
        | ProjectionExpression::Binary { left, right, .. }
        | ProjectionExpression::ListIndex {
            list: left,
            index: right,
        } => {
            expr_reads_only_projected_node_fields(left, scan_variable, required_properties)
                && expr_reads_only_projected_node_fields(right, scan_variable, required_properties)
        }
        ProjectionExpression::JsonString { expression, .. }
        | ProjectionExpression::JsonValue { expression, .. }
        | ProjectionExpression::Left { expression, .. }
        | ProjectionExpression::Lower(expression)
        | ProjectionExpression::Not(expression)
        | ProjectionExpression::IsNull { expression, .. }
        | ProjectionExpression::Conversion {
            argument: expression,
            ..
        }
        | ProjectionExpression::PropertyAccess { expression, .. }
        | ProjectionExpression::NumericFunction {
            argument: expression,
            ..
        } => expr_reads_only_projected_node_fields(expression, scan_variable, required_properties),
        ProjectionExpression::ListSlice { list, start, end } => {
            expr_reads_only_projected_node_fields(list, scan_variable, required_properties)
                && start.as_deref().is_none_or(|expr| {
                    expr_reads_only_projected_node_fields(expr, scan_variable, required_properties)
                })
                && end.as_deref().is_none_or(|expr| {
                    expr_reads_only_projected_node_fields(expr, scan_variable, required_properties)
                })
        }
        ProjectionExpression::Case {
            operand,
            branches,
            otherwise,
        } => {
            operand.as_deref().is_none_or(|expr| {
                expr_reads_only_projected_node_fields(expr, scan_variable, required_properties)
            }) && branches.iter().all(|(condition, result)| {
                expr_reads_only_projected_node_fields(condition, scan_variable, required_properties)
                    && expr_reads_only_projected_node_fields(
                        result,
                        scan_variable,
                        required_properties,
                    )
            }) && otherwise.as_deref().is_none_or(|expr| {
                expr_reads_only_projected_node_fields(expr, scan_variable, required_properties)
            })
        }
        _ => false,
    }
}

/// Returns `true` only when `predicate` provably reads exclusively `id`,
/// `labels`, or properties in `required_properties` from `scan_variable`
/// (#2341).
fn predicate_reads_only_projected_node_fields(
    predicate: &Predicate,
    scan_variable: &str,
    required_properties: &BTreeSet<String>,
) -> bool {
    match predicate {
        Predicate::And(predicates) | Predicate::Or(predicates) => predicates.iter().all(|pred| {
            predicate_reads_only_projected_node_fields(pred, scan_variable, required_properties)
        }),
        Predicate::Not(predicate) => predicate_reads_only_projected_node_fields(
            predicate,
            scan_variable,
            required_properties,
        ),
        Predicate::ConstantBool(_) => true,
        Predicate::IdEq { variable, .. }
        | Predicate::IdNotEq { variable, .. }
        | Predicate::IdCompare { variable, .. }
        | Predicate::IdIn { variable, .. } => variable == scan_variable,
        Predicate::PropertyEq {
            variable, property, ..
        }
        | Predicate::PropertyNotEq {
            variable, property, ..
        }
        | Predicate::PropertyCompare {
            variable, property, ..
        }
        | Predicate::PropertyListContains {
            variable, property, ..
        }
        | Predicate::PropertyListContainsLower {
            variable, property, ..
        }
        | Predicate::PropertyContains {
            variable, property, ..
        }
        | Predicate::PropertyStartsWith {
            variable, property, ..
        }
        | Predicate::PropertyEndsWith {
            variable, property, ..
        }
        | Predicate::PropertyRegexMatch {
            variable, property, ..
        }
        | Predicate::PropertyIsNull { variable, property }
        | Predicate::PropertyIsNotNull { variable, property }
        | Predicate::PropertyIn {
            variable, property, ..
        } => variable == scan_variable && required_properties.contains(property),
        Predicate::ExpressionEq { expression, value }
        | Predicate::ExpressionNotEq { expression, value }
        | Predicate::ExpressionCompare {
            expression, value, ..
        }
        | Predicate::ExpressionContains { expression, value } => {
            expr_reads_only_projected_node_fields(expression, scan_variable, required_properties)
                && expr_reads_only_projected_node_fields(value, scan_variable, required_properties)
        }
        Predicate::ExpressionRegexMatch { expression, .. }
        | Predicate::ExpressionIn { expression, .. } => {
            expr_reads_only_projected_node_fields(expression, scan_variable, required_properties)
        }
        Predicate::RelationshipExists { .. } | Predicate::BoundRelationshipExists { .. } => false,
    }
}

pub(crate) fn exact_scan_label_id(catalog: &Catalog, label: &str) -> Option<Option<LabelId>> {
    if label.is_empty() {
        return Some(None);
    }
    if label.contains(':') {
        return None;
    }
    catalog.label_id(label).map(Some)
}

pub fn source_scan_pruning_strategy(predicate: &ScanPredicate) -> ScanPruningStrategy {
    match predicate {
        ScanPredicate::False => ScanPruningStrategy::Empty,
        ScanPredicate::Eq { property, .. } => ScanPruningStrategy::PropertyEq {
            property: property.clone(),
        },
        ScanPredicate::In { property, .. } => ScanPruningStrategy::PropertyIn {
            property: property.clone(),
        },
        ScanPredicate::Range { property, .. } => ScanPruningStrategy::PropertyRange {
            property: property.clone(),
        },
        ScanPredicate::IsNull { property } | ScanPredicate::IsMissing { property } => {
            ScanPruningStrategy::PropertyMissingOrNull {
                property: property.clone(),
            }
        }
        ScanPredicate::Exists { property } => ScanPruningStrategy::PropertyExists {
            property: property.clone(),
        },
        ScanPredicate::Or(_) => ScanPruningStrategy::OrUnion,
        ScanPredicate::And(predicates) => predicates
            .iter()
            .map(source_scan_pruning_strategy)
            .find(|strategy| !matches!(strategy, ScanPruningStrategy::FullLabelScan))
            .unwrap_or(ScanPruningStrategy::FullLabelScan),
        ScanPredicate::True => ScanPruningStrategy::FullLabelScan,
    }
}

pub fn source_storage_scan_predicate(
    predicate: &Predicate,
    variable: &str,
) -> Option<ScanPredicate> {
    match predicate {
        Predicate::And(predicates) => {
            let predicates = predicates
                .iter()
                .filter_map(|predicate| source_storage_scan_predicate(predicate, variable))
                .collect::<Vec<_>>();
            match predicates.len() {
                0 => None,
                1 => predicates.into_iter().next(),
                _ => Some(ScanPredicate::And(predicates)),
            }
        }
        Predicate::Or(predicates) => predicates
            .iter()
            .map(|predicate| source_storage_scan_predicate(predicate, variable))
            .collect::<Option<Vec<_>>>()
            .and_then(|predicates| {
                (!predicates.is_empty()).then_some(ScanPredicate::Or(predicates))
            }),
        Predicate::PropertyEq {
            variable: candidate,
            property,
            value,
        } if candidate == variable => Some(ScanPredicate::Eq {
            property: property.clone(),
            value: value.clone(),
        }),
        Predicate::PropertyIn {
            variable: candidate,
            property,
            values,
        } if candidate == variable => Some(ScanPredicate::In {
            property: property.clone(),
            values: values.clone(),
        }),
        Predicate::PropertyCompare {
            variable: candidate,
            property,
            op,
            value,
        } if candidate == variable => {
            let bound = RangeBound {
                value: value.clone(),
                inclusive: matches!(op, ComparisonOp::Gte | ComparisonOp::Lte),
            };
            let (lower, upper) = match op {
                ComparisonOp::Gt | ComparisonOp::Gte => (Some(bound), None),
                ComparisonOp::Lt | ComparisonOp::Lte => (None, Some(bound)),
            };
            Some(ScanPredicate::Range {
                property: property.clone(),
                lower,
                upper,
            })
        }
        Predicate::PropertyIsNull {
            variable: candidate,
            property,
        } if candidate == variable => Some(ScanPredicate::Or(vec![
            ScanPredicate::IsNull {
                property: property.clone(),
            },
            ScanPredicate::IsMissing {
                property: property.clone(),
            },
        ])),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::observer::NoopExecutionObserver;
    use crate::store::{PrunedNodeScan, PrunedRelationshipScan};
    use hawdb_storage_contracts::{adjacency::AdjacencyDirection, RelId, RelRecord};
    use std::cell::Cell;

    struct HighDegreeStore {
        degree: usize,
        relationship_visits: Cell<usize>,
    }

    impl GraphExecutionRead for HighDegreeStore {
        fn is_out_of_core(&self) -> bool {
            false
        }

        fn node_owned(&self, id: NodeId) -> Result<Option<NodeRecord>> {
            Ok(Some(NodeRecord {
                id,
                labels: BTreeSet::new(),
                properties: BTreeMap::new(),
            }))
        }

        fn node_with_allocation(
            &self,
            id: NodeId,
            label_ids: Option<&[LabelId]>,
            admit: &mut hawdb_storage_contracts::read_view::ControlledGraphReadAllocator<'_>,
        ) -> Result<hawdb_storage_contracts::read_view::AdmittedNodeRead> {
            use hawdb_storage_contracts::read_view::{AdmittedNodeRead, AdmittedNodeRecord};
            let node = NodeRecord {
                id,
                labels: BTreeSet::new(),
                properties: BTreeMap::new(),
            };
            if !crate::predicate::node_matches_label_pattern(&node, label_ids) {
                return Ok(AdmittedNodeRead::Missing);
            }
            let Some(allocation) = admit.reserve(hawdb_core::ids::node_allocation_bytes(&node))?
            else {
                return Ok(AdmittedNodeRead::Stopped);
            };
            AdmittedNodeRecord::clone_admitted(&node, allocation).map(AdmittedNodeRead::Node)
        }

        fn scan_nodes_borrowed<'a>(
            &'a self,
            _label_id: Option<LabelId>,
        ) -> Box<dyn Iterator<Item = &'a NodeRecord> + 'a> {
            panic!("borrowed node scans are not used by adjacency expansion tests")
        }

        fn node_count_for_label(&self, _label_id: Option<LabelId>) -> usize {
            self.degree.saturating_add(1)
        }

        fn relationship_count_for_type(&self, _rel_type: Option<RelTypeId>) -> usize {
            self.degree
        }

        fn visit_nodes_owned(
            &self,
            _label_id: Option<LabelId>,
            _consumer: &mut dyn FnMut(NodeRecord) -> Result<ScanControl>,
        ) -> Result<ScanControl> {
            panic!("node scans are not used by adjacency expansion tests")
        }

        fn visit_nodes_by_property_owned(
            &self,
            _label_id: LabelId,
            _property: &str,
            _values: &[Value],
            _consumer: &mut dyn FnMut(NodeRecord) -> Result<ScanControl>,
        ) -> Result<ScanControl> {
            panic!("property scans are not used by adjacency expansion tests")
        }

        fn visit_nodes_by_composite_property_owned(
            &self,
            _label_id: LabelId,
            _predicates: &[(String, Value)],
            _consumer: &mut dyn FnMut(NodeRecord) -> Result<ScanControl>,
        ) -> Result<ScanControl> {
            panic!("composite scans are not used by adjacency expansion tests")
        }

        fn visit_nodes_by_composite_range_owned(
            &self,
            _label_id: LabelId,
            _seek: &hawdb_plan_cypher::CompositeRangeSeek,
            _consumer: &mut dyn FnMut(NodeRecord) -> Result<ScanControl>,
        ) -> Result<ScanControl> {
            panic!("composite range scans are not used by adjacency expansion tests")
        }

        fn visit_nodes_by_property_range_owned(
            &self,
            _label_id: LabelId,
            _property: &str,
            _lower: Option<&(Value, bool)>,
            _upper: Option<&(Value, bool)>,
            _consumer: &mut dyn FnMut(NodeRecord) -> Result<ScanControl>,
        ) -> Result<ScanControl> {
            panic!("property range scans are not used by adjacency expansion tests")
        }

        fn visit_nodes_by_full_text_property_owned(
            &self,
            _label_id: LabelId,
            _property: &str,
            _query: &str,
            _consumer: &mut dyn FnMut(NodeRecord) -> Result<ScanControl>,
        ) -> Result<ScanControl> {
            panic!("full-text scans are not used by adjacency expansion tests")
        }

        fn projected_graph_definition(
            &self,
            _name: &str,
        ) -> Option<hawdb_storage_contracts::projection::ProjectedGraphDefinition> {
            panic!("graph projections are not used by adjacency expansion tests")
        }

        fn visit_source_scan_candidates(
            &self,
            _predicate: &ScanPredicate,
            _limits: crate::store::SourceScanReadLimits,
            _task_context: Option<&RuntimeTaskContext>,
            _consumer: &mut dyn FnMut(crate::store::SourceScanCandidateRow) -> Result<ScanControl>,
        ) -> Result<crate::store::SourceScanCandidateVisit> {
            panic!("source scans are not used by adjacency expansion tests")
        }

        fn visit_projected_nodes_by_access_owned(
            &self,
            _label_id: LabelId,
            _access: &NodeProjectionAccess,
            _required_properties: &BTreeSet<String>,
            _consumer: &mut dyn FnMut(ProjectedNodeRecord) -> Result<ScanControl>,
        ) -> Result<ScanControl> {
            panic!("projected scans are not used by adjacency expansion tests")
        }

        fn visit_adjacent_relationships_owned(
            &self,
            node_id: NodeId,
            rel_type: Option<RelTypeId>,
            direction: AdjacencyDirection,
            consumer: &mut dyn FnMut(RelRecord) -> Result<ScanControl>,
        ) -> Result<ScanControl> {
            assert_eq!(node_id, NodeId(0));
            assert_eq!(rel_type, Some(RelTypeId(0)));
            assert_eq!(direction, AdjacencyDirection::Outgoing);
            for offset in 0..self.degree {
                self.relationship_visits
                    .set(self.relationship_visits.get().saturating_add(1));
                if consumer(RelRecord {
                    id: RelId(offset as u64),
                    source: NodeId(0),
                    target: NodeId(offset as u64 + 1),
                    rel_type: RelTypeId(0),
                    properties: BTreeMap::from([("keep".to_string(), Value::Bool(true))]),
                })? == ScanControl::Stop
                {
                    return Ok(ScanControl::Stop);
                }
            }
            Ok(ScanControl::Continue)
        }

        fn visit_ordered_adjacent_relationships_with_allocation(
            &self,
            node_id: NodeId,
            rel_type: Option<RelTypeId>,
            direction: AdjacencyDirection,
            memory: AdjacencyReadMemory<'_>,
            admit: &mut hawdb_storage_contracts::read_view::ControlledGraphReadAllocator<'_>,
            consumer: &mut dyn FnMut(
                hawdb_storage_contracts::read_view::AdmittedRelationshipRecord,
            ) -> Result<ScanControl>,
        ) -> Result<ScanControl> {
            let _ = memory;
            let Some(_source) = admit.reserve(2048)? else {
                return Ok(ScanControl::Stop);
            };
            self.visit_adjacent_relationships_owned(
                node_id,
                rel_type,
                direction,
                &mut |relationship| {
                    let Some(allocation) = admit.reserve(
                        hawdb_core::ids::relationship_allocation_bytes(&relationship),
                    )?
                    else {
                        return Ok(ScanControl::Stop);
                    };
                    consumer(
                        hawdb_storage_contracts::read_view::AdmittedRelationshipRecord::clone_admitted(
                            &relationship,
                            allocation,
                        )?,
                    )
                },
            )
        }

        fn visit_adjacent_relationships_with_filter_owned(
            &self,
            node_id: NodeId,
            rel_type: Option<RelTypeId>,
            direction: AdjacencyDirection,
            _filter: &PropertyFilter,
            consumer: &mut dyn FnMut(RelRecord) -> Result<ScanControl>,
        ) -> Result<(ScanControl, Option<ScanPruningReport>)> {
            self.visit_adjacent_relationships_owned(node_id, rel_type, direction, consumer)
                .map(|control| (control, None))
        }

        fn visit_relationships_owned(
            &self,
            _rel_type: Option<RelTypeId>,
            _consumer: &mut dyn FnMut(RelRecord) -> Result<ScanControl>,
        ) -> Result<ScanControl> {
            panic!("global relationship scans are not used by adjacency expansion tests")
        }

        fn scan_relationships_with_filter_pruning<'a>(
            &'a self,
            _rel_type: Option<RelTypeId>,
            _filter: Option<&PropertyFilter>,
        ) -> Result<PrunedRelationshipScan<'a>> {
            panic!("relationship scans are not used by adjacency expansion tests")
        }

        fn scan_nodes_with_filter_pruning<'a>(
            &'a self,
            _catalog: &Catalog,
            _label_id: Option<LabelId>,
            _filter: Option<&PropertyFilter>,
        ) -> Result<PrunedNodeScan<'a>> {
            panic!("node scans are not used by adjacency expansion tests")
        }
    }

    fn high_degree_expand_visits(
        rel_variable: Option<&str>,
        rel_properties: BTreeMap<String, Value>,
    ) -> (usize, usize) {
        let store = HighDegreeStore {
            degree: 100_000,
            relationship_visits: Cell::new(0),
        };
        let binding = Binding {
            values: BTreeMap::new(),
            nodes: BTreeMap::from([(
                "source".to_string(),
                NodeRecord {
                    id: NodeId(0),
                    labels: BTreeSet::new(),
                    properties: BTreeMap::new(),
                },
            )])
            .into(),
            relationships: BTreeMap::new().into(),
        };
        let mut emitted = 0usize;
        let control = stream_expand_binding(
            &binding,
            AdjacencyExpandSpec {
                source_variable: "source",
                rel_variable,
                rel_properties: &rel_properties,
                direction: RelationshipDirection::Outgoing,
                target_variable: "target",
                min_hops: 1,
                max_hops: 1,
                optional: false,
            },
            Some(RelTypeId(0)),
            None,
            &AdjacencyExpandFilters::default(),
            &store,
            AdjacencyReadMemory {
                budget_bytes: 1024 * 1024,
                account: None,
            },
            None,
            &NoopExecutionObserver,
            &mut |_| {
                emitted = emitted.saturating_add(1);
                Ok(if emitted == 50 {
                    ScanControl::Stop
                } else {
                    ScanControl::Continue
                })
            },
        )
        .unwrap();
        assert_eq!(control, ScanControl::Stop);
        (emitted, store.relationship_visits.get())
    }

    fn run_ordered_budget_default_guard(filtered: bool) {
        {
            let store = HighDegreeStore {
                degree: 1,
                relationship_visits: Cell::new(0),
            };
            let memory = AdjacencyReadMemory {
                budget_bytes: 8,
                account: None,
            };
            let calls = Cell::new(0);
            let mut consumer = |_| {
                calls.set(calls.get() + 1);
                Ok(ScanControl::Continue)
            };
            let result = if filtered {
                store
                    .visit_ordered_adjacent_relationships_with_filter_owned(
                        NodeId(0),
                        Some(RelTypeId(0)),
                        AdjacencyDirection::Outgoing,
                        &PropertyFilter::And(Vec::new()),
                        memory,
                        &mut consumer,
                    )
                    .map(|(control, _)| control)
            } else {
                store.visit_ordered_adjacent_relationships_owned(
                    NodeId(0),
                    Some(RelTypeId(0)),
                    AdjacencyDirection::Outgoing,
                    memory,
                    &mut consumer,
                )
            };
            assert!(matches!(result, Err(HawDBError::Execution(_))));
            assert_eq!(
                store.relationship_visits.get(),
                0,
                "legacy source touched before admission"
            );
            assert_eq!(calls.get(), 0);
        }
    }

    #[test]
    fn ordered_budget_default_refuses_legacy_unfiltered_owned_reads() {
        run_ordered_budget_default_guard(false);
    }
    #[test]
    fn ordered_budget_default_refuses_legacy_filtered_owned_reads() {
        run_ordered_budget_default_guard(true);
    }

    #[test]
    fn adjacency_exists_stops_after_the_first_matching_target() {
        let store = HighDegreeStore {
            degree: 100_000,
            relationship_visits: Cell::new(0),
        };

        assert!(adjacency_exists(
            &store,
            NodeId(0),
            NodeId(17),
            RelTypeId(0),
            RelationshipDirection::Outgoing,
            None,
        )
        .unwrap());
        assert_eq!(store.relationship_visits.get(), 17);
    }

    #[test]
    fn exact_label_detection_rejects_union_patterns() {
        let mut catalog = Catalog::default();
        let memory = catalog.get_or_create_label("Memory");

        assert_eq!(exact_scan_label_id(&catalog, "Memory"), Some(Some(memory)));
        assert_eq!(exact_scan_label_id(&catalog, ""), Some(None));
        assert_eq!(exact_scan_label_id(&catalog, "Memory:Source"), None);
        assert_eq!(exact_scan_label_id(&catalog, "Missing"), None);
    }

    #[test]
    fn source_predicate_pushdown_requires_matching_variable() {
        let predicate = Predicate::PropertyCompare {
            variable: "source".to_string(),
            property: "created_at".to_string(),
            op: ComparisonOp::Gte,
            value: Value::Int(10),
        };

        assert!(matches!(
            source_storage_scan_predicate(&predicate, "source"),
            Some(ScanPredicate::Range {
                lower: Some(RangeBound {
                    inclusive: true,
                    ..
                }),
                upper: None,
                ..
            })
        ));
        assert_eq!(source_storage_scan_predicate(&predicate, "other"), None);
    }

    #[test]
    fn bounded_one_hop_expand_stops_storage_visit_at_limit() {
        assert_eq!(high_degree_expand_visits(None, BTreeMap::new()), (50, 50));
    }

    #[test]
    fn relationship_binding_expand_stops_storage_visit_at_limit() {
        assert_eq!(
            high_degree_expand_visits(Some("relationship"), BTreeMap::new()),
            (50, 50)
        );
    }

    #[test]
    fn filtered_expand_uses_only_the_bounded_adjacency_visit() {
        assert_eq!(
            high_degree_expand_visits(
                None,
                BTreeMap::from([("keep".to_string(), Value::Bool(true))]),
            ),
            (50, 50)
        );
    }

    #[test]
    fn resident_projection_scan_projects_selected_properties_and_refunds() {
        let mut catalog = Catalog::default();
        let person = catalog.get_or_create_label("Person");
        let extra = catalog.get_or_create_label("Extra");
        let store = crate::batch::tests::store::ReadFixture {
            nodes: vec![
                NodeRecord {
                    id: NodeId(1),
                    labels: BTreeSet::from([person, extra]),
                    properties: BTreeMap::from([
                        ("id".to_string(), Value::Int(1)),
                        ("tag".to_string(), Value::String("alpha".to_string())),
                        ("bio".to_string(), Value::String("omitted".to_string())),
                    ]),
                },
                NodeRecord {
                    id: NodeId(2),
                    labels: BTreeSet::from([person]),
                    properties: BTreeMap::from([
                        ("id".to_string(), Value::Int(2)),
                        ("bio".to_string(), Value::String("omitted".to_string())),
                    ]),
                },
                NodeRecord {
                    id: NodeId(3),
                    labels: BTreeSet::from([extra]),
                    properties: BTreeMap::from([("id".to_string(), Value::Int(3))]),
                },
            ],
            ..Default::default()
        };
        let predicate = Predicate::PropertyCompare {
            variable: "p".to_string(),
            property: "id".to_string(),
            op: ComparisonOp::Gte,
            value: Value::Int(1),
        };
        for (req, pred, expected_ids) in [
            (vec!["id".to_string()], None, vec![1, 2]),
            (
                vec!["id".to_string(), "tag".to_string()],
                Some(&predicate),
                vec![1, 2],
            ),
        ] {
            let budget = std::num::NonZeroUsize::new(1024 * 1024).unwrap();
            let ledger = crate::QueryMemoryLedger::new(budget);
            let memory_account =
                ledger.account(crate::QueryMemoryClass::ExternalRead, "scan", budget);
            let batch_account =
                ledger.account(crate::QueryMemoryClass::PipelineBatch, "scan out", budget);
            let mut collected = Vec::new();
            let access = NodeProjectionAccess::LabelScan;
            let control = stream_node_projection_scan_batches_filtered(
                NodeProjectionScanSpec {
                    variable: "p",
                    label: "Person",
                    access: &access,
                    required_properties: &req,
                    predicate: pred,
                    items: &[],
                },
                NodeScanContext {
                    catalog: &catalog,
                    store: &store,
                    execution_limit: ExecutionLimit::unlimited(),
                    memory_budget: budget,
                    memory_account: &memory_account,
                    batch_memory_budget: budget,
                    batch_memory_account: &batch_account,
                    batch_rows: 16,
                    task_context: None,
                },
                &NoopExecutionObserver,
                None,
                &mut |batch| {
                    collected.extend(batch);
                    Ok(BatchControl::Continue)
                },
            )
            .expect("resident projection scan");
            assert_eq!(control, BatchControl::Continue);
            assert_eq!(collected.len(), expected_ids.len());
            for (binding, expected_id) in collected.iter().zip(expected_ids) {
                let node = binding.nodes.get("p").expect("projected node slot");
                assert_eq!(node.id, NodeId(expected_id));
                assert!(node.labels.contains(&person));
                assert!(!node.properties.contains_key("bio"));
                assert_eq!(
                    node.properties.get("id"),
                    Some(&Value::Int(expected_id as i64))
                );
                if expected_id == 1 && req.len() == 2 {
                    assert_eq!(node.labels, BTreeSet::from([person, extra]));
                    assert_eq!(
                        node.properties.get("tag"),
                        Some(&Value::String("alpha".to_string()))
                    );
                } else if expected_id == 2 {
                    assert!(!node.properties.contains_key("tag"));
                }
            }
            drop(collected);
            assert_eq!(ledger.snapshot().used_bytes, 0);
        }
    }

    #[test]
    fn resident_shared_projection_scan_isolates_unprojected_properties_and_enforces_budget() {
        use std::sync::Arc;

        struct WrapNode(NodeRecord);
        impl AsRef<NodeRecord> for WrapNode {
            fn as_ref(&self) -> &NodeRecord {
                &self.0
            }
        }

        let mut catalog = Catalog::default();
        let person = catalog.get_or_create_label("Person");
        let n1 = Arc::new(WrapNode(NodeRecord {
            id: NodeId(1),
            labels: BTreeSet::from([person]),
            properties: BTreeMap::from([("id".to_string(), Value::Int(1))]),
        }));
        let n2 = Arc::new(WrapNode(NodeRecord {
            id: NodeId(2),
            labels: BTreeSet::from([person]),
            properties: BTreeMap::from([
                ("id".to_string(), Value::Int(2)),
                ("secret".to_string(), Value::String("hidden".to_string())),
            ]),
        }));
        let store = crate::batch::tests::store::ReadFixture {
            shared_nodes: vec![
                hawdb_core::ids::SharedNodeRecord::from_shared(Arc::clone(&n1)),
                hawdb_core::ids::SharedNodeRecord::from_shared(Arc::clone(&n2)),
            ],
            ..Default::default()
        };
        let req = vec!["id".to_string()];
        let access = NodeProjectionAccess::LabelScan;

        // 1. All-projected node shares exact snapshot pointer; strict-subset
        //    node falls back to projected copy and never leaks "secret".
        let budget = std::num::NonZeroUsize::new(1024 * 1024).unwrap();
        let ledger = crate::QueryMemoryLedger::new(budget);
        let memory_account = ledger.account(crate::QueryMemoryClass::ExternalRead, "scan", budget);
        let batch_account =
            ledger.account(crate::QueryMemoryClass::PipelineBatch, "scan out", budget);
        let mut collected = Vec::new();
        stream_node_projection_scan_batches_filtered(
            NodeProjectionScanSpec {
                variable: "p",
                label: "Person",
                access: &access,
                required_properties: &req,
                predicate: None,
                items: &[],
            },
            NodeScanContext {
                catalog: &catalog,
                store: &store,
                execution_limit: ExecutionLimit::unlimited(),
                memory_budget: budget,
                memory_account: &memory_account,
                batch_memory_budget: budget,
                batch_memory_account: &batch_account,
                batch_rows: 16,
                task_context: None,
            },
            &NoopExecutionObserver,
            None,
            &mut |batch| {
                collected.extend(batch);
                Ok(BatchControl::Continue)
            },
        )
        .expect("shared projection scan");
        assert_eq!(collected.len(), 2);
        let p1 = collected[0].nodes.get("p").expect("node 1");
        let p2 = collected[1].nodes.get("p").expect("node 2");
        assert!(
            std::ptr::eq(p1, &n1.0),
            "fully-projected node shares snapshot"
        );
        assert!(!std::ptr::eq(p2, &n2.0), "strict-subset node must copy");
        assert!(
            !p2.properties.contains_key("secret"),
            "unprojected property must not leak"
        );
        assert_eq!(p2.properties.get("id"), Some(&Value::Int(2)));
        drop(collected);
        assert_eq!(ledger.snapshot().used_bytes, 0);

        // 2. Tight memory budget fails closed and returns used_bytes to 0.
        let tight = std::num::NonZeroUsize::new(64).unwrap();
        let tight_ledger = crate::QueryMemoryLedger::new(tight);
        let tight_mem = tight_ledger.account(crate::QueryMemoryClass::ExternalRead, "scan", tight);
        let tight_batch =
            tight_ledger.account(crate::QueryMemoryClass::PipelineBatch, "scan out", tight);
        let err = stream_node_projection_scan_batches_filtered(
            NodeProjectionScanSpec {
                variable: "p",
                label: "Person",
                access: &access,
                required_properties: &req,
                predicate: None,
                items: &[],
            },
            NodeScanContext {
                catalog: &catalog,
                store: &store,
                execution_limit: ExecutionLimit::unlimited(),
                memory_budget: tight,
                memory_account: &tight_mem,
                batch_memory_budget: tight,
                batch_memory_account: &tight_batch,
                batch_rows: 16,
                task_context: None,
            },
            &NoopExecutionObserver,
            None,
            &mut |_| Ok(BatchControl::Continue),
        );
        assert!(err.is_err());
        assert_eq!(tight_ledger.snapshot().used_bytes, 0);
    }

    #[test]
    fn resident_shared_predicate_whole_node_filters_before_projecting_and_isolates_properties() {
        use std::sync::Arc;

        struct WrapNode(NodeRecord);
        impl AsRef<NodeRecord> for WrapNode {
            fn as_ref(&self) -> &NodeRecord {
                &self.0
            }
        }

        let mut catalog = Catalog::default();
        let person = catalog.get_or_create_label("Person");
        let n1 = Arc::new(WrapNode(NodeRecord {
            id: NodeId(1),
            labels: BTreeSet::from([person]),
            properties: BTreeMap::from([("id".to_string(), Value::Int(1))]),
        }));
        let n2 = Arc::new(WrapNode(NodeRecord {
            id: NodeId(2),
            labels: BTreeSet::from([person]),
            properties: BTreeMap::from([
                ("id".to_string(), Value::Int(2)),
                ("secret".to_string(), Value::String("hidden".to_string())),
            ]),
        }));
        let n3 = Arc::new(WrapNode(NodeRecord {
            id: NodeId(0),
            labels: BTreeSet::from([person]),
            properties: BTreeMap::from([
                ("id".to_string(), Value::Int(0)),
                ("secret".to_string(), Value::String("filtered".to_string())),
            ]),
        }));
        let raw_nodes = vec![n1.0.clone(), n2.0.clone(), n3.0.clone()];
        let shared_nodes = vec![
            hawdb_core::ids::SharedNodeRecord::from_shared(Arc::clone(&n1)),
            hawdb_core::ids::SharedNodeRecord::from_shared(Arc::clone(&n2)),
            hawdb_core::ids::SharedNodeRecord::from_shared(Arc::clone(&n3)),
        ];
        let req = vec!["id".to_string()];
        let access = NodeProjectionAccess::LabelScan;

        // 1. Projected-only predicate takes resident shared scan (empty `nodes`):
        //    matching all-projected row keeps exact pointer, matching strict-subset
        //    row strips unprojected property, and filtered row is dropped before copy.
        let shared_only_store = crate::batch::tests::store::ReadFixture {
            shared_nodes: shared_nodes.clone(),
            ..Default::default()
        };
        let predicate = Predicate::PropertyCompare {
            variable: "p".to_string(),
            property: "id".to_string(),
            op: ComparisonOp::Gte,
            value: Value::Int(1),
        };
        let budget = std::num::NonZeroUsize::new(1024 * 1024).unwrap();
        let ledger = crate::QueryMemoryLedger::new(budget);
        let memory_account = ledger.account(crate::QueryMemoryClass::ExternalRead, "scan", budget);
        let batch_account =
            ledger.account(crate::QueryMemoryClass::PipelineBatch, "scan out", budget);
        let mut collected = Vec::new();
        stream_node_projection_scan_batches_filtered(
            NodeProjectionScanSpec {
                variable: "p",
                label: "Person",
                access: &access,
                required_properties: &req,
                predicate: Some(&predicate),
                items: &[],
            },
            NodeScanContext {
                catalog: &catalog,
                store: &shared_only_store,
                execution_limit: ExecutionLimit::unlimited(),
                memory_budget: budget,
                memory_account: &memory_account,
                batch_memory_budget: budget,
                batch_memory_account: &batch_account,
                batch_rows: 16,
                task_context: None,
            },
            &NoopExecutionObserver,
            None,
            &mut |batch| {
                collected.extend(batch);
                Ok(BatchControl::Continue)
            },
        )
        .expect("shared whole-node predicate scan");
        assert_eq!(collected.len(), 2);
        let p1 = collected[0].nodes.get("p").expect("node 1");
        let p2 = collected[1].nodes.get("p").expect("node 2");
        assert!(std::ptr::eq(p1, &n1.0));
        assert!(!std::ptr::eq(p2, &n2.0));
        assert!(!p2.properties.contains_key("secret"));
        assert_eq!(p2.properties.get("id"), Some(&Value::Int(2)));
        drop(collected);
        assert_eq!(ledger.snapshot().used_bytes, 0);

        // 2. Non-pushable predicate reading unprojected `secret` must fall back
        //    to `resident_scan` so `prepared_spec_predicate` sees only projected
        //    properties (0 rows match instead of leaking `n2`).
        let fallback_store = crate::batch::tests::store::ReadFixture {
            nodes: raw_nodes,
            shared_nodes,
            ..Default::default()
        };
        let secret_eq_hidden = Predicate::ExpressionEq {
            expression: ProjectionExpression::Property {
                variable: "p".to_string(),
                property: "secret".to_string(),
            },
            value: ProjectionExpression::Literal(Value::String("hidden".to_string())),
        };
        let mut collected = Vec::new();
        stream_node_projection_scan_batches_filtered(
            NodeProjectionScanSpec {
                variable: "p",
                label: "Person",
                access: &access,
                required_properties: &req,
                predicate: Some(&secret_eq_hidden),
                items: &[],
            },
            NodeScanContext {
                catalog: &catalog,
                store: &fallback_store,
                execution_limit: ExecutionLimit::unlimited(),
                memory_budget: budget,
                memory_account: &memory_account,
                batch_memory_budget: budget,
                batch_memory_account: &batch_account,
                batch_rows: 16,
                task_context: None,
            },
            &NoopExecutionObserver,
            None,
            &mut |batch| {
                collected.extend(batch);
                Ok(BatchControl::Continue)
            },
        )
        .expect("fallback whole-node predicate scan");
        assert!(
            collected.is_empty(),
            "unprojected property leaked into non-pushable predicate"
        );
        drop(collected);
        assert_eq!(ledger.snapshot().used_bytes, 0);
    }

    #[test]
    fn resident_shared_projected_items_with_predicate_and_post_filter() {
        use std::sync::Arc;

        struct WrapNode(NodeRecord);
        impl AsRef<NodeRecord> for WrapNode {
            fn as_ref(&self) -> &NodeRecord {
                &self.0
            }
        }

        let mut catalog = Catalog::default();
        let person = catalog.get_or_create_label("Person");
        let make = |id: i64, score: i64| {
            Arc::new(WrapNode(NodeRecord {
                id: NodeId(id as u64),
                labels: BTreeSet::from([person]),
                properties: BTreeMap::from([
                    ("id".to_string(), Value::Int(id)),
                    ("score".to_string(), Value::Int(score)),
                    ("secret".to_string(), Value::String(format!("s-{id}"))),
                ]),
            }))
        };
        let store = crate::batch::tests::store::ReadFixture {
            shared_nodes: vec![
                hawdb_core::ids::SharedNodeRecord::from_shared(make(1, 20)),
                hawdb_core::ids::SharedNodeRecord::from_shared(make(2, 80)),
                hawdb_core::ids::SharedNodeRecord::from_shared(make(3, 95)),
            ],
            ..Default::default()
        };
        let req = vec!["id".to_string(), "score".to_string()];
        let predicate = Predicate::PropertyCompare {
            variable: "p".to_string(),
            property: "score".to_string(),
            op: ComparisonOp::Gt,
            value: Value::Int(50),
        };
        let items = vec![
            Projection {
                name: "id".to_string(),
                expression: ProjectionExpression::Property {
                    variable: "p".to_string(),
                    property: "id".to_string(),
                },
            },
            Projection {
                name: "tier".to_string(),
                expression: ProjectionExpression::Case {
                    operand: None,
                    branches: vec![(
                        ProjectionExpression::Binary {
                            left: Box::new(ProjectionExpression::Property {
                                variable: "p".to_string(),
                                property: "score".to_string(),
                            }),
                            op: hawdb_plan_cypher::ScalarBinaryOp::Gte,
                            right: Box::new(ProjectionExpression::Literal(Value::Int(90))),
                        },
                        ProjectionExpression::Literal(Value::String("top".to_string())),
                    )],
                    otherwise: Some(Box::new(ProjectionExpression::Literal(Value::String(
                        "mid".to_string(),
                    )))),
                },
            },
        ];
        let access = NodeProjectionAccess::LabelScan;
        let budget = std::num::NonZeroUsize::new(1024 * 1024).unwrap();
        let ledger = crate::QueryMemoryLedger::new(budget);
        let memory_account = ledger.account(crate::QueryMemoryClass::ExternalRead, "scan", budget);
        let batch_account =
            ledger.account(crate::QueryMemoryClass::PipelineBatch, "scan out", budget);
        let mut collected = Vec::new();
        let mut post_filter =
            |binding: &Binding| Ok(binding.values.get("id") != Some(&Value::Int(2)));
        stream_node_projection_scan_batches_filtered(
            NodeProjectionScanSpec {
                variable: "p",
                label: "Person",
                access: &access,
                required_properties: &req,
                predicate: Some(&predicate),
                items: &items,
            },
            NodeScanContext {
                catalog: &catalog,
                store: &store,
                execution_limit: ExecutionLimit::unlimited(),
                memory_budget: budget,
                memory_account: &memory_account,
                batch_memory_budget: budget,
                batch_memory_account: &batch_account,
                batch_rows: 16,
                task_context: None,
            },
            &NoopExecutionObserver,
            Some(&mut post_filter),
            &mut |batch| {
                collected.extend(batch);
                Ok(BatchControl::Continue)
            },
        )
        .expect("shared projected items scan");
        assert_eq!(collected.len(), 1);
        assert_eq!(collected[0].values.get("id"), Some(&Value::Int(3)));
        assert_eq!(
            collected[0].values.get("tier"),
            Some(&Value::String("top".to_string()))
        );
        assert!(!collected[0].values.contains_key("secret"));
        assert!(collected[0].nodes.is_empty());
        drop(collected);
        assert_eq!(ledger.snapshot().used_bytes, 0);
    }

    #[test]
    fn projected_field_allow_list_rejects_unprojected_and_whole_node_expressions() {
        use std::sync::Arc;

        struct WrapNode(NodeRecord);
        impl AsRef<NodeRecord> for WrapNode {
            fn as_ref(&self) -> &NodeRecord {
                &self.0
            }
        }

        let req = BTreeSet::from(["id".to_string(), "score".to_string()]);
        let allowed_expr = ProjectionExpression::PropertyAccess {
            expression: Box::new(ProjectionExpression::MapLiteral(vec![(
                "k".to_string(),
                ProjectionExpression::Property {
                    variable: "p".to_string(),
                    property: "id".to_string(),
                },
            )])),
            key: "k".to_string(),
        };
        assert!(expr_reads_only_projected_node_fields(
            &allowed_expr,
            "p",
            &req
        ));
        assert!(expr_reads_only_projected_node_fields(
            &ProjectionExpression::Label {
                function: hawdb_core::LabelFunction::Labels,
                variable: "p".to_string(),
            },
            "p",
            &req
        ));
        for rejected in [
            ProjectionExpression::Property {
                variable: "p".to_string(),
                property: "secret".to_string(),
            },
            ProjectionExpression::Property {
                variable: "other".to_string(),
                property: "id".to_string(),
            },
            ProjectionExpression::Variable {
                variable: "p".to_string(),
            },
            ProjectionExpression::List(vec![ProjectionExpression::Variable {
                variable: "p".to_string(),
            }]),
            ProjectionExpression::PropertyAccess {
                expression: Box::new(ProjectionExpression::Variable {
                    variable: "p".to_string(),
                }),
                key: "secret".to_string(),
            },
        ] {
            assert!(!expr_reads_only_projected_node_fields(&rejected, "p", &req));
        }
        assert!(predicate_reads_only_projected_node_fields(
            &Predicate::IdEq {
                variable: "p".to_string(),
                value: Value::Int(1),
            },
            "p",
            &req
        ));
        for rejected in [
            Predicate::PropertyEq {
                variable: "p".to_string(),
                property: "secret".to_string(),
                value: Value::String("x".to_string()),
            },
            Predicate::RelationshipExists {
                variable: "p".to_string(),
                rel_type: "KNOWS".to_string(),
                direction: RelationshipDirection::Outgoing,
                target_label: "Person".to_string(),
            },
            Predicate::BoundRelationshipExists {
                source_variable: "p".to_string(),
                rel_type: "KNOWS".to_string(),
                direction: RelationshipDirection::Outgoing,
                target_variable: "q".to_string(),
            },
        ] {
            assert!(!predicate_reads_only_projected_node_fields(
                &rejected, "p", &req
            ));
        }

        // Verify fallback for `List([Variable("p")])` hides unprojected `secret`.
        let mut catalog = Catalog::default();
        let person = catalog.get_or_create_label("Person");
        let node = NodeRecord {
            id: NodeId(7),
            labels: BTreeSet::from([person]),
            properties: BTreeMap::from([
                ("id".to_string(), Value::Int(7)),
                ("secret".to_string(), Value::String("hidden".to_string())),
            ]),
        };
        let store = crate::batch::tests::store::ReadFixture {
            nodes: vec![node.clone()],
            shared_nodes: vec![hawdb_core::ids::SharedNodeRecord::from_shared(Arc::new(
                WrapNode(node),
            ))],
            ..Default::default()
        };
        let items = vec![Projection {
            name: "wrapped".to_string(),
            expression: ProjectionExpression::List(vec![ProjectionExpression::Variable {
                variable: "p".to_string(),
            }]),
        }];
        let req_vec = vec!["id".to_string()];
        let access = NodeProjectionAccess::LabelScan;
        let budget = std::num::NonZeroUsize::new(1024 * 1024).unwrap();
        let ledger = crate::QueryMemoryLedger::new(budget);
        let memory_account = ledger.account(crate::QueryMemoryClass::ExternalRead, "scan", budget);
        let batch_account =
            ledger.account(crate::QueryMemoryClass::PipelineBatch, "scan out", budget);
        let mut collected = Vec::new();
        stream_node_projection_scan_batches_filtered(
            NodeProjectionScanSpec {
                variable: "p",
                label: "Person",
                access: &access,
                required_properties: &req_vec,
                predicate: None,
                items: &items,
            },
            NodeScanContext {
                catalog: &catalog,
                store: &store,
                execution_limit: ExecutionLimit::unlimited(),
                memory_budget: budget,
                memory_account: &memory_account,
                batch_memory_budget: budget,
                batch_memory_account: &batch_account,
                batch_rows: 16,
                task_context: None,
            },
            &NoopExecutionObserver,
            None,
            &mut |batch| {
                collected.extend(batch);
                Ok(BatchControl::Continue)
            },
        )
        .expect("fallback list-of-variable scan");
        assert_eq!(collected.len(), 1);
        let rendered = format!("{:?}", collected[0].values.get("wrapped"));
        assert!(!rendered.contains("hidden"), "unprojected property leaked");
        drop(collected);
        assert_eq!(ledger.snapshot().used_bytes, 0);
    }

    #[test]
    fn simple_filtered_projection_scan_preserves_filter_col_parity_and_controls() {
        use std::sync::Arc;
        struct WrapNode(NodeRecord);
        impl AsRef<NodeRecord> for WrapNode {
            fn as_ref(&self) -> &NodeRecord {
                &self.0
            }
        }
        #[derive(Default)]
        struct CountObserver {
            borrowed_rows: std::cell::Cell<usize>,
            reports: std::cell::RefCell<Vec<ScanPruningReport>>,
        }
        impl ExecutionObserver for CountObserver {
            fn record_borrowed_node_projection_rows(&self, rows: usize) {
                self.borrowed_rows.set(self.borrowed_rows.get() + rows);
            }
            fn record_scan_pruning_report(&self, report: ScanPruningReport) {
                self.reports.borrow_mut().push(report);
            }
        }

        let mut catalog = Catalog::default();
        let label = catalog.get_or_create_label("N");
        let make = |id: u64, props: Vec<(&str, Value)>| NodeRecord {
            id: NodeId(id),
            labels: BTreeSet::from([label]),
            properties: props.into_iter().map(|(k, v)| (k.to_string(), v)).collect(),
        };
        let nodes = vec![
            make(
                1,
                vec![
                    ("x", Value::Int(10)),
                    ("grp", Value::Int(1)),
                    ("tag", Value::String("ok".into())),
                    ("secret", Value::String("hidden1".into())),
                ],
            ),
            make(
                2,
                vec![
                    ("x", Value::Int(-5)),
                    ("grp", Value::Int(2)),
                    ("tag", Value::String("neg".into())),
                    ("secret", Value::String("hidden2".into())),
                ],
            ),
            make(
                3,
                vec![
                    ("x", Value::Null),
                    ("grp", Value::Int(3)),
                    ("tag", Value::String("null".into())),
                ],
            ),
            make(
                4,
                vec![
                    ("grp", Value::Int(4)),
                    ("tag", Value::String("miss".into())),
                ],
            ),
            make(
                5,
                vec![
                    ("x", Value::Float(f64::NAN)),
                    ("grp", Value::Int(5)),
                    ("tag", Value::String("nan".into())),
                ],
            ),
            make(
                6,
                vec![
                    ("x", Value::String("10".into())),
                    ("grp", Value::Int(6)),
                    ("tag", Value::String("str".into())),
                ],
            ),
            make(
                7,
                vec![
                    ("x", Value::Int(20)),
                    ("grp", Value::Int(7)),
                    ("tag", Value::String("ok2".into())),
                ],
            ),
        ];
        let items = vec![
            Projection {
                name: "grp".into(),
                expression: ProjectionExpression::Property {
                    variable: "a".into(),
                    property: "grp".into(),
                },
            },
            Projection {
                name: "tag".into(),
                expression: ProjectionExpression::Property {
                    variable: "a".into(),
                    property: "tag".into(),
                },
            },
        ];
        let req = vec!["grp".to_string(), "tag".to_string(), "x".to_string()];
        let run = |use_shared: bool,
                   predicate: &Predicate,
                   req_props: &[String],
                   execution_limit: ExecutionLimit,
                   stop_after: Option<usize>,
                   cancel_before: bool| {
            let store = crate::batch::tests::store::ReadFixture {
                shared_nodes: if use_shared {
                    nodes
                        .iter()
                        .cloned()
                        .map(|n| {
                            hawdb_core::ids::SharedNodeRecord::from_shared(Arc::new(WrapNode(n)))
                        })
                        .collect()
                } else {
                    Vec::new()
                },
                nodes: if use_shared {
                    Vec::new()
                } else {
                    nodes.clone()
                },
                supports_projected_node_scans: true,
                ..Default::default()
            };
            let budget = std::num::NonZeroUsize::new(4 * 1024 * 1024).unwrap();
            let ledger = crate::QueryMemoryLedger::new(budget);
            let memory_account =
                ledger.account(crate::QueryMemoryClass::ExternalRead, "scan", budget);
            let batch_account =
                ledger.account(crate::QueryMemoryClass::PipelineBatch, "scan out", budget);
            let token = hawdb_core::RuntimeCancellationToken::new();
            if cancel_before {
                token.cancel();
            }
            let task = RuntimeTaskContext::new(token, None);
            let observer = CountObserver::default();
            let mut rows = Vec::new();
            let access = NodeProjectionAccess::LabelScan;
            let result = stream_node_projection_scan_batches_filtered(
                NodeProjectionScanSpec {
                    variable: "a",
                    label: "N",
                    access: &access,
                    required_properties: req_props,
                    predicate: Some(predicate),
                    items: &items,
                },
                NodeScanContext {
                    catalog: &catalog,
                    store: &store,
                    execution_limit,
                    memory_budget: budget,
                    memory_account: &memory_account,
                    batch_memory_budget: budget,
                    batch_memory_account: &batch_account,
                    batch_rows: 1,
                    task_context: Some(&task),
                },
                &observer,
                None,
                &mut |batch| {
                    rows.extend(batch);
                    if stop_after.is_some_and(|cap| rows.len() >= cap) {
                        Ok(BatchControl::Stop)
                    } else {
                        Ok(BatchControl::Continue)
                    }
                },
            );
            let used = ledger.snapshot().used_bytes;
            (
                result,
                rows,
                observer.borrowed_rows.get(),
                observer.reports.into_inner(),
                used,
            )
        };

        // Exact parity between simple filtered fast path and `shared_nodes` PreparedPredicate path
        // across range, equality, Kleene NOT, IS NULL, IS NOT NULL, and IN (with NULL in list).
        let predicates = [
            Predicate::PropertyCompare {
                variable: "a".into(),
                property: "x".into(),
                op: ComparisonOp::Gte,
                value: Value::Int(0),
            },
            Predicate::PropertyEq {
                variable: "a".into(),
                property: "x".into(),
                value: Value::Int(10),
            },
            Predicate::Not(Box::new(Predicate::PropertyEq {
                variable: "a".into(),
                property: "x".into(),
                value: Value::Int(10),
            })),
            Predicate::PropertyIsNull {
                variable: "a".into(),
                property: "x".into(),
            },
            Predicate::PropertyIsNotNull {
                variable: "a".into(),
                property: "x".into(),
            },
            Predicate::PropertyIn {
                variable: "a".into(),
                property: "x".into(),
                values: vec![Value::Int(10), Value::Null],
            },
        ];
        for predicate in &predicates {
            let (fast_res, fast_rows, borrowed_rows, fast_reports, fast_used) = run(
                false,
                predicate,
                &req,
                ExecutionLimit::unlimited(),
                None,
                false,
            );
            // Wrap in `And(true, predicate)` so the baseline stays off the simple
            // fast path and evaluates through `resident_shared_scan` + `PreparedPredicate`.
            let baseline_predicate =
                Predicate::And(vec![Predicate::ConstantBool(true), predicate.clone()]);
            let (base_res, base_rows, _, _, base_used) = run(
                true,
                &baseline_predicate,
                &req,
                ExecutionLimit::unlimited(),
                None,
                false,
            );
            assert_eq!(fast_res.unwrap(), BatchControl::Continue);
            assert_eq!(base_res.unwrap(), BatchControl::Continue);
            assert_eq!(fast_rows, base_rows, "parity mismatch for {predicate:?}");
            assert_eq!(borrowed_rows, fast_rows.len());
            assert_eq!(fast_reports.len(), 1);
            assert_eq!(fast_used, 0);
            assert_eq!(base_used, 0);
            for row in &fast_rows {
                assert!(!format!("{row:?}").contains("hidden"));
            }
        }

        // Empty match, limit=0, limit=2, downstream Stop, and cancellation.
        let none_pred = Predicate::PropertyCompare {
            variable: "a".into(),
            property: "x".into(),
            op: ComparisonOp::Lt,
            value: Value::Int(-100),
        };
        let (res, rows, borrowed, reports, used) = run(
            false,
            &none_pred,
            &req,
            ExecutionLimit::unlimited(),
            None,
            false,
        );
        assert_eq!(res.unwrap(), BatchControl::Continue);
        assert!(rows.is_empty());
        assert_eq!(borrowed, 0);
        assert!(reports[0].exact_empty);
        assert_eq!(used, 0);

        let gte_zero = &predicates[0];
        let (res, rows, borrowed, _, used) = run(
            false,
            gte_zero,
            &req,
            ExecutionLimit {
                output_rows: Some(0),
            },
            None,
            false,
        );
        assert_eq!(res.unwrap(), BatchControl::Stop);
        assert!(rows.is_empty());
        assert_eq!(borrowed, 0);
        assert_eq!(used, 0);

        let (res, rows, borrowed, _, used) = run(
            false,
            gte_zero,
            &req,
            ExecutionLimit {
                output_rows: Some(2),
            },
            None,
            false,
        );
        assert_eq!(res.unwrap(), BatchControl::Stop);
        assert_eq!(rows.len(), 2);
        assert_eq!(borrowed, 2);
        assert_eq!(used, 0);

        let (res, rows, borrowed, _, used) = run(
            false,
            gte_zero,
            &req,
            ExecutionLimit::unlimited(),
            Some(1),
            false,
        );
        assert_eq!(res.unwrap(), BatchControl::Stop);
        assert_eq!(rows.len(), 1);
        assert_eq!(borrowed, 1);
        assert_eq!(used, 0);

        let (res, rows, _, _, used) = run(
            false,
            gte_zero,
            &req,
            ExecutionLimit::unlimited(),
            None,
            true,
        );
        assert!(res.unwrap_err().to_string().contains("cancelled"));
        assert!(rows.is_empty());
        assert_eq!(used, 0);

        // `PropertyNotEq` and `Value::Null` literals on `PropertyEq`/`PropertyNotEq`/
        // `PropertyCompare` are now allowed with exact Kleene parity; keep exclusions
        // for missing required property, cross-variable, `PropertyListContainsLower`,
        // `PropertyListContains` with `Value::Null`, `Expression*`, and large `PropertyIn` (> 16).
        let req_set: BTreeSet<String> = req.iter().cloned().collect();
        let req_missing_x: BTreeSet<String> =
            ["grp".to_string(), "tag".to_string()].into_iter().collect();
        assert!(!predicate_matches_exact_property_filter(
            gte_zero,
            "a",
            &req_missing_x
        ));
        assert!(predicate_matches_exact_property_filter(
            &Predicate::PropertyNotEq {
                variable: "a".into(),
                property: "x".into(),
                value: Value::Int(10),
            },
            "a",
            &req_set
        ));
        assert!(predicate_matches_exact_property_filter(
            &Predicate::PropertyNotEq {
                variable: "a".into(),
                property: "x".into(),
                value: Value::Null,
            },
            "a",
            &req_set
        ));
        assert!(predicate_matches_exact_property_filter(
            &Predicate::PropertyEq {
                variable: "a".into(),
                property: "x".into(),
                value: Value::Null,
            },
            "a",
            &req_set
        ));
        assert!(predicate_matches_exact_property_filter(
            &Predicate::PropertyCompare {
                variable: "a".into(),
                property: "x".into(),
                op: ComparisonOp::Gt,
                value: Value::Null,
            },
            "a",
            &req_set
        ));
        assert!(!predicate_matches_exact_property_filter(
            &Predicate::PropertyListContains {
                variable: "a".into(),
                property: "tag".into(),
                value: Value::Null,
            },
            "a",
            &req_set
        ));
        assert!(!predicate_matches_exact_property_filter(
            &Predicate::PropertyEq {
                variable: "other".into(),
                property: "x".into(),
                value: Value::Int(1),
            },
            "a",
            &req_set
        ));
        assert!(!predicate_matches_exact_property_filter(
            &Predicate::PropertyListContainsLower {
                variable: "a".into(),
                property: "tag".into(),
                value: "ok".into(),
            },
            "a",
            &req_set
        ));
        assert!(!predicate_matches_exact_property_filter(
            &Predicate::PropertyIn {
                variable: "a".into(),
                property: "x".into(),
                values: (0..17).map(Value::Int).collect(),
            },
            "a",
            &req_set
        ));
        assert!(predicate_matches_exact_property_filter(
            gte_zero, "a", &req_set
        ));
    }

    #[test]
    fn property_not_eq_and_null_literal_kleene_matrix_matches_prepared_predicate() {
        use hawdb_core::ids::NodeId;
        use std::num::NonZeroUsize;
        use std::sync::Arc;

        struct WrapNode(NodeRecord);
        impl AsRef<NodeRecord> for WrapNode {
            fn as_ref(&self) -> &NodeRecord {
                &self.0
            }
        }
        #[derive(Default)]
        struct CountObserver {
            borrowed_rows: std::cell::Cell<usize>,
            reports: std::cell::RefCell<Vec<ScanPruningReport>>,
        }
        impl ExecutionObserver for CountObserver {
            fn record_borrowed_node_projection_rows(&self, rows: usize) {
                self.borrowed_rows.set(self.borrowed_rows.get() + rows);
            }
            fn record_scan_pruning_report(&self, report: ScanPruningReport) {
                self.reports.borrow_mut().push(report);
            }
        }

        let mut catalog = Catalog::default();
        let label = catalog.get_or_create_label("N");
        let make = |id: u64, props: Vec<(&str, Value)>| NodeRecord {
            id: NodeId(id),
            labels: BTreeSet::from([label]),
            properties: props.into_iter().map(|(k, v)| (k.to_string(), v)).collect(),
        };
        let nodes = vec![
            make(
                1,
                vec![
                    ("x", Value::Int(10)),
                    ("grp", Value::Int(1)),
                    ("tag", Value::String("eq".into())),
                ],
            ),
            make(
                2,
                vec![
                    ("x", Value::Int(20)),
                    ("grp", Value::Int(2)),
                    ("tag", Value::String("ne".into())),
                ],
            ),
            make(
                3,
                vec![
                    ("x", Value::Null),
                    ("grp", Value::Int(3)),
                    ("tag", Value::String("null".into())),
                ],
            ),
            make(
                4,
                vec![
                    ("grp", Value::Int(4)),
                    ("tag", Value::String("miss".into())),
                ],
            ),
            make(
                5,
                vec![
                    ("x", Value::String("10".into())),
                    ("grp", Value::Int(5)),
                    ("tag", Value::String("str".into())),
                ],
            ),
            make(
                6,
                vec![
                    ("x", Value::Float(10.0)),
                    ("grp", Value::Int(6)),
                    ("tag", Value::String("flt".into())),
                ],
            ),
            make(
                7,
                vec![
                    ("x", Value::Float(f64::NAN)),
                    ("grp", Value::Int(7)),
                    ("tag", Value::String("nan".into())),
                ],
            ),
        ];
        let items = vec![Projection {
            name: "grp".into(),
            expression: ProjectionExpression::Property {
                variable: "a".into(),
                property: "grp".into(),
            },
        }];
        let req = vec!["grp".to_string(), "tag".to_string(), "x".to_string()];
        let neq_10 = Predicate::PropertyNotEq {
            variable: "a".into(),
            property: "x".into(),
            value: Value::Int(10),
        };
        let neq_null = Predicate::PropertyNotEq {
            variable: "a".into(),
            property: "x".into(),
            value: Value::Null,
        };
        let predicates = [
            neq_10.clone(),
            Predicate::Not(Box::new(neq_10.clone())),
            Predicate::Or(vec![
                neq_10.clone(),
                Predicate::PropertyEq {
                    variable: "a".into(),
                    property: "grp".into(),
                    value: Value::Int(3),
                },
            ]),
            Predicate::And(vec![
                neq_10.clone(),
                Predicate::PropertyEq {
                    variable: "a".into(),
                    property: "grp".into(),
                    value: Value::Int(999),
                },
            ]),
            Predicate::And(vec![
                neq_10.clone(),
                Predicate::PropertyIsNotNull {
                    variable: "a".into(),
                    property: "tag".into(),
                },
            ]),
            Predicate::PropertyNotEq {
                variable: "a".into(),
                property: "x".into(),
                value: Value::Float(f64::NAN),
            },
            Predicate::PropertyNotEq {
                variable: "a".into(),
                property: "x".into(),
                value: Value::Float(10.0),
            },
            Predicate::PropertyNotEq {
                variable: "a".into(),
                property: "x".into(),
                value: Value::String("10".into()),
            },
            neq_null.clone(),
            Predicate::Not(Box::new(neq_null.clone())),
            Predicate::Or(vec![
                neq_null.clone(),
                Predicate::PropertyEq {
                    variable: "a".into(),
                    property: "grp".into(),
                    value: Value::Int(3),
                },
            ]),
            Predicate::And(vec![
                neq_null.clone(),
                Predicate::PropertyEq {
                    variable: "a".into(),
                    property: "grp".into(),
                    value: Value::Int(999),
                },
            ]),
            Predicate::PropertyEq {
                variable: "a".into(),
                property: "x".into(),
                value: Value::Null,
            },
            Predicate::PropertyCompare {
                variable: "a".into(),
                property: "x".into(),
                op: ComparisonOp::Gt,
                value: Value::Null,
            },
            Predicate::Not(Box::new(Predicate::PropertyCompare {
                variable: "a".into(),
                property: "x".into(),
                op: ComparisonOp::Gt,
                value: Value::Null,
            })),
        ];

        let run = |use_shared: bool, predicate: &Predicate| {
            let store = crate::batch::tests::store::ReadFixture {
                shared_nodes: if use_shared {
                    nodes
                        .iter()
                        .cloned()
                        .map(|n| {
                            hawdb_core::ids::SharedNodeRecord::from_shared(Arc::new(WrapNode(n)))
                        })
                        .collect()
                } else {
                    Vec::new()
                },
                nodes: if use_shared {
                    Vec::new()
                } else {
                    nodes.clone()
                },
                supports_projected_node_scans: true,
                ..Default::default()
            };
            let budget = NonZeroUsize::new(4 * 1024 * 1024).unwrap();
            let ledger = crate::QueryMemoryLedger::new(budget);
            let memory_account =
                ledger.account(crate::QueryMemoryClass::ExternalRead, "scan", budget);
            let batch_account =
                ledger.account(crate::QueryMemoryClass::PipelineBatch, "scan out", budget);
            let task = RuntimeTaskContext::new(hawdb_core::RuntimeCancellationToken::new(), None);
            let observer = CountObserver::default();
            let mut rows = Vec::new();
            let access = NodeProjectionAccess::LabelScan;
            let res = stream_node_projection_scan_batches_filtered(
                NodeProjectionScanSpec {
                    variable: "a",
                    label: "N",
                    access: &access,
                    required_properties: &req,
                    predicate: Some(predicate),
                    items: &items,
                },
                NodeScanContext {
                    catalog: &catalog,
                    store: &store,
                    execution_limit: ExecutionLimit::unlimited(),
                    memory_budget: budget,
                    memory_account: &memory_account,
                    batch_memory_budget: budget,
                    batch_memory_account: &batch_account,
                    batch_rows: 4,
                    task_context: Some(&task),
                },
                &observer,
                None,
                &mut |batch| {
                    rows.extend(batch);
                    Ok(BatchControl::Continue)
                },
            );
            assert_eq!(res.unwrap(), BatchControl::Continue);
            assert_eq!(ledger.snapshot().used_bytes, 0);
            (rows, observer.borrowed_rows.get())
        };

        let req_set: BTreeSet<String> = req.iter().cloned().collect();
        for predicate in &predicates {
            assert!(
                predicate_matches_exact_property_filter(predicate, "a", &req_set),
                "expected exact fast path for {predicate:?}"
            );
            let (fast_rows, borrowed) = run(false, predicate);
            let baseline_predicate =
                Predicate::And(vec![Predicate::ConstantBool(true), predicate.clone()]);
            let (base_rows, _) = run(true, &baseline_predicate);
            assert_eq!(fast_rows, base_rows, "Kleene mismatch for {predicate:?}");
            assert_eq!(borrowed, fast_rows.len());
        }
    }

    #[test]
    fn node_column_lookup_reuses_key_pool_and_property_values_buffer() {
        use hawdb_core::ids::NodeId;
        use std::num::NonZeroUsize;

        let mut catalog = Catalog::default();
        let label = catalog.get_or_create_label("Item");
        let make_node = |id: u64, key: &str| NodeRecord {
            id: NodeId(id),
            labels: BTreeSet::from([label]),
            properties: BTreeMap::from([
                ("k".to_string(), Value::String(key.to_string())),
                ("payload".to_string(), Value::Int(id as i64)),
            ]),
        };
        let store = crate::batch::tests::store::ReadFixture {
            nodes: vec![
                make_node(1, "a"),
                make_node(2, "b"),
                make_node(3, "b"),
                make_node(4, "c"),
            ],
            supports_projected_node_scans: true,
            ..Default::default()
        };
        let sentinel_a = make_node(90, "sa");
        let sentinel_b = make_node(91, "sb");
        let make_inputs = || {
            let mut overwrite = Binding::values(BTreeMap::from([(
                "key".to_string(),
                Value::String("a".to_string()),
            )]));
            overwrite
                .nodes
                .insert("target".to_string(), sentinel_a.clone());

            let mut two_existing = Binding::values(BTreeMap::from([(
                "key".to_string(),
                Value::String("b".to_string()),
            )]));
            two_existing
                .nodes
                .insert("first".to_string(), sentinel_a.clone());
            two_existing
                .nodes
                .insert("second".to_string(), sentinel_b.clone());

            let miss = Binding::values(BTreeMap::from([(
                "key".to_string(),
                Value::String("missing".to_string()),
            )]));

            vec![
                Binding::values(BTreeMap::from([(
                    "key".to_string(),
                    Value::String("a".to_string()),
                )])),
                overwrite,
                two_existing,
                miss,
                Binding::values(BTreeMap::from([("key".to_string(), Value::Null)])),
            ]
        };

        let budget = NonZeroUsize::new(1024 * 1024).unwrap();
        let req = BTreeSet::from(["k".to_string(), "payload".to_string()]);
        let observer = crate::observer::QueryExecutionObserver::default();
        let spec = NodeColumnLookupSpec {
            variable: "target",
            label: "Item",
            property: "k",
            column: "key",
            optional: true,
            node_visibility_predicate: None,
        };

        // 1. Batched path (no output limit).
        {
            let ledger = crate::QueryMemoryLedger::new(budget);
            let account = ledger.account_static(
                crate::QueryMemoryClass::ExternalRead,
                "NodeColumnLookupExec test",
                budget,
            );
            let batch_account = ledger.account_static(
                crate::QueryMemoryClass::PipelineBatch,
                "NodeColumnLookupExec batch",
                budget,
            );
            let ctx = NodeScanContext {
                catalog: &catalog,
                store: &store,
                execution_limit: ExecutionLimit::unlimited(),
                memory_budget: budget,
                memory_account: &account,
                batch_memory_budget: budget,
                batch_memory_account: &batch_account,
                batch_rows: 16,
                task_context: None,
            };
            let out = execute_node_column_lookup_owned_projected(
                spec,
                Some(&req),
                make_inputs(),
                ctx,
                &observer,
            )
            .unwrap();
            let ids: Vec<Option<u64>> = out
                .bindings
                .iter()
                .map(|b| b.nodes.get("target").map(|n| n.id.0))
                .collect();
            assert_eq!(ids, vec![Some(1), Some(1), Some(2), Some(3), None, None]);
            assert_eq!(out.bindings[2].nodes.len(), 3);
            assert_eq!(out.bindings[2].nodes.get("first").unwrap().id, NodeId(90));
            assert_eq!(out.bindings[2].nodes.get("second").unwrap().id, NodeId(91));
            assert_eq!(out.bindings[4].values.get("target"), Some(&Value::Null));
            assert_eq!(out.bindings[5].values.get("target"), Some(&Value::Null));
            for b in &out.bindings {
                let expected_bytes = crate::binding::graph_slot_memory_bytes(b.nodes.len());
                assert!(expected_bytes <= budget.get());
            }
            drop(out);
            drop(batch_account);
            drop(account);
            assert_eq!(ledger.snapshot().used_bytes, 0);
        }

        // 2. Per-row projected path (output limit forces row-by-row PropertyValues reuse).
        {
            let ledger = crate::QueryMemoryLedger::new(budget);
            let account = ledger.account_static(
                crate::QueryMemoryClass::ExternalRead,
                "NodeColumnLookupExec row test",
                budget,
            );
            let batch_account = ledger.account_static(
                crate::QueryMemoryClass::PipelineBatch,
                "NodeColumnLookupExec row batch",
                budget,
            );
            let ctx = NodeScanContext {
                catalog: &catalog,
                store: &store,
                execution_limit: ExecutionLimit {
                    output_rows: Some(5),
                },
                memory_budget: budget,
                memory_account: &account,
                batch_memory_budget: budget,
                batch_memory_account: &batch_account,
                batch_rows: 16,
                task_context: None,
            };
            let out = execute_node_column_lookup_owned_projected(
                spec,
                Some(&req),
                make_inputs(),
                ctx,
                &observer,
            )
            .unwrap();
            let ids: Vec<Option<u64>> = out
                .bindings
                .iter()
                .map(|b| b.nodes.get("target").map(|n| n.id.0))
                .collect();
            assert_eq!(ids, vec![Some(1), Some(1), Some(2), Some(3), None]);
            assert_eq!(out.bindings[2].nodes.len(), 3);
            assert_eq!(out.bindings[4].values.get("target"), Some(&Value::Null));
            drop(out);
            drop(batch_account);
            drop(account);
            assert_eq!(ledger.snapshot().used_bytes, 0);
        }

        // 3. Per-row non-projected path (fallback without projected node scans).
        {
            let ledger = crate::QueryMemoryLedger::new(budget);
            let account = ledger.account_static(
                crate::QueryMemoryClass::ExternalRead,
                "NodeColumnLookupExec full test",
                budget,
            );
            let batch_account = ledger.account_static(
                crate::QueryMemoryClass::PipelineBatch,
                "NodeColumnLookupExec full batch",
                budget,
            );
            let ctx = NodeScanContext {
                catalog: &catalog,
                store: &store,
                execution_limit: ExecutionLimit {
                    output_rows: Some(4),
                },
                memory_budget: budget,
                memory_account: &account,
                batch_memory_budget: budget,
                batch_memory_account: &batch_account,
                batch_rows: 16,
                task_context: None,
            };
            let out = execute_node_column_lookup_owned_projected(
                spec,
                None,
                make_inputs(),
                ctx,
                &observer,
            )
            .unwrap();
            let ids: Vec<Option<u64>> = out
                .bindings
                .iter()
                .map(|b| b.nodes.get("target").map(|n| n.id.0))
                .collect();
            assert_eq!(ids, vec![Some(1), Some(1), Some(2), Some(3)]);
            drop(out);
            drop(batch_account);
            drop(account);
            assert_eq!(ledger.snapshot().used_bytes, 0);
        }
    }
}
