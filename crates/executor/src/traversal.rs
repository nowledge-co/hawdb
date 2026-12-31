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

//! Shortest-path and relationship traversal operators.

use crate::binding::{
    binding_memory_bytes, node_memory_bytes, relationship_memory_bytes, value_memory_bytes,
    value_payload_bytes, Binding,
};
use crate::blocking::in_memory_report;
use crate::kernel::{push_bounded_operator_binding, OperatorMemoryTracker};
use crate::observer::ExecutionObserver;
use crate::pipeline::{runtime_checkpoint, AccountedBindingSet};
use crate::predicate::{
    combine_property_filters, label_ids_for_pattern, node_matches_property_filter,
    property_filter_from_properties, property_filter_matches_values, relationship_properties_match,
};
use crate::store::{AdjacencyReadMemory, GraphExecutionRead, ScanControl};
use crate::{
    ExecutionLimit, ExecutionMemoryConfig, QueryMemoryAccount, QueryMemoryClass, QueryMemoryLedger,
};
use hawdb_core::{
    Catalog, HawDBError, LabelId, RelTypeId, RelationshipDirection, Result, RuntimeTaskContext,
    Value,
};
use hawdb_plan_cypher::{
    RelationshipCountFilter, RelationshipCountLeg, ShortestPathProjection,
    ShortestPathProjectionExpression, THREAD_REPAIR_STATS_COLUMNS,
};
use hawdb_storage_contracts::{
    adjacency::AdjacencyDirection, mutation::PropertyFilter, NodeId, NodeRecord, RelId, RelRecord,
};
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::num::NonZeroUsize;
use std::sync::{Arc, Weak};

mod shortest_path;
pub(crate) mod shortest_path_bfs;
use shortest_path::{search_shortest_paths, ShortestPathSearchResult};

pub struct ShortestPathExecInput<'a> {
    pub source_label: &'a str,
    pub source_id: &'a Value,
    pub source_visibility_filter: Option<&'a PropertyFilter>,
    pub path_node_visibility_filter: Option<&'a PropertyFilter>,
    pub rel_type: &'a str,
    pub direction: RelationshipDirection,
    pub target_label: &'a str,
    pub target_id: &'a Value,
    pub target_visibility_filter: Option<&'a PropertyFilter>,
    pub min_hops: usize,
    pub max_hops: usize,
    pub returns: &'a [ShortestPathProjection],
}

#[derive(Clone, Copy)]
pub struct TraversalExecutionContext<'a> {
    pub memory: &'a ExecutionMemoryConfig,
    pub memory_ledger: &'a QueryMemoryLedger,
    pub task_context: Option<&'a RuntimeTaskContext>,
    pub observer: &'a dyn ExecutionObserver,
}

pub fn execute_shortest_path(
    catalog: &Catalog,
    store: &dyn GraphExecutionRead,
    input: ShortestPathExecInput<'_>,
    execution_limit: ExecutionLimit,
    context: TraversalExecutionContext<'_>,
) -> Result<AccountedBindingSet> {
    let TraversalExecutionContext {
        memory,
        memory_ledger,
        task_context,
        observer,
    } = context;
    runtime_checkpoint(task_context)?;
    let blocking_account = memory_ledger.account(
        QueryMemoryClass::BlockingState,
        "ShortestPathExec",
        memory.blocking_operator_bytes,
    );
    let source_account = memory_ledger.source_account_retaining(
        "ShortestPathExec source",
        memory.query_memory_bytes,
        blocking_account.clone(),
    );
    let Some(source) = find_node_by_id_property(
        catalog,
        store,
        input.source_label,
        input.source_id,
        input.source_visibility_filter,
        &source_account,
        task_context,
    )?
    else {
        return Ok(empty_accounted_binding_set(memory, memory_ledger));
    };
    let (source, source_allocation) = source;
    let Some(target) = find_node_by_id_property(
        catalog,
        store,
        input.target_label,
        input.target_id,
        input.target_visibility_filter,
        &source_account,
        task_context,
    )?
    else {
        return Ok(empty_accounted_binding_set(memory, memory_ledger));
    };
    let (target, target_allocation) = target;
    if input
        .source_visibility_filter
        .map(|filter| !node_matches_property_filter(&source, filter))
        .unwrap_or(false)
        || input
            .target_visibility_filter
            .map(|filter| !node_matches_property_filter(&target, filter))
            .unwrap_or(false)
    {
        return Ok(empty_accounted_binding_set(memory, memory_ledger));
    }
    let rel_type_id = if input.rel_type.is_empty() {
        None
    } else {
        let Some(rel_type_id) = catalog.rel_type_id(input.rel_type) else {
            return Ok(empty_accounted_binding_set(memory, memory_ledger));
        };
        Some(rel_type_id)
    };
    let source_id = source.id;
    let target_id = target.id;
    drop((source, source_allocation, target, target_allocation));
    let ShortestPathSearchResult {
        paths,
        tracker: mut search_tracker,
        visited_paths,
    } = search_shortest_paths(
        store,
        ShortestPathSearch {
            source: source_id,
            target: target_id,
            rel_type_id,
            direction: input.direction,
            min_hops: input.min_hops,
            max_hops: input.max_hops,
            path_node_visibility_filter: input.path_node_visibility_filter,
        },
        memory.blocking_operator_bytes,
        execution_limit.output_rows.unwrap_or(usize::MAX),
        blocking_account.clone(),
        task_context,
        observer,
    )?;
    let mut output_tracker = OperatorMemoryTracker::with_account(
        memory.query_memory_bytes,
        memory_ledger.account(
            QueryMemoryClass::ResultMaterialization,
            "ShortestPathExec results",
            memory.query_memory_bytes,
        ),
    );
    output_tracker.try_charge(paths.len().saturating_mul(std::mem::size_of::<Binding>()))?;
    let mut output = Vec::with_capacity(paths.len());
    for path in paths {
        runtime_checkpoint(task_context)?;
        let binding = shortest_path_binding(
            store,
            &path,
            input.returns,
            &mut output_tracker,
            &source_account,
            task_context,
        )?;
        let path_bytes = path
            .capacity()
            .saturating_mul(std::mem::size_of::<NodeId>());
        drop(path);
        search_tracker.release(path_bytes);
        output.push(binding);
    }
    // The outer path vector stays allocated until its owning iterator is dropped.
    search_tracker.reset();
    observer.record_blocking_memory_report(in_memory_report(
        "ShortestPathExec",
        &search_tracker,
        blocking_account.peak_bytes(),
        visited_paths,
        memory,
    ));
    Ok(AccountedBindingSet::new(output, output_tracker))
}

fn empty_accounted_binding_set(
    memory: &ExecutionMemoryConfig,
    memory_ledger: &QueryMemoryLedger,
) -> AccountedBindingSet {
    AccountedBindingSet::new(
        Vec::new(),
        OperatorMemoryTracker::with_account(
            memory.blocking_operator_bytes,
            memory_ledger.account(
                QueryMemoryClass::BlockingState,
                "ShortestPathExec",
                memory.blocking_operator_bytes,
            ),
        ),
    )
}

pub(crate) fn stream_shortest_path_batches(
    catalog: &Catalog,
    store: &dyn GraphExecutionRead,
    input: ShortestPathExecInput<'_>,
    execution_limit: ExecutionLimit,
    context: TraversalExecutionContext<'_>,
    emit: &mut dyn FnMut(crate::pipeline::BindingBatch) -> Result<crate::pipeline::BatchControl>,
) -> Result<crate::pipeline::BatchControl> {
    let TraversalExecutionContext {
        memory,
        memory_ledger,
        task_context,
        observer,
    } = context;
    runtime_checkpoint(task_context)?;
    let blocking_account = memory_ledger.account(
        QueryMemoryClass::BlockingState,
        "ShortestPathExec",
        memory.blocking_operator_bytes,
    );
    let source_account = memory_ledger.source_account_retaining(
        "ShortestPathExec source",
        memory.query_memory_bytes,
        blocking_account.clone(),
    );
    let Some((source, source_allocation)) = find_node_by_id_property(
        catalog,
        store,
        input.source_label,
        input.source_id,
        input.source_visibility_filter,
        &source_account,
        task_context,
    )?
    else {
        return Ok(crate::pipeline::BatchControl::Continue);
    };
    let Some((target, target_allocation)) = find_node_by_id_property(
        catalog,
        store,
        input.target_label,
        input.target_id,
        input.target_visibility_filter,
        &source_account,
        task_context,
    )?
    else {
        return Ok(crate::pipeline::BatchControl::Continue);
    };
    if input
        .source_visibility_filter
        .map(|filter| !node_matches_property_filter(&source, filter))
        .unwrap_or(false)
        || input
            .target_visibility_filter
            .map(|filter| !node_matches_property_filter(&target, filter))
            .unwrap_or(false)
    {
        return Ok(crate::pipeline::BatchControl::Continue);
    }
    let rel_type_id = if input.rel_type.is_empty() {
        None
    } else {
        let Some(rel_type_id) = catalog.rel_type_id(input.rel_type) else {
            return Ok(crate::pipeline::BatchControl::Continue);
        };
        Some(rel_type_id)
    };
    let source_id = source.id;
    let target_id = target.id;
    drop((source, source_allocation, target, target_allocation));

    let output_account = memory_ledger.account(
        QueryMemoryClass::ResultMaterialization,
        "ShortestPathExec output",
        memory.batch_payload_bytes,
    );
    let mut output = crate::pipeline::AccountedBindingBatch::with_account(
        "ShortestPathExec",
        memory.batch_rows.get(),
        memory.batch_payload_bytes,
        output_account,
    );
    let mut scratch_tracker = OperatorMemoryTracker::with_account(
        memory.query_memory_bytes,
        memory_ledger.account(
            QueryMemoryClass::ResultMaterialization,
            "ShortestPathExec row builder",
            memory.query_memory_bytes,
        ),
    );
    let summary = shortest_path::visit_shortest_paths(
        store,
        ShortestPathSearch {
            source: source_id,
            target: target_id,
            rel_type_id,
            direction: input.direction,
            min_hops: input.min_hops,
            max_hops: input.max_hops,
            path_node_visibility_filter: input.path_node_visibility_filter,
        },
        memory.blocking_operator_bytes,
        execution_limit.output_rows.unwrap_or(usize::MAX),
        blocking_account.clone(),
        task_context,
        &mut |path| {
            runtime_checkpoint(task_context)?;
            let binding = shortest_path_binding(
                store,
                path,
                input.returns,
                &mut scratch_tracker,
                &source_account,
                task_context,
            )?;
            scratch_tracker.reset();
            let push_control = output.push(binding, emit)?;
            if push_control == crate::pipeline::BatchControl::Stop {
                return Ok(ScanControl::Stop);
            }
            if output.is_full() && output.emit(emit)? == crate::pipeline::BatchControl::Stop {
                return Ok(ScanControl::Stop);
            }
            Ok(ScanControl::Continue)
        },
    )?;
    observer.record_blocking_memory_report(in_memory_report(
        "ShortestPathExec",
        &summary.tracker,
        blocking_account.peak_bytes(),
        summary.visited_paths,
        memory,
    ));
    if summary.control == ScanControl::Stop {
        return Ok(crate::pipeline::BatchControl::Stop);
    }
    output.emit(emit)
}

pub(crate) fn property_filter_required_properties(filter: &PropertyFilter) -> BTreeSet<String> {
    fn collect(filter: &PropertyFilter, props: &mut BTreeSet<String>) {
        match filter {
            PropertyFilter::And(children) | PropertyFilter::Or(children) => {
                for child in children {
                    collect(child, props);
                }
            }
            PropertyFilter::Not(child) => collect(child, props),
            PropertyFilter::IdEq { .. }
            | PropertyFilter::IdNotEq { .. }
            | PropertyFilter::IdRange { .. }
            | PropertyFilter::IdIn { .. } => {}
            PropertyFilter::Eq { property, .. }
            | PropertyFilter::NotEq { property, .. }
            | PropertyFilter::IsNull { property }
            | PropertyFilter::IsNotNull { property }
            | PropertyFilter::In { property, .. }
            | PropertyFilter::ListContains { property, .. }
            | PropertyFilter::ListContainsLower { property, .. }
            | PropertyFilter::Contains { property, .. }
            | PropertyFilter::StartsWith { property, .. }
            | PropertyFilter::EndsWith { property, .. }
            | PropertyFilter::RegexMatch { property, .. }
            | PropertyFilter::DefaultIfNullOrEq { property, .. }
            | PropertyFilter::Range { property, .. } => {
                props.insert(property.clone());
            }
        }
    }
    let mut props = BTreeSet::new();
    collect(filter, &mut props);
    props
}

type AdmittedNodeLookup = (
    NodeRecord,
    Option<Box<dyn hawdb_storage_contracts::read_view::GraphReadAllocation>>,
);

fn find_node_by_id_property(
    catalog: &Catalog,
    store: &dyn GraphExecutionRead,
    label: &str,
    id: &Value,
    visibility_filter: Option<&PropertyFilter>,
    account: &QueryMemoryAccount,
    task_context: Option<&RuntimeTaskContext>,
) -> Result<Option<AdmittedNodeLookup>> {
    let label_id = if label.is_empty() {
        None
    } else {
        let Some(label_id) = catalog.label_id(label) else {
            return Ok(None);
        };
        Some(label_id)
    };
    let mut required_props = visibility_filter
        .map(property_filter_required_properties)
        .unwrap_or_default();
    required_props.insert("id".to_string());

    // Fast path: use scalar equality index on `(label, "id")` when available,
    // decoding only `"id"` + visibility filter properties (#2341).
    if let Some(label_id) = label_id
        && catalog.has_scalar_property_index(label_id, "id")
    {
        let mut matched: Option<NodeRecord> = None;
        let mut admit = |bytes| crate::store::admit_graph_read(account, task_context, bytes);
        let mut allocator =
            hawdb_storage_contracts::read_view::GraphReadAllocator::new(&mut admit, task_context);
        let mut consumer = |projected: hawdb_storage_contracts::ProjectedNodeRecord| {
            runtime_checkpoint(task_context)?;
            if projected.properties.get("id") == Some(id) {
                matched = Some(NodeRecord {
                    id: projected.id,
                    labels: projected.labels,
                    properties: projected.properties,
                });
                Ok(ScanControl::Stop)
            } else {
                Ok(ScanControl::Continue)
            }
        };
        if store
            .visit_indexed_projected_nodes_by_property_admitted(
                label_id,
                "id",
                std::slice::from_ref(id),
                &required_props,
                &mut allocator,
                &mut consumer,
            )?
            .is_some()
        {
            return match matched {
                Some(node) => {
                    let allocation = crate::store::admit_graph_read(
                        account,
                        task_context,
                        hawdb_core::ids::node_allocation_bytes(&node),
                    )?;
                    Ok(Some((node, Some(allocation))))
                }
                None => Ok(None),
            };
        }
    }

    let mut matched = None;
    let mut admit = |bytes| crate::store::admit_graph_read(account, task_context, bytes).map(Some);
    let mut visit = |input: hawdb_storage_contracts::read_view::AdmittedProjectedNode| {
        runtime_checkpoint(task_context)?;
        let (projected, allocation) = input.into_parts();
        if projected.properties.get("id") == Some(id) {
            matched = Some((
                NodeRecord {
                    id: projected.id,
                    labels: projected.labels,
                    properties: projected.properties,
                },
                Some(allocation),
            ));
            Ok(ScanControl::Stop)
        } else {
            Ok(ScanControl::Continue)
        }
    };
    store.visit_projected_nodes_with_allocation(
        label_id,
        &required_props,
        &mut hawdb_storage_contracts::read_view::ControlledGraphReadAllocator::new(
            &mut admit,
            task_context,
        ),
        &mut visit,
    )?;
    Ok(matched)
}

pub struct ShortestPathSearch<'a> {
    pub source: NodeId,
    pub target: NodeId,
    pub rel_type_id: Option<RelTypeId>,
    pub direction: RelationshipDirection,
    pub min_hops: usize,
    pub max_hops: usize,
    pub path_node_visibility_filter: Option<&'a PropertyFilter>,
}

pub fn all_shortest_paths(
    store: &dyn GraphExecutionRead,
    search: ShortestPathSearch<'_>,
    memory_budget: NonZeroUsize,
    result_limit: usize,
    memory_account: QueryMemoryAccount,
    task_context: Option<&RuntimeTaskContext>,
    observer: &dyn ExecutionObserver,
) -> Result<(Vec<Vec<NodeId>>, usize, usize)> {
    let result = search_shortest_paths(
        store,
        search,
        memory_budget,
        result_limit,
        memory_account,
        task_context,
        observer,
    )?;
    Ok((
        result.paths,
        result.tracker.peak_bytes,
        result.visited_paths,
    ))
}

fn shortest_path_binding(
    store: &dyn GraphExecutionRead,
    path: &[NodeId],
    returns: &[ShortestPathProjection],
    tracker: &mut OperatorMemoryTracker,
    account: &QueryMemoryAccount,
    task_context: Option<&RuntimeTaskContext>,
) -> Result<Binding> {
    let mut values = BTreeMap::new();
    for projection in returns {
        runtime_checkpoint(task_context)?;
        tracker.try_charge(
            projection
                .name
                .len()
                .saturating_add(std::mem::size_of::<usize>() * 6),
        )?;
        let value = match &projection.expression {
            ShortestPathProjectionExpression::NodePropertyList { property } => {
                tracker.try_charge(
                    std::mem::size_of::<Vec<Value>>()
                        .saturating_add(path.len().saturating_mul(std::mem::size_of::<Value>())),
                )?;
                let mut result = Vec::with_capacity(path.len());
                let mut required_prop = BTreeSet::new();
                required_prop.insert(property.clone());
                for node_id in path {
                    runtime_checkpoint(task_context)?;
                    match projected_node_scoped(
                        store,
                        *node_id,
                        None,
                        &required_prop,
                        &mut |bytes| {
                            crate::store::admit_graph_read_lease(account, task_context, bytes)
                                .map(Some)
                        },
                        task_context,
                    )? {
                        Some(node) => {
                            let value = node.properties.get(property).unwrap_or(&Value::Null);
                            tracker.try_charge(
                                value_memory_bytes(value)
                                    .saturating_sub(std::mem::size_of::<Value>()),
                            )?;
                            result.push(value.clone());
                        }
                        None => result.push(Value::Null),
                    }
                }
                Value::List(result)
            }
            ShortestPathProjectionExpression::Length => {
                let value = Value::Int(path.len() as i64 - 1);
                tracker.try_charge(value_payload_bytes(&value))?;
                value
            }
        };
        values.insert(projection.name.clone(), value);
    }
    Ok(Binding {
        values,
        nodes: BTreeMap::new().into(),
        relationships: BTreeMap::new().into(),
    })
}

#[derive(Clone, Copy)]
pub struct OneHopRelationshipSpec<'a> {
    pub source: NodeId,
    pub rel_type_id: Option<RelTypeId>,
    pub target_label_ids: Option<&'a [LabelId]>,
    pub rel_properties: &'a BTreeMap<String, Value>,
    pub relationship_scan_filter: Option<&'a PropertyFilter>,
    pub direction: RelationshipDirection,
}

pub fn visit_one_hop_relationships_with_budget(
    store: &dyn GraphExecutionRead,
    spec: OneHopRelationshipSpec<'_>,
    memory: AdjacencyReadMemory<'_>,
    observer: &dyn ExecutionObserver,
    consumer: &mut dyn FnMut(RelRecord, NodeRecord) -> Result<ScanControl>,
) -> Result<ScanControl> {
    visit_one_hop_relationships_with_context(store, spec, memory, observer, None, consumer)
}

#[derive(Clone, Copy, Default)]
pub(crate) struct OneHopProjection<'a> {
    pub(crate) target_properties: Option<&'a BTreeSet<String>>,
    pub(crate) rel_properties: Option<&'a BTreeSet<String>>,
}

pub(crate) fn visit_one_hop_relationships_with_context(
    store: &dyn GraphExecutionRead,
    spec: OneHopRelationshipSpec<'_>,
    memory: AdjacencyReadMemory<'_>,
    observer: &dyn ExecutionObserver,
    task_context: Option<&hawdb_core::RuntimeTaskContext>,
    consumer: &mut dyn FnMut(RelRecord, NodeRecord) -> Result<ScanControl>,
) -> Result<ScanControl> {
    visit_one_hop_relationships_selected(
        store,
        spec,
        memory,
        observer,
        task_context,
        OneHopProjection::default(),
        consumer,
    )
}

pub(crate) fn visit_one_hop_relationships_projected(
    store: &dyn GraphExecutionRead,
    spec: OneHopRelationshipSpec<'_>,
    memory: AdjacencyReadMemory<'_>,
    observer: &dyn ExecutionObserver,
    task_context: Option<&hawdb_core::RuntimeTaskContext>,
    projection: OneHopProjection<'_>,
    consumer: &mut dyn FnMut(RelRecord, NodeRecord) -> Result<ScanControl>,
) -> Result<ScanControl> {
    visit_one_hop_relationships_selected(
        store,
        spec,
        memory,
        observer,
        task_context,
        projection,
        consumer,
    )
}

/// Visits the relationship id and the neighbor of every one-hop match of an
/// anonymous relationship pattern without property constraints, in the order
/// of [`visit_one_hop_relationships_with_context`]. No relationship or node
/// record is read; an undirected self-loop is visited once.
pub(crate) fn visit_one_hop_adjacency_entries(
    store: &dyn GraphExecutionRead,
    source: NodeId,
    rel_type_id: Option<RelTypeId>,
    direction: RelationshipDirection,
    memory: AdjacencyReadMemory<'_>,
    task_context: Option<&RuntimeTaskContext>,
    consumer: &mut dyn FnMut(RelId, NodeId) -> Result<ScanControl>,
) -> Result<ScanControl> {
    let mut visit_direction = |adjacency_direction: AdjacencyDirection,
                               skip_undirected_self_loops: bool|
     -> Result<ScanControl> {
        store.visit_ordered_adjacency_entries_with_allocation(
            (source, rel_type_id, adjacency_direction),
            memory,
            &mut hawdb_storage_contracts::read_view::ControlledGraphReadAllocator::new(
                &mut |bytes| memory.admit_node(bytes, 0, task_context).map(Some),
                task_context,
            ),
            &mut |entry| {
                crate::pipeline::runtime_checkpoint(task_context)?;
                if skip_undirected_self_loops && entry.neighbor_id == source {
                    return Ok(ScanControl::Continue);
                }
                consumer(entry.relationship_id, entry.neighbor_id)
            },
        )
    };
    match direction {
        RelationshipDirection::Outgoing => visit_direction(AdjacencyDirection::Outgoing, false),
        RelationshipDirection::Incoming => visit_direction(AdjacencyDirection::Incoming, false),
        RelationshipDirection::Undirected => {
            if visit_direction(AdjacencyDirection::Outgoing, false)? == ScanControl::Stop {
                return Ok(ScanControl::Stop);
            }
            visit_direction(AdjacencyDirection::Incoming, true)
        }
    }
}

/// Reads one node's identity, labels and `properties`, returning the raw stack
/// `QueryMemoryLease` so callers that hold admission across a synchronous scope
/// avoid boxing `QueryGraphReadAllocation` and cloning `RuntimeTaskContext`.
pub(crate) fn projected_node_with_lease(
    store: &dyn GraphExecutionRead,
    id: NodeId,
    label_ids: Option<&[LabelId]>,
    properties: &BTreeSet<String>,
    admit: &mut dyn FnMut(usize) -> Result<Option<crate::QueryMemoryLease>>,
    task_context: Option<&RuntimeTaskContext>,
) -> Result<Option<(NodeRecord, Option<crate::QueryMemoryLease>)>> {
    if let Some(task) = task_context {
        task.charge_work(1)?;
    }
    let mut admitted = false;
    let mut lease = None;
    let Some(node) =
        store.projected_node_owned_admitted(id, label_ids, properties, &mut |bytes| {
            lease = admit(bytes)?;
            admitted = true;
            Ok(())
        })?
    else {
        return Ok(None);
    };
    if !admitted {
        return Err(HawDBError::Execution(
            "projected node read returned a record without admission".into(),
        ));
    }
    Ok(Some((
        NodeRecord {
            id: node.id,
            labels: node.labels,
            properties: node.properties,
        },
        lease,
    )))
}

/// Like [`projected_node_with_lease`], holding any query-ledger lease on
/// the stack for the duration of the read so callers that do not retain the
/// allocation avoid boxing `QueryGraphReadAllocation` and cloning `RuntimeTaskContext`.
pub(crate) fn projected_node_scoped(
    store: &dyn GraphExecutionRead,
    id: NodeId,
    label_ids: Option<&[LabelId]>,
    properties: &BTreeSet<String>,
    admit: &mut dyn FnMut(usize) -> Result<Option<crate::QueryMemoryLease>>,
    task_context: Option<&RuntimeTaskContext>,
) -> Result<Option<NodeRecord>> {
    projected_node_with_lease(store, id, label_ids, properties, admit, task_context)
        .map(|node| node.map(|(node, _lease)| node))
}

fn visit_one_hop_relationships_selected(
    store: &dyn GraphExecutionRead,
    spec: OneHopRelationshipSpec<'_>,
    memory: AdjacencyReadMemory<'_>,
    observer: &dyn ExecutionObserver,
    task_context: Option<&RuntimeTaskContext>,
    projection: OneHopProjection<'_>,
    consumer: &mut dyn FnMut(RelRecord, NodeRecord) -> Result<ScanControl>,
) -> Result<ScanControl> {
    let target_properties = projection.target_properties;
    let rel_properties_projected = projection.rel_properties;
    let relationship_filter = combine_property_filters(
        property_filter_from_properties(spec.rel_properties),
        spec.relationship_scan_filter.cloned(),
    );
    let mut admit_relationship = |mut relationship: RelRecord| -> Result<ScanControl> {
        let Some(target_id) =
            relationship_target_for_source_direction(&relationship, spec.source, spec.direction)
        else {
            return Ok(ScanControl::Continue);
        };
        if !relationship_properties_match(&relationship, spec.rel_properties)
            || relationship_filter.as_ref().is_some_and(|filter| {
                !property_filter_matches_values(filter, relationship.id.0, &relationship.properties)
            })
        {
            return Ok(ScanControl::Continue);
        }
        if let Some(rel_props) = rel_properties_projected {
            relationship
                .properties
                .retain(|name, _| rel_props.contains(name));
        }
        if let Some(properties) = target_properties {
            let related_bytes = relationship_memory_bytes(&relationship);
            let target = projected_node_with_lease(
                store,
                target_id,
                spec.target_label_ids,
                properties,
                &mut |bytes| memory.admit_node_lease(bytes, related_bytes, task_context),
                task_context,
            )?;
            return match target {
                Some((target, _lease)) => consumer(relationship, target),
                None => Ok(ScanControl::Continue),
            };
        }
        let mut admit_node = |bytes| {
            memory
                .admit_scoped_node_lease(
                    bytes,
                    relationship_memory_bytes(&relationship),
                    task_context,
                )
                .map(Some)
        };
        match store.node_with_lease(
            target_id,
            spec.target_label_ids,
            task_context,
            &mut admit_node,
        )? {
            crate::store::ScopedNodeRead::Node(target, _lease) => consumer(relationship, target),
            crate::store::ScopedNodeRead::Missing => Ok(ScanControl::Continue),
            crate::store::ScopedNodeRead::Stopped => Ok(ScanControl::Stop),
        }
    };
    let mut visit_direction = |adjacency_direction: AdjacencyDirection,
                               skip_undirected_self_loops: bool|
     -> Result<ScanControl> {
        let mut visit = |relationship: RelRecord| {
            crate::pipeline::runtime_checkpoint(task_context)?;
            if skip_undirected_self_loops
                && relationship.source == spec.source
                && relationship.target == spec.source
            {
                return Ok(ScanControl::Continue);
            }
            admit_relationship(relationship)
        };
        let mut admit = |bytes| {
            memory
                .admit_scoped_node_lease(bytes, 0, task_context)
                .map(Some)
        };
        if let Some(filter) = relationship_filter.as_ref() {
            let mut admit_retained = |bytes| {
                memory
                    .admit_retained_scoped_node_lease(bytes, 0, task_context)
                    .map(Some)
            };
            let (control, report) = store.visit_filtered_ordered_relationships_with_lease(
                crate::store::FilteredOrderedRelationshipRead {
                    adjacency: (spec.source, spec.rel_type_id, adjacency_direction),
                    filter,
                    required_properties: rel_properties_projected,
                    memory,
                },
                task_context,
                &mut admit,
                &mut admit_retained,
                &mut visit,
            )?;
            if let Some(report) = report {
                observer.record_scan_pruning_report(report);
            }
            Ok(control)
        } else if let Some(rel_props) = rel_properties_projected {
            store.visit_ordered_projected_relationships_with_lease(
                (spec.source, spec.rel_type_id, adjacency_direction),
                rel_props,
                memory,
                task_context,
                &mut admit,
                &mut visit,
            )
        } else {
            store.visit_ordered_adjacent_relationships_with_lease(
                (spec.source, spec.rel_type_id, adjacency_direction),
                memory,
                task_context,
                &mut admit,
                &mut visit,
            )
        }
    };
    match spec.direction {
        RelationshipDirection::Outgoing => visit_direction(AdjacencyDirection::Outgoing, false),
        RelationshipDirection::Incoming => visit_direction(AdjacencyDirection::Incoming, false),
        RelationshipDirection::Undirected => {
            if visit_direction(AdjacencyDirection::Outgoing, false)? == ScanControl::Stop {
                return Ok(ScanControl::Stop);
            }
            visit_direction(AdjacencyDirection::Incoming, true)
        }
    }
}

/// One one-hop expansion from a bound source, as
/// [`visit_one_hop_relationship_records`] reads it.
#[derive(Clone, Copy)]
pub(crate) struct OneHopRecordSpec<'a> {
    pub source: NodeId,
    pub rel_type_id: Option<RelTypeId>,
    pub direction: RelationshipDirection,
    /// Pattern property constraints of the relationship.
    pub rel_properties: &'a BTreeMap<String, Value>,
    /// The properties each record keeps beside its endpoints and type; all
    /// of them when `None`. It must include the keys of `rel_properties`.
    pub projection: Option<&'a BTreeSet<String>>,
}

/// Visits every relationship of a one-hop expansion that satisfies its
/// pattern properties, with the id of the node at its other end, in the
/// order of [`visit_one_hop_relationships_with_context`]. The other node is
/// not read, so a caller can reject the relationship before paying for it.
/// An undirected self-loop is visited once.
pub(crate) fn visit_one_hop_relationship_records(
    store: &dyn GraphExecutionRead,
    spec: OneHopRecordSpec<'_>,
    memory: AdjacencyReadMemory<'_>,
    observer: &dyn ExecutionObserver,
    task_context: Option<&RuntimeTaskContext>,
    consumer: &mut dyn FnMut(RelRecord, NodeId) -> Result<ScanControl>,
) -> Result<ScanControl> {
    visit_one_hop_relationship_records_filtered(
        store,
        spec,
        memory,
        observer,
        task_context,
        &mut |_, _| Ok(true),
        consumer,
    )
}

/// Like [`visit_one_hop_relationship_records`], but invokes `pre_filter` on
/// each borrowed resident `&RelRecord` (after self-loop, direction, and
/// `spec.rel_properties` checks) before projecting and cloning properties.
pub(crate) fn visit_one_hop_relationship_records_filtered(
    store: &dyn GraphExecutionRead,
    spec: OneHopRecordSpec<'_>,
    memory: AdjacencyReadMemory<'_>,
    observer: &dyn ExecutionObserver,
    task_context: Option<&RuntimeTaskContext>,
    pre_filter: &mut dyn FnMut(&RelRecord, NodeId) -> Result<bool>,
    consumer: &mut dyn FnMut(RelRecord, NodeId) -> Result<ScanControl>,
) -> Result<ScanControl> {
    let relationship_filter = property_filter_from_properties(spec.rel_properties);
    let mut visit_direction = |adjacency_direction: AdjacencyDirection,
                               skip_undirected_self_loops: bool|
     -> Result<ScanControl> {
        let selection = (spec.source, spec.rel_type_id, adjacency_direction);
        let mut accept_borrowed = |relationship: &RelRecord| -> Result<bool> {
            crate::pipeline::runtime_checkpoint(task_context)?;
            if skip_undirected_self_loops
                && relationship.source == spec.source
                && relationship.target == spec.source
            {
                return Ok(false);
            }
            let Some(target_id) =
                relationship_target_for_source_direction(relationship, spec.source, spec.direction)
            else {
                return Ok(false);
            };
            if !relationship_properties_match(relationship, spec.rel_properties) {
                return Ok(false);
            }
            pre_filter(relationship, target_id)
        };
        let mut visit_record = |mut relationship: RelRecord| -> Result<ScanControl> {
            let Some(target_id) = relationship_target_for_source_direction(
                &relationship,
                spec.source,
                spec.direction,
            ) else {
                return Ok(ScanControl::Continue);
            };
            if let Some(projection) = spec.projection {
                // A filtered read returns whole records; give every read the
                // same shape.
                relationship
                    .properties
                    .retain(|name, _| projection.contains(name));
            }
            consumer(relationship, target_id)
        };
        if relationship_filter.is_none()
            && let Some(projection) = spec.projection
        {
            return store.visit_ordered_projected_relationships_filtered_with_lease(
                crate::store::OrderedProjectedRelationshipRead {
                    adjacency: selection,
                    required_properties: projection,
                    memory,
                },
                task_context,
                &mut |bytes| {
                    memory
                        .admit_scoped_node_lease(bytes, 0, task_context)
                        .map(Some)
                },
                &mut accept_borrowed,
                &mut visit_record,
            );
        }
        let mut visit = |input: hawdb_storage_contracts::read_view::AdmittedRelationshipRecord| {
            let (relationship, _allocation) = input.into_parts();
            if !accept_borrowed(&relationship)? {
                return Ok(ScanControl::Continue);
            }
            visit_record(relationship)
        };
        let mut admit = |bytes| memory.admit_node(bytes, 0, task_context).map(Some);
        let mut allocator = hawdb_storage_contracts::read_view::ControlledGraphReadAllocator::new(
            &mut admit,
            task_context,
        );
        if let Some(filter) = relationship_filter.as_ref() {
            let (control, report) = if let Some(projection) = spec.projection {
                store.visit_filtered_ordered_relationships_projected_with_allocation(
                    selection,
                    filter,
                    projection,
                    memory,
                    &mut allocator,
                    &mut visit,
                )?
            } else {
                store.visit_filtered_ordered_relationships_with_allocation(
                    selection,
                    filter,
                    memory,
                    &mut allocator,
                    &mut visit,
                )?
            };
            if let Some(report) = report {
                observer.record_scan_pruning_report(report);
            }
            Ok(control)
        } else {
            store.visit_ordered_adjacent_relationships_with_allocation(
                spec.source,
                spec.rel_type_id,
                adjacency_direction,
                memory,
                &mut allocator,
                &mut visit,
            )
        }
    };
    match spec.direction {
        RelationshipDirection::Outgoing => visit_direction(AdjacencyDirection::Outgoing, false),
        RelationshipDirection::Incoming => visit_direction(AdjacencyDirection::Incoming, false),
        RelationshipDirection::Undirected => {
            if visit_direction(AdjacencyDirection::Outgoing, false)? == ScanControl::Stop {
                return Ok(ScanControl::Stop);
            }
            visit_direction(AdjacencyDirection::Incoming, true)
        }
    }
}

const MAX_STREAMING_EXPAND_RECURSION_DEPTH: usize = 256;

/// `max_hops` of an unbounded variable-length pattern (`*`, `*n..`). Its
/// trails stay finite because no trail repeats a relationship, but they are
/// enumerated depth-first, so a trail that would grow past
/// [`MAX_STREAMING_EXPAND_RECURSION_DEPTH`] hops is refused instead of being
/// truncated (#1489). The refusal is conservative: it fires on the first
/// eligible relationship beyond the limit, before that relationship's target
/// is checked against the pattern's labels. On dense cyclic graphs the number
/// of trails within the limit can grow exponentially, exactly as for an
/// explicit `*1..256`; cancellation and the query memory budget bound it.
pub const UNBOUNDED_EXPAND_MAX_HOPS: usize = usize::MAX;

/// Receives a trail endpoint, its hop count and the trail's relationships.
pub(crate) type TrailConsumer<'a> =
    dyn FnMut(NodeRecord, usize, &[RelId]) -> Result<ScanControl> + 'a;

/// Configuration for filtered or relationship-list-materializing bounded
/// trail traversal.
pub(crate) struct FilteredTrailOptions<'a> {
    pub excluded: &'a BTreeSet<RelId>,
    pub target_properties: Option<&'a BTreeSet<String>>,
    pub rel_properties: &'a BTreeMap<String, Value>,
    pub rel_projection: Option<&'a BTreeSet<String>>,
    pub materialize_relationships: bool,
    pub materialize_path: bool,
    pub source_node: Option<&'a NodeRecord>,
    pub observer: &'a dyn ExecutionObserver,
}

/// Hooks called during a filtered or materializing bounded trail search.
pub(crate) trait FilteredTrailHooks {
    /// Returns `Some(rel)` to accept the hop, or `None` to prune it before
    /// target hydration and recursion.
    fn accept_hop(&mut self, relationship: RelRecord) -> Result<Option<RelRecord>>;
    /// Receives a matched endpoint (or `None` when `materialize_path` is true,
    /// in which case `path_nodes.last()` is the endpoint), hop count, trail
    /// `RelId`s, (when `materialize_relationships || materialize_path`) the
    /// trail's `RelRecord`s, and (only when `materialize_path`) a borrowed
    /// slice of the contiguous node sequence including source and target.
    fn on_match(
        &mut self,
        target: Option<NodeRecord>,
        hop: usize,
        trail: &[RelId],
        records: &[RelRecord],
        path_nodes: &[NodeRecord],
    ) -> Result<ScanControl>;
}

#[derive(Clone, Copy)]
pub struct BoundedExpandSpec<'a> {
    pub source: NodeId,
    pub rel_type_id: RelTypeId,
    pub direction: RelationshipDirection,
    pub target_label_ids: Option<&'a [LabelId]>,
    pub min_hops: usize,
    pub max_hops: usize,
}

/// Visits the endpoints of every relationship trail of `min_hops..=max_hops`
/// hops from `spec.source`. A trail never repeats a relationship
/// (openCypher relationship isomorphism), so cycles and self-loops yield each
/// distinct trail once.
pub fn visit_bounded_expand_targets(
    store: &dyn GraphExecutionRead,
    spec: BoundedExpandSpec<'_>,
    memory: AdjacencyReadMemory<'_>,
    task_context: Option<&RuntimeTaskContext>,
    consumer: &mut dyn FnMut(NodeRecord, usize) -> Result<ScanControl>,
) -> Result<ScanControl> {
    visit_bounded_expand_targets_projected(store, spec, None, memory, task_context, consumer)
}

const TARGET_NODE_CACHE_LIMIT: usize = 1024;
/// Cap strong-retained target records at one quarter of the active working-memory
/// budget so traversal and downstream operators retain headroom.
const TARGET_NODE_CACHE_BUDGET_DIVISOR: usize = 4;

enum CachedTargetNode {
    Strong(Arc<NodeRecord>),
    Weak(Weak<NodeRecord>),
}

impl CachedTargetNode {
    fn upgrade(&self) -> Option<Arc<NodeRecord>> {
        match self {
            Self::Strong(node) => Some(Arc::clone(node)),
            Self::Weak(weak) => weak.upgrade(),
        }
    }
}

fn strong_target_entry_bytes(node: &NodeRecord) -> usize {
    // Charge the record payload, ArcInner refcounts, and a conservative 2x slot
    // allowance for HashMap control bytes and load-factor slack.
    node_memory_bytes(node)
        .saturating_add(2 * std::mem::size_of::<usize>())
        .saturating_add(std::mem::size_of::<(NodeId, CachedTargetNode)>().saturating_mul(2))
}

fn strong_target_cache_cap(
    account: &crate::QueryMemoryAccount,
    memory_budget_bytes: usize,
    task_context: Option<&RuntimeTaskContext>,
) -> usize {
    let hard_budget = memory_budget_bytes.min(account.budget_bytes().get());
    let effective_budget = match task_context {
        Some(task) => {
            let target = task.working_memory_target(hard_budget as u64);
            usize::try_from(target)
                .unwrap_or(hard_budget)
                .min(hard_budget)
        }
        None => hard_budget,
    };
    effective_budget / TARGET_NODE_CACHE_BUDGET_DIVISOR
}

/// Bounded per-operator cache of expanded target records valid within one
/// immutable `GraphStore` snapshot and one fixed property projection.
///
/// Entries are retained strongly under one shared [`crate::QueryMemoryLease`]
/// only when `TARGET_NODE_CACHE_LIMIT`, the active `QueryMemoryAccount`, and
/// the elastic `working_memory_target` cap permit reserving the full record
/// plus map-entry overhead. Whenever memory is tight, elastic pressure lowers
/// the target, or no account is attached, entries silently degrade to
/// `Weak<NodeRecord>` so caching never fails a query or leaves unbudgeted
/// payloads behind.
#[derive(Default)]
pub(crate) struct TargetNodeCache {
    entries: Option<HashMap<NodeId, CachedTargetNode>>,
    strong_lease: Option<crate::QueryMemoryLease>,
}

impl TargetNodeCache {
    fn strong_bytes(&self) -> usize {
        self.strong_lease
            .as_ref()
            .map_or(0, crate::QueryMemoryLease::bytes)
    }

    pub(crate) fn get(&mut self, id: NodeId) -> Option<Arc<NodeRecord>> {
        let map = self.entries.as_mut()?;
        // Keep expired Weak slots as zero-byte seen-once markers so a second
        // visit can promote them to Strong while 0-revisit scans avoid ledger
        // reservations altogether.
        map.get(&id).and_then(CachedTargetNode::upgrade)
    }

    fn demote_strong_to_weak(&mut self) {
        if self.strong_lease.is_none() {
            return;
        }
        if let Some(map) = self.entries.as_mut() {
            for entry in map.values_mut() {
                if let CachedTargetNode::Strong(node) = entry {
                    let weak = Arc::downgrade(node);
                    *entry = CachedTargetNode::Weak(weak);
                }
            }
        }
        self.strong_lease = None;
    }

    fn demote_if_over_budget(
        &mut self,
        memory: AdjacencyReadMemory<'_>,
        task_context: Option<&RuntimeTaskContext>,
    ) {
        let current_strong = self.strong_bytes();
        if current_strong == 0 {
            return;
        }
        let Some(account) = memory.account else {
            self.demote_strong_to_weak();
            return;
        };
        let cap = strong_target_cache_cap(account, memory.budget_bytes, task_context);
        if current_strong > cap
            || self
                .strong_lease
                .as_ref()
                .is_some_and(|lease| !lease.belongs_to(account))
        {
            self.demote_strong_to_weak();
        }
    }

    #[cfg(test)]
    pub(crate) fn insert(&mut self, node: &Arc<NodeRecord>) {
        self.insert_with_memory(
            node,
            AdjacencyReadMemory {
                budget_bytes: 0,
                account: None,
            },
            None,
        );
    }

    pub(crate) fn insert_with_memory(
        &mut self,
        node: &Arc<NodeRecord>,
        memory: AdjacencyReadMemory<'_>,
        task_context: Option<&RuntimeTaskContext>,
    ) {
        let mut seen_before = false;
        let mut at_cap = false;
        if let Some(map) = self.entries.as_ref() {
            match map.get(&node.id) {
                Some(CachedTargetNode::Strong(_)) => return,
                Some(CachedTargetNode::Weak(_)) => seen_before = true,
                None if map.len() >= TARGET_NODE_CACHE_LIMIT => at_cap = true,
                None => {}
            }
        }
        if at_cap {
            if self.strong_lease.is_some() && task_context.is_some() {
                self.demote_if_over_budget(memory, task_context);
            }
            return;
        }
        let mut new_entry = CachedTargetNode::Weak(Arc::downgrade(node));
        if seen_before {
            if let Some(account) = memory.account {
                let cap = strong_target_cache_cap(account, memory.budget_bytes, task_context);
                if self.strong_bytes() > cap
                    || self
                        .strong_lease
                        .as_ref()
                        .is_some_and(|lease| !lease.belongs_to(account))
                {
                    self.demote_strong_to_weak();
                }
                let entry_bytes = strong_target_entry_bytes(node.as_ref());
                // Keep at least `entry_bytes` of free headroom for the next read.
                if self.strong_bytes().saturating_add(entry_bytes) <= cap
                    && account.available_bytes() >= entry_bytes.saturating_mul(2)
                {
                    let reserved = match self.strong_lease.as_mut() {
                        Some(lease) => lease.grow(entry_bytes).is_ok(),
                        None => match account.reserve(entry_bytes) {
                            Ok(lease) => {
                                self.strong_lease = Some(lease);
                                true
                            }
                            Err(_) => false,
                        },
                    };
                    if reserved {
                        new_entry = CachedTargetNode::Strong(Arc::clone(node));
                    }
                }
            }
        } else if self.strong_lease.is_some() && task_context.is_some() {
            self.demote_if_over_budget(memory, task_context);
        }
        self.entries
            .get_or_insert_with(HashMap::new)
            .insert(node.id, new_entry);
    }
}

pub(crate) fn visit_bounded_expand_target_arcs_projected(
    store: &dyn GraphExecutionRead,
    spec: BoundedExpandSpec<'_>,
    target_properties: Option<&BTreeSet<String>>,
    target_cache: &mut TargetNodeCache,
    memory: AdjacencyReadMemory<'_>,
    task_context: Option<&RuntimeTaskContext>,
    consumer: &mut dyn FnMut(Arc<NodeRecord>, usize) -> Result<ScanControl>,
) -> Result<ScanControl> {
    let mut resolved = ResolvedBoundedExpandSpec::typed(spec, None);
    resolved.target_properties = target_properties;
    target_cache.demote_if_over_budget(memory, task_context);
    visit_bounded_expand_inner(
        store,
        resolved,
        memory,
        task_context,
        TargetOutput::Shared(target_cache, consumer),
    )
}

pub(crate) fn visit_bounded_expand_targets_projected(
    store: &dyn GraphExecutionRead,
    spec: BoundedExpandSpec<'_>,
    target_properties: Option<&BTreeSet<String>>,
    memory: AdjacencyReadMemory<'_>,
    task_context: Option<&RuntimeTaskContext>,
    consumer: &mut dyn FnMut(NodeRecord, usize) -> Result<ScanControl>,
) -> Result<ScanControl> {
    let mut resolved = ResolvedBoundedExpandSpec::typed(spec, None);
    resolved.target_properties = target_properties;
    visit_bounded_expand_inner(
        store,
        resolved,
        memory,
        task_context,
        TargetOutput::Owned(&mut |node, hop, _| consumer(node, hop)),
    )
}

/// A bounded trail search over relationships of any of `rel_type_ids`; one
/// trail may mix them. Empty `rel_type_ids` follows no relationship, so only
/// a zero-hop trail can match.
#[derive(Clone, Copy)]
pub(crate) struct BoundedTrailSpec<'a> {
    pub source: NodeId,
    pub rel_type_ids: &'a [RelTypeId],
    pub direction: RelationshipDirection,
    pub target_label_ids: Option<&'a [LabelId]>,
    pub min_hops: usize,
    pub max_hops: usize,
}

/// Like [`visit_bounded_expand_targets`], but over a set of relationship
/// types, also excluding relationships already bound by the enclosing pattern
/// and reporting each trail's relationships so the caller can keep the whole
/// match isomorphic. Given `target_properties`, it reads only each endpoint's
/// identity, labels and those properties.
pub(crate) fn visit_bounded_expand_trails(
    store: &dyn GraphExecutionRead,
    spec: BoundedTrailSpec<'_>,
    excluded: &BTreeSet<RelId>,
    target_properties: Option<&BTreeSet<String>>,
    memory: AdjacencyReadMemory<'_>,
    task_context: Option<&RuntimeTaskContext>,
    consumer: &mut TrailConsumer<'_>,
) -> Result<ScanControl> {
    visit_bounded_expand_inner(
        store,
        ResolvedBoundedExpandSpec {
            source: spec.source,
            rel_type_ids: TrailTypes::Set(spec.rel_type_ids),
            direction: spec.direction,
            target_label_ids: spec.target_label_ids,
            min_hops: spec.min_hops,
            max_hops: spec.max_hops,
            excluded: Some(excluded),
            target_properties,
        },
        memory,
        task_context,
        TargetOutput::Owned(consumer),
    )
}

/// The relationship types a bounded trail follows. Neither variant is a
/// wildcard: an empty set follows nothing.
#[derive(Clone, Copy)]
enum TrailTypes<'a> {
    One(RelTypeId),
    Set(&'a [RelTypeId]),
}

impl TrailTypes<'_> {
    fn as_slice(&self) -> &[RelTypeId] {
        match self {
            Self::One(id) => std::slice::from_ref(id),
            Self::Set(ids) => ids,
        }
    }
}

#[derive(Clone, Copy)]
struct ResolvedBoundedExpandSpec<'a> {
    source: NodeId,
    rel_type_ids: TrailTypes<'a>,
    direction: RelationshipDirection,
    target_label_ids: Option<&'a [LabelId]>,
    min_hops: usize,
    max_hops: usize,
    excluded: Option<&'a BTreeSet<RelId>>,
    // None reads every endpoint property.
    target_properties: Option<&'a BTreeSet<String>>,
}

impl<'a> ResolvedBoundedExpandSpec<'a> {
    fn typed(spec: BoundedExpandSpec<'a>, excluded: Option<&'a BTreeSet<RelId>>) -> Self {
        Self {
            source: spec.source,
            rel_type_ids: TrailTypes::One(spec.rel_type_id),
            direction: spec.direction,
            target_label_ids: spec.target_label_ids,
            min_hops: spec.min_hops,
            max_hops: spec.max_hops,
            excluded,
            target_properties: None,
        }
    }
}

pub(crate) fn visit_zero_hop_expand_target(
    store: &dyn GraphExecutionRead,
    source: NodeId,
    target_label_ids: Option<&[LabelId]>,
    max_hops: usize,
    memory: AdjacencyReadMemory<'_>,
    task_context: Option<&RuntimeTaskContext>,
    consumer: &mut dyn FnMut(NodeRecord, usize) -> Result<ScanControl>,
) -> Result<ScanControl> {
    visit_bounded_expand_inner(
        store,
        ResolvedBoundedExpandSpec {
            source,
            rel_type_ids: TrailTypes::Set(&[]),
            direction: RelationshipDirection::Outgoing,
            target_label_ids,
            min_hops: 0,
            max_hops,
            excluded: None,
            target_properties: None,
        },
        memory,
        task_context,
        TargetOutput::Owned(&mut |node, hop, _| consumer(node, hop)),
    )
}

const INLINE_TRAIL_HOPS: usize = 8;

/// Stack-backed relationship-ID trail for bounded variable-length traversals.
/// Keeps up to `INLINE_TRAIL_HOPS` hops inline with zero heap allocation and
/// promotes smoothly to `Vec<RelId>` if `with_capacity` or `push` exceeds 8.
enum SmallTrail {
    Inline {
        items: [RelId; INLINE_TRAIL_HOPS],
        len: usize,
    },
    Heap(Vec<RelId>),
}

impl SmallTrail {
    fn with_capacity(capacity: usize) -> Self {
        if capacity <= INLINE_TRAIL_HOPS {
            Self::Inline {
                items: [RelId(0); INLINE_TRAIL_HOPS],
                len: 0,
            }
        } else {
            Self::Heap(Vec::with_capacity(capacity))
        }
    }

    #[inline]
    fn as_slice(&self) -> &[RelId] {
        match self {
            Self::Inline { items, len } => &items[..*len],
            Self::Heap(items) => items.as_slice(),
        }
    }

    #[inline]
    fn len(&self) -> usize {
        self.as_slice().len()
    }

    #[inline]
    fn contains(&self, rel_id: &RelId) -> bool {
        self.as_slice().contains(rel_id)
    }

    #[inline]
    fn push(&mut self, rel_id: RelId) {
        match self {
            Self::Inline { items, len } if *len < INLINE_TRAIL_HOPS => {
                items[*len] = rel_id;
                *len += 1;
            }
            Self::Inline { items, len } => {
                let mut promoted = Vec::with_capacity(INLINE_TRAIL_HOPS * 2);
                promoted.extend_from_slice(&items[..*len]);
                promoted.push(rel_id);
                *self = Self::Heap(promoted);
            }
            Self::Heap(items) => items.push(rel_id),
        }
    }

    #[inline]
    fn pop(&mut self) -> Option<RelId> {
        match self {
            Self::Inline { items, len } if *len > 0 => {
                *len -= 1;
                Some(items[*len])
            }
            Self::Inline { .. } => None,
            Self::Heap(items) => items.pop(),
        }
    }
}

enum TargetOutput<'a, 'b> {
    Owned(&'a mut TrailConsumer<'b>),
    Shared(
        &'a mut TargetNodeCache,
        &'a mut dyn FnMut(Arc<NodeRecord>, usize) -> Result<ScanControl>,
    ),
}

fn visit_bounded_expand_inner(
    store: &dyn GraphExecutionRead,
    spec: ResolvedBoundedExpandSpec<'_>,
    memory: AdjacencyReadMemory<'_>,
    task_context: Option<&RuntimeTaskContext>,
    output: TargetOutput<'_, '_>,
) -> Result<ScanControl> {
    let unbounded = spec.max_hops == UNBOUNDED_EXPAND_MAX_HOPS;
    if !unbounded && spec.max_hops > MAX_STREAMING_EXPAND_RECURSION_DEPTH {
        return Err(HawDBError::Execution(format!(
            "AdjacencyExpandExec max_hops {} exceeds streaming recursion limit {MAX_STREAMING_EXPAND_RECURSION_DEPTH}",
            spec.max_hops
        )));
    }
    let depth_limit = if unbounded {
        MAX_STREAMING_EXPAND_RECURSION_DEPTH
    } else {
        spec.max_hops
    };
    // Each depth holds a recursion frame plus one trail relationship id.
    let traversal_frame_bytes = std::mem::size_of::<(NodeId, usize, RelId)>();
    let traversal_state_bytes = depth_limit
        .saturating_add(1)
        .saturating_mul(traversal_frame_bytes);
    if traversal_state_bytes > memory.budget_bytes {
        return Err(HawDBError::Execution(format!(
            "AdjacencyExpandExec traversal frames use {traversal_state_bytes} bytes, exceeding blocking_operator_bytes {}",
            memory.budget_bytes
        )));
    }

    struct Trail<'a, 'b, 'c> {
        store: &'a dyn GraphExecutionRead,
        spec: ResolvedBoundedExpandSpec<'a>,
        memory: AdjacencyReadMemory<'a>,
        task_context: Option<&'a RuntimeTaskContext>,
        output: TargetOutput<'b, 'c>,
        relationships: SmallTrail,
        /// Set for an unbounded pattern: extending a trail of this many hops
        /// is refused, never skipped.
        unbounded_depth_limit: Option<usize>,
    }

    impl Trail<'_, '_, '_> {
        fn visit_depth(&mut self, current: NodeId) -> Result<ScanControl> {
            runtime_checkpoint(self.task_context)?;
            let depth = self.relationships.len();
            if depth >= self.spec.min_hops {
                let memory = self.memory;
                let task_context = self.task_context;
                if let TargetOutput::Shared(cache, consumer) = &mut self.output
                    && let Some(cached) = cache.get(current)
                {
                    if let Some(task) = task_context {
                        task.charge_work(1)?;
                    }
                    if consumer(cached, depth)? == ScanControl::Stop {
                        return Ok(ScanControl::Stop);
                    }
                    if depth == self.spec.max_hops {
                        return Ok(ScanControl::Continue);
                    }
                    let rel_type_ids = self.spec.rel_type_ids;
                    for &rel_type_id in rel_type_ids.as_slice() {
                        if self.visit_type(current, rel_type_id)? == ScanControl::Stop {
                            return Ok(ScanControl::Stop);
                        }
                    }
                    return Ok(ScanControl::Continue);
                }
                let emit = |output: &mut TargetOutput<'_, '_>,
                            node: NodeRecord,
                            depth: usize,
                            rels: &[RelId]|
                 -> Result<ScanControl> {
                    match output {
                        TargetOutput::Owned(consumer) => consumer(node, depth, rels),
                        TargetOutput::Shared(cache, consumer) => {
                            let arc = Arc::new(node);
                            cache.insert_with_memory(&arc, memory, task_context);
                            consumer(arc, depth)
                        }
                    }
                };
                if let Some(properties) = self.spec.target_properties {
                    if let Some(node) = projected_node_scoped(
                        self.store,
                        current,
                        self.spec.target_label_ids,
                        properties,
                        &mut |bytes| {
                            memory.admit_node_lease(
                                bytes,
                                std::mem::size_of::<usize>(),
                                task_context,
                            )
                        },
                        task_context,
                    )? && emit(&mut self.output, node, depth, self.relationships.as_slice())?
                        == ScanControl::Stop
                    {
                        return Ok(ScanControl::Stop);
                    }
                } else {
                    let mut admit_node = |bytes| {
                        memory
                            .admit_scoped_node_lease(
                                bytes,
                                std::mem::size_of::<usize>(),
                                task_context,
                            )
                            .map(Some)
                    };
                    match self.store.node_with_lease(
                        current,
                        self.spec.target_label_ids,
                        task_context,
                        &mut admit_node,
                    )? {
                        crate::store::ScopedNodeRead::Node(node, _lease) => {
                            if emit(&mut self.output, node, depth, self.relationships.as_slice())?
                                == ScanControl::Stop
                            {
                                return Ok(ScanControl::Stop);
                            }
                        }
                        crate::store::ScopedNodeRead::Missing => {}
                        crate::store::ScopedNodeRead::Stopped => return Ok(ScanControl::Stop),
                    }
                }
            }
            if depth == self.spec.max_hops {
                return Ok(ScanControl::Continue);
            }
            // A trail may mix the types; each hop reads every type in turn.
            let rel_type_ids = self.spec.rel_type_ids;
            for &rel_type_id in rel_type_ids.as_slice() {
                if self.visit_type(current, rel_type_id)? == ScanControl::Stop {
                    return Ok(ScanControl::Stop);
                }
            }
            Ok(ScanControl::Continue)
        }

        fn visit_type(&mut self, current: NodeId, rel_type_id: RelTypeId) -> Result<ScanControl> {
            match self.spec.direction {
                RelationshipDirection::Outgoing => {
                    self.visit_direction(current, rel_type_id, AdjacencyDirection::Outgoing, false)
                }
                RelationshipDirection::Incoming => {
                    self.visit_direction(current, rel_type_id, AdjacencyDirection::Incoming, false)
                }
                RelationshipDirection::Undirected => {
                    // A self-loop appears in both adjacency directions; like
                    // one-hop undirected matching, traverse it only once.
                    if self.visit_direction(
                        current,
                        rel_type_id,
                        AdjacencyDirection::Outgoing,
                        false,
                    )? == ScanControl::Stop
                    {
                        return Ok(ScanControl::Stop);
                    }
                    self.visit_direction(current, rel_type_id, AdjacencyDirection::Incoming, true)
                }
            }
        }

        fn visit_direction(
            &mut self,
            current: NodeId,
            rel_type_id: RelTypeId,
            direction: AdjacencyDirection,
            skip_self_loops: bool,
        ) -> Result<ScanControl> {
            let store = self.store;
            let memory = self.memory;
            let task_context = self.task_context;
            let mut visit = |entry: hawdb_storage_contracts::adjacency::OrderedAdjacencyEntry| {
                if (skip_self_loops && entry.neighbor_id == current)
                    || self.relationships.contains(&entry.relationship_id)
                    || self
                        .spec
                        .excluded
                        .is_some_and(|excluded| excluded.contains(&entry.relationship_id))
                {
                    return Ok(ScanControl::Continue);
                }
                if self
                    .unbounded_depth_limit
                    .is_some_and(|limit| self.relationships.len() == limit)
                {
                    return Err(HawDBError::Execution(format!(
                        "unbounded variable-length pattern has a trail longer than \
                         {MAX_STREAMING_EXPAND_RECURSION_DEPTH} relationships; give the \
                         pattern an upper bound"
                    )));
                }
                self.relationships.push(entry.relationship_id);
                let control = self.visit_depth(entry.neighbor_id);
                self.relationships.pop();
                control
            };
            // Variable-length trails only require `(neighbor_id, relationship_id)`
            // for isomorphism and traversal; avoid decoding full relationship
            // records at every intermediate hop (#2341).
            let mut admit = |bytes| memory.admit_node(bytes, 0, task_context).map(Some);
            let mut allocator =
                hawdb_storage_contracts::read_view::ControlledGraphReadAllocator::new(
                    &mut admit,
                    task_context,
                );
            store.visit_ordered_adjacency_entries_with_allocation(
                (current, Some(rel_type_id), direction),
                memory,
                &mut allocator,
                &mut visit,
            )
        }
    }

    Trail {
        store,
        spec,
        memory,
        task_context,
        output,
        relationships: SmallTrail::with_capacity(depth_limit),
        unbounded_depth_limit: unbounded.then_some(depth_limit),
    }
    .visit_depth(spec.source)
}

/// Like [`visit_bounded_expand_trails`], but reads each candidate hop record
/// via [`visit_one_hop_relationship_records`] so inline `WHERE` predicates and
/// `{props}` maps prune before target hydration and recursion. When
/// `options.materialize_relationships` is `false`, accepted `RelRecord`s are
/// dropped immediately before recursing so traversal state remains `O(depth)`.
pub(crate) fn visit_bounded_expand_filtered_trails(
    store: &dyn GraphExecutionRead,
    spec: BoundedTrailSpec<'_>,
    options: FilteredTrailOptions<'_>,
    memory: AdjacencyReadMemory<'_>,
    task_context: Option<&RuntimeTaskContext>,
    hooks: &mut impl FilteredTrailHooks,
) -> Result<ScanControl> {
    let unbounded = spec.max_hops == UNBOUNDED_EXPAND_MAX_HOPS;
    if !unbounded && spec.max_hops > MAX_STREAMING_EXPAND_RECURSION_DEPTH {
        return Err(HawDBError::Execution(format!(
            "AdjacencyExpandExec max_hops {} exceeds streaming recursion limit {MAX_STREAMING_EXPAND_RECURSION_DEPTH}",
            spec.max_hops
        )));
    }
    let depth_limit = if unbounded {
        MAX_STREAMING_EXPAND_RECURSION_DEPTH
    } else {
        spec.max_hops
    };
    let traversal_frame_bytes = std::mem::size_of::<(NodeId, usize, RelId)>();
    let traversal_state_bytes = depth_limit
        .saturating_add(1)
        .saturating_mul(traversal_frame_bytes);
    if traversal_state_bytes > memory.budget_bytes {
        return Err(HawDBError::Execution(format!(
            "AdjacencyExpandExec traversal frames use {traversal_state_bytes} bytes, exceeding blocking_operator_bytes {}",
            memory.budget_bytes
        )));
    }

    struct FilteredTrail<'a, 'b, H: FilteredTrailHooks> {
        store: &'a dyn GraphExecutionRead,
        spec: BoundedTrailSpec<'a>,
        options: FilteredTrailOptions<'a>,
        memory: AdjacencyReadMemory<'a>,
        task_context: Option<&'a RuntimeTaskContext>,
        hooks: &'b mut H,
        relationships: SmallTrail,
        records: Vec<RelRecord>,
        record_leases: Vec<crate::QueryMemoryLease>,
        /// Full DFS node-ID stack (`[source, n1, ..., n_depth]`).
        path_node_ids: Vec<NodeId>,
        /// Contiguous lazily-decoded prefix of `path_node_ids` (`len <= path_node_ids.len()`),
        /// extended on match and truncated on backtrack so `on_match` borrows directly
        /// without cloning prefix nodes (#2341).
        path_nodes: Vec<NodeRecord>,
        path_node_leases: Vec<crate::QueryMemoryLease>,
        unbounded_depth_limit: Option<usize>,
    }

    impl<H: FilteredTrailHooks> FilteredTrail<'_, '_, H> {
        fn materialize_path_and_match(
            &mut self,
            current: NodeId,
            depth: usize,
        ) -> Result<ScanControl> {
            let source_node = self
                .options
                .source_node
                .expect("materialized path traversal requires a source node");
            let memory = self.memory;
            let task_context = self.task_context;
            if depth == 0 {
                if !crate::predicate::node_matches_label_pattern(
                    source_node,
                    self.spec.target_label_ids,
                ) {
                    return Ok(ScanControl::Continue);
                }
                if self.path_nodes.is_empty() {
                    if let Some(account) = memory.account {
                        self.path_node_leases
                            .push(account.reserve(node_memory_bytes(source_node))?);
                    }
                    self.path_nodes.push(source_node.clone());
                }
                return self.hooks.on_match(
                    None,
                    0,
                    self.relationships.as_slice(),
                    &self.records,
                    &self.path_nodes,
                );
            }
            let path_len = self.path_node_ids.len();
            let last_idx = path_len - 1;
            if self.path_nodes.len() == path_len {
                if !crate::predicate::node_matches_label_pattern(
                    &self.path_nodes[last_idx],
                    self.spec.target_label_ids,
                ) {
                    return Ok(ScanControl::Continue);
                }
            } else {
                // Decode the endpoint first (with target_label_ids) so
                // non-matching endpoints never decode any intermediate prefix node.
                let (endpoint, endpoint_lease) = {
                    let mut admit_node = |bytes| {
                        memory
                            .admit_scoped_node_lease(
                                bytes,
                                std::mem::size_of::<usize>(),
                                task_context,
                            )
                            .map(Some)
                    };
                    match self.store.node_with_lease(
                        current,
                        self.spec.target_label_ids,
                        task_context,
                        &mut admit_node,
                    )? {
                        crate::store::ScopedNodeRead::Node(node, _lease) => {
                            let lease = match memory.account {
                                Some(account) => Some(account.reserve(node_memory_bytes(&node))?),
                                None => None,
                            };
                            (node, lease)
                        }
                        crate::store::ScopedNodeRead::Missing => return Ok(ScanControl::Continue),
                        crate::store::ScopedNodeRead::Stopped => return Ok(ScanControl::Stop),
                    }
                };
                // Lazily extend the contiguous decoded prefix and retain it on
                // the DFS stack until backtracking truncates past each depth (#2341).
                if self.path_nodes.is_empty() {
                    if let Some(account) = memory.account {
                        self.path_node_leases
                            .push(account.reserve(node_memory_bytes(source_node))?);
                    }
                    self.path_nodes.push(source_node.clone());
                }
                while self.path_nodes.len() < last_idx {
                    let node_id = self.path_node_ids[self.path_nodes.len()];
                    let mut admit_node = |bytes| {
                        memory
                            .admit_scoped_node_lease(
                                bytes,
                                std::mem::size_of::<usize>(),
                                task_context,
                            )
                            .map(Some)
                    };
                    match self.store.node_with_lease(
                        node_id,
                        None,
                        task_context,
                        &mut admit_node,
                    )? {
                        crate::store::ScopedNodeRead::Node(node, _lease) => {
                            if let Some(account) = memory.account {
                                self.path_node_leases
                                    .push(account.reserve(node_memory_bytes(&node))?);
                            }
                            self.path_nodes.push(node);
                        }
                        crate::store::ScopedNodeRead::Missing => return Ok(ScanControl::Continue),
                        crate::store::ScopedNodeRead::Stopped => return Ok(ScanControl::Stop),
                    }
                }
                if let Some(lease) = endpoint_lease {
                    self.path_node_leases.push(lease);
                }
                self.path_nodes.push(endpoint);
            }
            self.hooks.on_match(
                None,
                depth,
                self.relationships.as_slice(),
                &self.records,
                &self.path_nodes,
            )
        }

        fn visit_depth(&mut self, current: NodeId) -> Result<ScanControl> {
            runtime_checkpoint(self.task_context)?;
            let depth = self.relationships.len();
            if depth >= self.spec.min_hops {
                if self.options.materialize_path {
                    if self.materialize_path_and_match(current, depth)? == ScanControl::Stop {
                        return Ok(ScanControl::Stop);
                    }
                } else {
                    let memory = self.memory;
                    let task_context = self.task_context;
                    if let Some(properties) = self.options.target_properties {
                        if let Some(node) = projected_node_scoped(
                            self.store,
                            current,
                            self.spec.target_label_ids,
                            properties,
                            &mut |bytes| {
                                memory.admit_node_lease(
                                    bytes,
                                    std::mem::size_of::<usize>(),
                                    task_context,
                                )
                            },
                            task_context,
                        )? && self.hooks.on_match(
                            Some(node),
                            depth,
                            self.relationships.as_slice(),
                            &self.records,
                            &[],
                        )? == ScanControl::Stop
                        {
                            return Ok(ScanControl::Stop);
                        }
                    } else {
                        let mut admit_node = |bytes| {
                            memory
                                .admit_scoped_node_lease(
                                    bytes,
                                    std::mem::size_of::<usize>(),
                                    task_context,
                                )
                                .map(Some)
                        };
                        match self.store.node_with_lease(
                            current,
                            self.spec.target_label_ids,
                            task_context,
                            &mut admit_node,
                        )? {
                            crate::store::ScopedNodeRead::Node(node, _lease) => {
                                if self.hooks.on_match(
                                    Some(node),
                                    depth,
                                    self.relationships.as_slice(),
                                    &self.records,
                                    &[],
                                )? == ScanControl::Stop
                                {
                                    return Ok(ScanControl::Stop);
                                }
                            }
                            crate::store::ScopedNodeRead::Missing => {}
                            crate::store::ScopedNodeRead::Stopped => return Ok(ScanControl::Stop),
                        }
                    }
                }
            }
            if depth == self.spec.max_hops {
                return Ok(ScanControl::Continue);
            }
            let rel_type_ids = self.spec.rel_type_ids;
            for &rel_type_id in rel_type_ids {
                if self.visit_type(current, rel_type_id)? == ScanControl::Stop {
                    return Ok(ScanControl::Stop);
                }
            }
            Ok(ScanControl::Continue)
        }

        fn visit_type(&mut self, current: NodeId, rel_type_id: RelTypeId) -> Result<ScanControl> {
            visit_one_hop_relationship_records(
                self.store,
                OneHopRecordSpec {
                    source: current,
                    rel_type_id: Some(rel_type_id),
                    direction: self.spec.direction,
                    rel_properties: self.options.rel_properties,
                    projection: self.options.rel_projection,
                },
                self.memory,
                self.options.observer,
                self.task_context,
                &mut |relationship, neighbor_id| {
                    if self.relationships.contains(&relationship.id)
                        || self.options.excluded.contains(&relationship.id)
                    {
                        return Ok(ScanControl::Continue);
                    }
                    let Some(accepted) = self.hooks.accept_hop(relationship)? else {
                        return Ok(ScanControl::Continue);
                    };
                    if self
                        .unbounded_depth_limit
                        .is_some_and(|limit| self.relationships.len() == limit)
                    {
                        return Err(HawDBError::Execution(format!(
                            "unbounded variable-length pattern has a trail longer than \
                             {MAX_STREAMING_EXPAND_RECURSION_DEPTH} relationships; give the \
                             pattern an upper bound"
                        )));
                    }
                    let pushed_node = if self.options.materialize_path {
                        self.path_node_ids.push(neighbor_id);
                        true
                    } else {
                        false
                    };
                    let rel_id = accepted.id;
                    let keep_records =
                        self.options.materialize_relationships || self.options.materialize_path;
                    let pushed_record = if keep_records {
                        if let Some(account) = self.memory.account {
                            let lease = account.reserve(relationship_memory_bytes(&accepted))?;
                            self.record_leases.push(lease);
                        }
                        self.records.push(accepted);
                        true
                    } else {
                        drop(accepted);
                        false
                    };
                    self.relationships.push(rel_id);
                    let control = self.visit_depth(neighbor_id);
                    self.relationships.pop();
                    if pushed_record {
                        self.records.pop();
                        if self.memory.account.is_some() {
                            self.record_leases.pop();
                        }
                    }
                    if pushed_node {
                        self.path_node_ids.pop();
                        let new_len = self.path_node_ids.len();
                        if self.path_nodes.len() > new_len {
                            self.path_nodes.truncate(new_len);
                            self.path_node_leases.truncate(new_len);
                        }
                    }
                    control
                },
            )
        }
    }

    let keep_records = options.materialize_relationships || options.materialize_path;
    let record_cap = if keep_records { depth_limit } else { 0 };
    let mut path_node_ids = Vec::new();
    let mut path_nodes = Vec::new();
    let mut path_node_leases = Vec::new();
    if options.materialize_path {
        let source_node = options.source_node.ok_or_else(|| {
            HawDBError::Execution("materialized path traversal requires a source node".into())
        })?;
        let node_cap = depth_limit.saturating_add(1);
        path_node_ids.reserve(node_cap);
        path_node_ids.push(source_node.id);
        path_nodes.reserve(node_cap);
        path_node_leases.reserve(node_cap);
    }
    FilteredTrail {
        store,
        spec,
        options,
        memory,
        task_context,
        hooks,
        relationships: SmallTrail::with_capacity(depth_limit),
        records: Vec::with_capacity(record_cap),
        record_leases: Vec::with_capacity(record_cap),
        path_node_ids,
        path_nodes,
        path_node_leases,
        unbounded_depth_limit: unbounded.then_some(depth_limit),
    }
    .visit_depth(spec.source)
}

fn relationship_target_for_source_direction(
    relationship: &RelRecord,
    source: NodeId,
    direction: RelationshipDirection,
) -> Option<NodeId> {
    match direction {
        RelationshipDirection::Outgoing => {
            (relationship.source == source).then_some(relationship.target)
        }
        RelationshipDirection::Incoming => {
            (relationship.target == source).then_some(relationship.source)
        }
        RelationshipDirection::Undirected => {
            if relationship.source == source {
                Some(relationship.target)
            } else if relationship.target == source {
                Some(relationship.source)
            } else {
                None
            }
        }
    }
}

pub fn relationship_count_sum_leg(
    catalog: &Catalog,
    store: &dyn GraphExecutionRead,
    source: NodeId,
    leg: &RelationshipCountLeg,
    memory: AdjacencyReadMemory<'_>,
    observer: &dyn ExecutionObserver,
    task_context: Option<&RuntimeTaskContext>,
) -> Result<usize> {
    let rel_type_id = if leg.rel_type.is_empty() {
        None
    } else {
        catalog.rel_type_id(&leg.rel_type)
    };
    if !leg.rel_type.is_empty() && rel_type_id.is_none() {
        return Ok(0);
    }
    count_one_hop_relationships(
        store,
        OneHopRelationshipSpec {
            source,
            rel_type_id,
            target_label_ids: None,
            rel_properties: &BTreeMap::new(),
            relationship_scan_filter: None,
            direction: leg.direction,
        },
        memory,
        observer,
        leg.filter.as_ref(),
        task_context,
    )
}

fn count_one_hop_relationships(
    store: &dyn GraphExecutionRead,
    spec: OneHopRelationshipSpec<'_>,
    memory: AdjacencyReadMemory<'_>,
    observer: &dyn ExecutionObserver,
    count_filter: Option<&RelationshipCountFilter>,
    task_context: Option<&RuntimeTaskContext>,
) -> Result<usize> {
    runtime_checkpoint(task_context)?;
    let mut count = 0usize;
    let rel_props: Option<BTreeSet<String>> = match count_filter {
        None => Some(BTreeSet::new()),
        Some(RelationshipCountFilter::PropertyNotEqOrEmpty { property, .. }) => {
            let mut props = BTreeSet::new();
            props.insert(property.clone());
            Some(props)
        }
    };
    let empty_props = BTreeSet::new();
    visit_one_hop_relationships_selected(
        store,
        spec,
        memory,
        observer,
        task_context,
        OneHopProjection {
            target_properties: Some(&empty_props),
            rel_properties: rel_props.as_ref(),
        },
        &mut |relationship, _| {
            runtime_checkpoint(task_context)?;
            if relationship_count_filter_matches(&relationship, count_filter) {
                count = count.saturating_add(1);
            }
            Ok(ScanControl::Continue)
        },
    )?;
    Ok(count)
}

#[derive(Debug)]
struct ThreadRepairThread {
    node_id: NodeId,
    id: Value,
    identity_key: Value,
    thread_id: Value,
    space_id: Value,
    message_count: Value,
}

impl ThreadRepairThread {
    fn from_node(node: NodeRecord, thread_id_property: &str) -> Self {
        let space_id = match node.properties.get("space_id") {
            Some(Value::String(value)) if !value.is_empty() => Value::String(value.clone()),
            _ => Value::String("default".to_string()),
        };
        let message_count = match node.properties.get("message_count") {
            Some(Value::Null) | None => Value::Int(0),
            Some(value) => value.clone(),
        };
        Self {
            node_id: node.id,
            id: node.properties.get("id").cloned().unwrap_or(Value::Null),
            identity_key: node
                .properties
                .get(thread_id_property)
                .cloned()
                .unwrap_or(Value::Null),
            thread_id: node
                .properties
                .get("thread_id")
                .cloned()
                .unwrap_or(Value::Null),
            space_id,
            message_count,
        }
    }

    fn borrowed_memory_bytes(node: &NodeRecord, thread_id_property: &str) -> usize {
        let null = Value::Null;
        let bytes = |key: &str| value_memory_bytes(node.properties.get(key).unwrap_or(&null));
        let space_bytes = match node.properties.get("space_id") {
            Some(Value::String(value)) if !value.is_empty() => {
                value_memory_bytes(&Value::Null).saturating_add(value.len())
            }
            _ => std::mem::size_of::<Value>().saturating_add("default".len()),
        };
        std::mem::size_of::<Self>()
            .saturating_add(bytes("id"))
            .saturating_add(bytes(thread_id_property))
            .saturating_add(bytes("thread_id"))
            .saturating_add(space_bytes)
            .saturating_add(bytes("message_count"))
    }

    fn memory_bytes(&self) -> usize {
        std::mem::size_of::<Self>()
            .saturating_add(value_memory_bytes(&self.id))
            .saturating_add(value_memory_bytes(&self.identity_key))
            .saturating_add(value_memory_bytes(&self.thread_id))
            .saturating_add(value_memory_bytes(&self.space_id))
            .saturating_add(value_memory_bytes(&self.message_count))
    }
}

fn thread_repair_identity_entry_bytes(identity_ref: &Value) -> usize {
    std::mem::size_of::<(Value, usize)>()
        .saturating_mul(3)
        .saturating_add(value_memory_bytes(identity_ref))
}

fn relationship_count_filter_matches(
    relationship: &RelRecord,
    filter: Option<&RelationshipCountFilter>,
) -> bool {
    match filter {
        None => true,
        Some(RelationshipCountFilter::PropertyNotEqOrEmpty { property, value }) => {
            match relationship.properties.get(property) {
                None | Some(Value::Null) => true,
                Some(Value::String(text)) if text.is_empty() => true,
                Some(current) => current != value,
            }
        }
    }
}

fn thread_repair_properties(
    names: &[&str],
    account: &QueryMemoryAccount,
    task_context: Option<&RuntimeTaskContext>,
) -> Result<(
    BTreeSet<String>,
    Box<dyn hawdb_storage_contracts::read_view::GraphReadAllocation>,
)> {
    // Admit field-selector scratch separately from retained summary state;
    // both classes still share the same query root before any key is cloned.
    let bytes = 392usize
        .saturating_add(
            names
                .len()
                .saturating_mul(2)
                .max(4)
                .saturating_mul(std::mem::size_of::<String>()),
        )
        .saturating_add(
            names
                .iter()
                .fold(0usize, |bytes, name| bytes.saturating_add(name.len())),
        );
    let allocation = crate::store::admit_graph_read(account, task_context, bytes)?;
    Ok((
        names.iter().map(|name| (*name).to_string()).collect(),
        allocation,
    ))
}

fn visit_thread_repair_nodes(
    store: &dyn GraphExecutionRead,
    label_ids: Option<&[LabelId]>,
    properties: &BTreeSet<String>,
    account: &QueryMemoryAccount,
    task_context: Option<&RuntimeTaskContext>,
    consumer: &mut dyn FnMut(NodeRecord) -> Result<ScanControl>,
) -> Result<()> {
    let mut scan = |label_id| {
        let mut admit =
            |bytes| crate::store::admit_graph_read(account, task_context, bytes).map(Some);
        store.visit_projected_nodes_with_allocation(
            label_id,
            properties,
            &mut hawdb_storage_contracts::read_view::ControlledGraphReadAllocator::new(
                &mut admit,
                task_context,
            ),
            &mut |input| {
                let (node, _allocation) = input.into_parts();
                runtime_checkpoint(task_context)?;
                // Multi-label patterns count a record once, without allocating a
                // second retained set of node ids.
                if let Some(label_ids) = label_ids {
                    let first = label_ids.iter().find(|id| node.labels.contains(id));
                    if first.copied() != label_id {
                        return Ok(ScanControl::Continue);
                    }
                }
                consumer(NodeRecord {
                    id: node.id,
                    labels: node.labels,
                    properties: node.properties,
                })
            },
        )?;
        Ok::<_, HawDBError>(())
    };
    match label_ids {
        Some(ids) => {
            for (index, id) in ids.iter().enumerate() {
                if ids[..index].contains(id) {
                    continue;
                }
                scan(Some(*id))?;
            }
        }
        None => scan(None)?,
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
pub fn thread_repair_stats_rows(
    catalog: &Catalog,
    store: &dyn GraphExecutionRead,
    label: &str,
    identity_label: &str,
    identity_ref_property: &str,
    thread_id_property: &str,
    message_rel_type: &str,
    message_label: &str,
    memory_rel_type: &str,
    memory_label: &str,
    memory_budget: NonZeroUsize,
    memory_ledger: &QueryMemoryLedger,
    observer: &dyn ExecutionObserver,
    task_context: Option<&RuntimeTaskContext>,
) -> Result<AccountedBindingSet> {
    runtime_checkpoint(task_context)?;
    let thread_label_ids = label_ids_for_pattern(catalog, label);
    let identity_label_ids = label_ids_for_pattern(catalog, identity_label);
    let message_label_ids = label_ids_for_pattern(catalog, message_label);
    let memory_label_ids = label_ids_for_pattern(catalog, memory_label);
    let message_rel_type_id = catalog.rel_type_id(message_rel_type);
    let memory_rel_type_id = catalog.rel_type_id(memory_rel_type);
    let mut identity_counts = BTreeMap::<Value, usize>::new();
    let mut threads = Vec::new();
    let blocking_account = memory_ledger.account(
        QueryMemoryClass::BlockingState,
        "ThreadRepairStatsExec",
        memory_budget,
    );
    let mut tracker = OperatorMemoryTracker::with_account(memory_budget, blocking_account.clone());
    let property_account = memory_ledger.source_account_retaining(
        "ThreadRepairStatsExec properties",
        memory_ledger.budget_bytes(),
        blocking_account,
    );
    let mut identity_bytes = 0usize;
    // Identity counts and thread state have different property requirements.
    // Select labels before ownership, then project only each phase's fields.
    let (identity_properties, identity_property_allocation) =
        thread_repair_properties(&[identity_ref_property], &property_account, task_context)?;
    visit_thread_repair_nodes(
        store,
        identity_label_ids.as_deref(),
        &identity_properties,
        &property_account,
        task_context,
        &mut |node| {
            if let Some(identity_ref) = node.properties.get(identity_ref_property) {
                if let Some(count) = identity_counts.get_mut(identity_ref) {
                    *count = count.saturating_add(1);
                } else {
                    let bytes = thread_repair_identity_entry_bytes(identity_ref);
                    if tracker.would_exceed(bytes) {
                        return Err(HawDBError::Execution(format!(
                            "ThreadRepairStatsExec state exceeds blocking_operator_bytes {}",
                            tracker.budget_bytes
                        )));
                    }
                    tracker.try_charge(bytes)?;
                    identity_bytes = identity_bytes.saturating_add(bytes);
                    identity_counts.insert(identity_ref.clone(), 1);
                }
            }
            Ok(ScanControl::Continue)
        },
    )?;
    drop(identity_properties);
    drop(identity_property_allocation);
    let (thread_properties, _thread_property_allocation) = thread_repair_properties(
        &[
            "id",
            thread_id_property,
            "thread_id",
            "space_id",
            "message_count",
        ],
        &property_account,
        task_context,
    )?;
    visit_thread_repair_nodes(
        store,
        thread_label_ids.as_deref(),
        &thread_properties,
        &property_account,
        task_context,
        &mut |node| {
            let bytes = ThreadRepairThread::borrowed_memory_bytes(&node, thread_id_property);
            if tracker.would_exceed(bytes) {
                return Err(HawDBError::Execution(format!(
                    "ThreadRepairStatsExec state exceeds blocking_operator_bytes {}",
                    tracker.budget_bytes
                )));
            }
            tracker.try_charge(bytes)?;
            threads.try_reserve_exact(1).map_err(|_| {
                HawDBError::Execution(
                    "ThreadRepairStatsExec cannot reserve thread state".to_string(),
                )
            })?;
            threads.push(ThreadRepairThread::from_node(node, thread_id_property));
            Ok(ScanControl::Continue)
        },
    )?;
    threads.sort_by(|left, right| left.id.cmp(&right.id));
    let mut rows = Vec::new();
    for thread in threads {
        runtime_checkpoint(task_context)?;
        let thread_bytes = thread.memory_bytes();
        let identity_refs = identity_counts
            .get(&thread.identity_key)
            .copied()
            .unwrap_or_default();
        let legacy_messages = match message_rel_type_id {
            Some(rel_type_id) => count_one_hop_relationships(
                store,
                OneHopRelationshipSpec {
                    source: thread.node_id,
                    rel_type_id: Some(rel_type_id),
                    target_label_ids: message_label_ids.as_deref(),
                    rel_properties: &BTreeMap::new(),
                    relationship_scan_filter: None,
                    direction: RelationshipDirection::Outgoing,
                },
                AdjacencyReadMemory {
                    budget_bytes: property_account.budget_bytes().get(),
                    account: Some(&property_account),
                },
                observer,
                None,
                task_context,
            )?,
            None => 0,
        };
        let compacted_memories = match memory_rel_type_id {
            Some(rel_type_id) => count_one_hop_relationships(
                store,
                OneHopRelationshipSpec {
                    source: thread.node_id,
                    rel_type_id: Some(rel_type_id),
                    target_label_ids: memory_label_ids.as_deref(),
                    rel_properties: &BTreeMap::new(),
                    relationship_scan_filter: None,
                    direction: RelationshipDirection::Outgoing,
                },
                AdjacencyReadMemory {
                    budget_bytes: property_account.budget_bytes().get(),
                    account: Some(&property_account),
                },
                observer,
                None,
                task_context,
            )?,
            None => 0,
        };
        let binding = Binding {
            values: THREAD_REPAIR_STATS_COLUMNS
                .into_iter()
                .map(str::to_owned)
                .zip([
                    thread.id,
                    thread.thread_id,
                    thread.space_id,
                    thread.message_count,
                    Value::Int(identity_refs as i64),
                    Value::Int(legacy_messages as i64),
                    Value::Int(compacted_memories as i64),
                ])
                .collect(),
            nodes: BTreeMap::new().into(),
            relationships: BTreeMap::new().into(),
        };
        push_bounded_operator_binding("ThreadRepairStatsExec", &mut rows, binding, &mut tracker)?;
        tracker.release(thread_bytes);
    }
    tracker.release(identity_bytes);
    debug_assert_eq!(
        tracker.used_bytes,
        rows.iter().fold(0usize, |bytes, binding| {
            bytes.saturating_add(binding_memory_bytes(binding))
        })
    );
    Ok(AccountedBindingSet::new(rows, tracker))
}

pub(crate) struct ThreadRepairSchema<'a> {
    pub(crate) label: &'a str,
    pub(crate) identity_label: &'a str,
    pub(crate) identity_ref_property: &'a str,
    pub(crate) thread_id_property: &'a str,
    pub(crate) message_rel_type: &'a str,
    pub(crate) message_label: &'a str,
    pub(crate) memory_rel_type: &'a str,
    pub(crate) memory_label: &'a str,
}

struct BoundedThreadRepairEntry {
    thread: ThreadRepairThread,
    ordinal: usize,
}

impl PartialEq for BoundedThreadRepairEntry {
    fn eq(&self, other: &Self) -> bool {
        self.thread.id == other.thread.id && self.ordinal == other.ordinal
    }
}

impl Eq for BoundedThreadRepairEntry {}

impl PartialOrd for BoundedThreadRepairEntry {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for BoundedThreadRepairEntry {
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        self.thread
            .id
            .cmp(&other.thread.id)
            .then_with(|| self.ordinal.cmp(&other.ordinal))
    }
}

pub(crate) fn stream_thread_repair_stats_batches(
    store: &dyn GraphExecutionRead,
    schema: ThreadRepairSchema<'_>,
    execution_limit: ExecutionLimit,
    context: crate::pipeline::BatchExecutionContext<'_>,
    emit: &mut dyn FnMut(crate::pipeline::BindingBatch) -> Result<crate::pipeline::BatchControl>,
) -> Result<crate::pipeline::BatchControl> {
    let catalog = context.catalog;
    let memory = context.memory;
    let memory_ledger = context.memory_ledger;
    let observer = context.observer;
    let task_context = context.task_context;
    let ThreadRepairSchema {
        label,
        identity_label,
        identity_ref_property,
        thread_id_property,
        message_rel_type,
        message_label,
        memory_rel_type,
        memory_label,
    } = schema;
    runtime_checkpoint(task_context)?;
    let row_limit = execution_limit.output_rows;
    if row_limit == Some(0) {
        return Ok(crate::pipeline::BatchControl::Continue);
    }
    let thread_label_ids = label_ids_for_pattern(catalog, label);
    let identity_label_ids = label_ids_for_pattern(catalog, identity_label);
    let message_label_ids = label_ids_for_pattern(catalog, message_label);
    let memory_label_ids = label_ids_for_pattern(catalog, memory_label);
    let message_rel_type_id = catalog.rel_type_id(message_rel_type);
    let memory_rel_type_id = catalog.rel_type_id(memory_rel_type);
    let mut identity_counts = BTreeMap::<Value, usize>::new();
    let blocking_account = memory_ledger.account(
        QueryMemoryClass::BlockingState,
        "ThreadRepairStatsExec",
        memory.blocking_operator_bytes,
    );
    let mut tracker = OperatorMemoryTracker::with_account(
        memory.blocking_operator_bytes,
        blocking_account.clone(),
    );
    let property_account = memory_ledger.source_account_retaining(
        "ThreadRepairStatsExec properties",
        memory_ledger.budget_bytes(),
        blocking_account,
    );
    let mut identity_bytes = 0usize;
    let threads = if let Some(limit) = row_limit {
        let mut heap = std::collections::BinaryHeap::<BoundedThreadRepairEntry>::new();
        let mut scan_ordinal = 0usize;
        let (thread_properties, thread_property_allocation) = thread_repair_properties(
            &[
                "id",
                thread_id_property,
                "thread_id",
                "space_id",
                "message_count",
            ],
            &property_account,
            task_context,
        )?;
        let null = Value::Null;
        visit_thread_repair_nodes(
            store,
            thread_label_ids.as_deref(),
            &thread_properties,
            &property_account,
            task_context,
            &mut |node| {
                let ordinal = scan_ordinal;
                scan_ordinal = scan_ordinal.saturating_add(1);
                let replacing = if heap.len() == limit {
                    let top = heap.peek().expect("non-empty bounded thread heap");
                    let candidate_id = node.properties.get("id").unwrap_or(&null);
                    if candidate_id
                        .cmp(&top.thread.id)
                        .then_with(|| ordinal.cmp(&top.ordinal))
                        .is_ge()
                    {
                        return Ok(ScanControl::Continue);
                    }
                    true
                } else {
                    false
                };
                let bytes = ThreadRepairThread::borrowed_memory_bytes(&node, thread_id_property);
                if replacing {
                    let top_bytes = heap
                        .peek()
                        .expect("non-empty bounded thread heap")
                        .thread
                        .memory_bytes();
                    if tracker
                        .used_bytes
                        .saturating_sub(top_bytes)
                        .saturating_add(bytes)
                        > tracker.budget_bytes
                    {
                        return Err(HawDBError::Execution(format!(
                            "ThreadRepairStatsExec state exceeds blocking_operator_bytes {}",
                            tracker.budget_bytes
                        )));
                    }
                    if let Some(evicted) = heap.pop() {
                        tracker.release(evicted.thread.memory_bytes());
                    }
                } else {
                    if tracker.would_exceed(bytes) {
                        return Err(HawDBError::Execution(format!(
                            "ThreadRepairStatsExec state exceeds blocking_operator_bytes {}",
                            tracker.budget_bytes
                        )));
                    }
                    heap.try_reserve_exact(1).map_err(|_| {
                        HawDBError::Execution(
                            "ThreadRepairStatsExec cannot reserve thread state".to_string(),
                        )
                    })?;
                }
                tracker.try_charge(bytes)?;
                heap.push(BoundedThreadRepairEntry {
                    thread: ThreadRepairThread::from_node(node, thread_id_property),
                    ordinal,
                });
                Ok(ScanControl::Continue)
            },
        )?;
        drop(thread_properties);
        drop(thread_property_allocation);
        if heap.is_empty() {
            tracker.reset();
            return Ok(crate::pipeline::BatchControl::Continue);
        }
        let threads: Vec<ThreadRepairThread> = heap
            .into_sorted_vec()
            .into_iter()
            .map(|entry| entry.thread)
            .collect();
        for thread in &threads {
            if !identity_counts.contains_key(&thread.identity_key) {
                let bytes = thread_repair_identity_entry_bytes(&thread.identity_key);
                if tracker.would_exceed(bytes) {
                    return Err(HawDBError::Execution(format!(
                        "ThreadRepairStatsExec state exceeds blocking_operator_bytes {}",
                        tracker.budget_bytes
                    )));
                }
                tracker.try_charge(bytes)?;
                identity_bytes = identity_bytes.saturating_add(bytes);
                identity_counts.insert(thread.identity_key.clone(), 0);
            }
        }
        let (identity_properties, _identity_property_allocation) =
            thread_repair_properties(&[identity_ref_property], &property_account, task_context)?;
        visit_thread_repair_nodes(
            store,
            identity_label_ids.as_deref(),
            &identity_properties,
            &property_account,
            task_context,
            &mut |node| {
                if let Some(identity_ref) = node.properties.get(identity_ref_property)
                    && let Some(count) = identity_counts.get_mut(identity_ref)
                {
                    *count = count.saturating_add(1);
                }
                Ok(ScanControl::Continue)
            },
        )?;
        threads
    } else {
        let mut threads = Vec::new();
        let (identity_properties, identity_property_allocation) =
            thread_repair_properties(&[identity_ref_property], &property_account, task_context)?;
        visit_thread_repair_nodes(
            store,
            identity_label_ids.as_deref(),
            &identity_properties,
            &property_account,
            task_context,
            &mut |node| {
                if let Some(identity_ref) = node.properties.get(identity_ref_property) {
                    if let Some(count) = identity_counts.get_mut(identity_ref) {
                        *count = count.saturating_add(1);
                    } else {
                        let bytes = thread_repair_identity_entry_bytes(identity_ref);
                        if tracker.would_exceed(bytes) {
                            return Err(HawDBError::Execution(format!(
                                "ThreadRepairStatsExec state exceeds blocking_operator_bytes {}",
                                tracker.budget_bytes
                            )));
                        }
                        tracker.try_charge(bytes)?;
                        identity_bytes = identity_bytes.saturating_add(bytes);
                        identity_counts.insert(identity_ref.clone(), 1);
                    }
                }
                Ok(ScanControl::Continue)
            },
        )?;
        drop(identity_properties);
        drop(identity_property_allocation);
        let (thread_properties, _thread_property_allocation) = thread_repair_properties(
            &[
                "id",
                thread_id_property,
                "thread_id",
                "space_id",
                "message_count",
            ],
            &property_account,
            task_context,
        )?;
        visit_thread_repair_nodes(
            store,
            thread_label_ids.as_deref(),
            &thread_properties,
            &property_account,
            task_context,
            &mut |node| {
                let bytes = ThreadRepairThread::borrowed_memory_bytes(&node, thread_id_property);
                if tracker.would_exceed(bytes) {
                    return Err(HawDBError::Execution(format!(
                        "ThreadRepairStatsExec state exceeds blocking_operator_bytes {}",
                        tracker.budget_bytes
                    )));
                }
                tracker.try_charge(bytes)?;
                threads.try_reserve_exact(1).map_err(|_| {
                    HawDBError::Execution(
                        "ThreadRepairStatsExec cannot reserve thread state".to_string(),
                    )
                })?;
                threads.push(ThreadRepairThread::from_node(node, thread_id_property));
                Ok(ScanControl::Continue)
            },
        )?;
        threads.sort_by(|left, right| left.id.cmp(&right.id));
        threads
    };
    let output_account = memory_ledger.account(
        QueryMemoryClass::PipelineBatch,
        "ThreadRepairStatsExec output",
        memory.batch_payload_bytes,
    );
    let mut output = crate::pipeline::AccountedBindingBatch::with_account(
        "ThreadRepairStatsExec",
        memory.batch_rows.get(),
        memory.batch_payload_bytes,
        output_account,
    );
    for thread in threads {
        runtime_checkpoint(task_context)?;
        let thread_bytes = thread.memory_bytes();
        let identity_refs = identity_counts
            .get(&thread.identity_key)
            .copied()
            .unwrap_or_default();
        let legacy_messages = match message_rel_type_id {
            Some(rel_type_id) => count_one_hop_relationships(
                store,
                OneHopRelationshipSpec {
                    source: thread.node_id,
                    rel_type_id: Some(rel_type_id),
                    target_label_ids: message_label_ids.as_deref(),
                    rel_properties: &BTreeMap::new(),
                    relationship_scan_filter: None,
                    direction: RelationshipDirection::Outgoing,
                },
                AdjacencyReadMemory {
                    budget_bytes: property_account.budget_bytes().get(),
                    account: Some(&property_account),
                },
                observer,
                None,
                task_context,
            )?,
            None => 0,
        };
        let compacted_memories = match memory_rel_type_id {
            Some(rel_type_id) => count_one_hop_relationships(
                store,
                OneHopRelationshipSpec {
                    source: thread.node_id,
                    rel_type_id: Some(rel_type_id),
                    target_label_ids: memory_label_ids.as_deref(),
                    rel_properties: &BTreeMap::new(),
                    relationship_scan_filter: None,
                    direction: RelationshipDirection::Outgoing,
                },
                AdjacencyReadMemory {
                    budget_bytes: property_account.budget_bytes().get(),
                    account: Some(&property_account),
                },
                observer,
                None,
                task_context,
            )?,
            None => 0,
        };
        let binding = Binding {
            values: THREAD_REPAIR_STATS_COLUMNS
                .into_iter()
                .map(str::to_owned)
                .zip([
                    thread.id,
                    thread.thread_id,
                    thread.space_id,
                    thread.message_count,
                    Value::Int(identity_refs as i64),
                    Value::Int(legacy_messages as i64),
                    Value::Int(compacted_memories as i64),
                ])
                .collect(),
            nodes: BTreeMap::new().into(),
            relationships: BTreeMap::new().into(),
        };
        tracker.release(thread_bytes);
        if output.push(binding, emit)? == crate::pipeline::BatchControl::Stop {
            tracker.release(identity_bytes);
            return Ok(crate::pipeline::BatchControl::Stop);
        }
        if output.is_full() && output.emit(emit)? == crate::pipeline::BatchControl::Stop {
            tracker.release(identity_bytes);
            return Ok(crate::pipeline::BatchControl::Stop);
        }
    }
    tracker.release(identity_bytes);
    output.emit(emit)
}

#[cfg(test)]
mod target_node_cache_tests {
    use super::*;

    fn sample_node(id: u64) -> NodeRecord {
        NodeRecord {
            id: NodeId(id),
            labels: BTreeSet::new(),
            properties: BTreeMap::new(),
        }
    }

    #[test]
    fn target_node_cache_upgrades_live_records_evicts_dropped_and_respects_cap() {
        let mut cache = TargetNodeCache::default();
        assert!(cache.get(NodeId(1)).is_none());
        let node = Arc::new(sample_node(1));
        cache.insert(&node);
        let hit = cache.get(NodeId(1)).expect("live node must hit");
        assert!(Arc::ptr_eq(&hit, &node));
        drop((hit, node));
        assert!(cache.get(NodeId(1)).is_none());
        // Expired Weak slot stays as a zero-byte seen-once marker.
        assert!(cache
            .entries
            .as_ref()
            .is_some_and(|map| matches!(map.get(&NodeId(1)), Some(CachedTargetNode::Weak(_)))));

        let mut kept = Vec::with_capacity(TARGET_NODE_CACHE_LIMIT + 1);
        for id in 0..(TARGET_NODE_CACHE_LIMIT as u64 + 1) {
            let arc = Arc::new(sample_node(id));
            cache.insert(&arc);
            kept.push(arc);
        }
        assert_eq!(
            cache.entries.as_ref().map(HashMap::len),
            Some(TARGET_NODE_CACHE_LIMIT)
        );
        assert!(cache.get(NodeId(TARGET_NODE_CACHE_LIMIT as u64)).is_none());
    }

    #[derive(Debug)]
    struct DynamicTarget(std::sync::atomic::AtomicU64);

    impl hawdb_core::RuntimeMemoryTarget for DynamicTarget {
        fn target_bytes(&self, hard_limit: u64) -> u64 {
            self.0
                .load(std::sync::atomic::Ordering::Relaxed)
                .min(hard_limit)
        }
    }

    #[test]
    fn target_node_cache_retains_strong_within_budget_and_degrades_to_weak() {
        let budget = std::num::NonZeroUsize::new(64 * 1024).unwrap();
        let ledger = crate::QueryMemoryLedger::new(budget);
        let account = ledger.account(
            crate::QueryMemoryClass::BlockingState,
            "target-cache",
            budget,
        );
        let soft_target = Arc::new(DynamicTarget(std::sync::atomic::AtomicU64::new(64 * 1024)));
        let task_context = RuntimeTaskContext::default().with_memory_target(soft_target.clone());
        let memory = AdjacencyReadMemory {
            budget_bytes: budget.get(),
            account: Some(&account),
        };

        // (a) First visit stays Weak with zero ledger reservation; second visit
        // promotes to Strong and survives caller drop without re-read.
        let mut cache = TargetNodeCache::default();
        let node_first = Arc::new(sample_node(7));
        cache.insert_with_memory(&node_first, memory, Some(&task_context));
        assert_eq!(cache.strong_bytes(), 0);
        assert_eq!(ledger.snapshot().used_bytes, 0);
        drop(node_first);
        assert!(cache.get(NodeId(7)).is_none());

        let node = Arc::new(sample_node(7));
        let ptr = Arc::as_ptr(&node);
        cache.insert_with_memory(&node, memory, Some(&task_context));
        drop(node);
        assert!(cache.strong_bytes() > 0);
        assert_eq!(ledger.snapshot().used_bytes, cache.strong_bytes());
        let hit = cache
            .get(NodeId(7))
            .expect("promoted strong entry must survive caller drop");
        assert_eq!(Arc::as_ptr(&hit), ptr);
        drop(hit);

        // (b) Lowering elastic working_memory_target silently demotes strong -> Weak.
        soft_target
            .0
            .store(128, std::sync::atomic::Ordering::Relaxed);
        cache.demote_if_over_budget(memory, Some(&task_context));
        assert_eq!(cache.strong_bytes(), 0);
        assert_eq!(ledger.snapshot().used_bytes, 0);
        assert!(cache.get(NodeId(7)).is_none());

        // Tight budget rejects second-visit promotion silently and stays Weak.
        let tight = std::num::NonZeroUsize::new(64).unwrap();
        let tight_ledger = crate::QueryMemoryLedger::new(tight);
        let tight_account = tight_ledger.account(
            crate::QueryMemoryClass::BlockingState,
            "target-cache-tight",
            tight,
        );
        let tight_memory = AdjacencyReadMemory {
            budget_bytes: tight.get(),
            account: Some(&tight_account),
        };
        let node2 = Arc::new(sample_node(8));
        cache.insert_with_memory(&node2, tight_memory, None);
        drop(node2);
        let node2_revisit = Arc::new(sample_node(8));
        cache.insert_with_memory(&node2_revisit, tight_memory, None);
        assert_eq!(cache.strong_bytes(), 0);
        assert_eq!(tight_ledger.snapshot().used_bytes, 0);
        assert!(cache.get(NodeId(8)).is_some());
        drop(node2_revisit);
        assert!(cache.get(NodeId(8)).is_none());

        // (c) Dropping populated cache releases all strong reservations back to 0.
        soft_target
            .0
            .store(64 * 1024, std::sync::atomic::Ordering::Relaxed);
        for id in 10..20 {
            let first = Arc::new(sample_node(id));
            cache.insert_with_memory(&first, memory, Some(&task_context));
            drop(first);
            let second = Arc::new(sample_node(id));
            cache.insert_with_memory(&second, memory, Some(&task_context));
        }
        assert!(ledger.snapshot().used_bytes > 0);
        assert_eq!(ledger.snapshot().used_bytes, cache.strong_bytes());
        drop(cache);
        assert_eq!(ledger.snapshot().used_bytes, 0);

        // (d) Full-cache boundary refuses entries past TARGET_NODE_CACHE_LIMIT and
        // still demotes strong entries when elastic soft target drops at capacity.
        let big = std::num::NonZeroUsize::new(16 * 1024 * 1024).unwrap();
        let big_ledger = crate::QueryMemoryLedger::new(big);
        let big_account = big_ledger.account(
            crate::QueryMemoryClass::BlockingState,
            "target-cache-cap",
            big,
        );
        let big_soft = Arc::new(DynamicTarget(std::sync::atomic::AtomicU64::new(
            16 * 1024 * 1024,
        )));
        let big_ctx = RuntimeTaskContext::default().with_memory_target(big_soft.clone());
        let big_memory = AdjacencyReadMemory {
            budget_bytes: big.get(),
            account: Some(&big_account),
        };
        let mut capped = TargetNodeCache::default();
        for id in 0..(TARGET_NODE_CACHE_LIMIT as u64 + 5) {
            let arc = Arc::new(sample_node(id));
            capped.insert_with_memory(&arc, big_memory, Some(&big_ctx));
        }
        assert_eq!(
            capped.entries.as_ref().map(HashMap::len),
            Some(TARGET_NODE_CACHE_LIMIT)
        );
        assert!(capped.get(NodeId(TARGET_NODE_CACHE_LIMIT as u64)).is_none());
        // Promote node 0 on revisit, then lower soft target and hit full-cap early return.
        let revisit0 = Arc::new(sample_node(0));
        capped.insert_with_memory(&revisit0, big_memory, Some(&big_ctx));
        drop(revisit0);
        assert!(capped.strong_bytes() > 0);
        assert_eq!(big_ledger.snapshot().used_bytes, capped.strong_bytes());
        big_soft.0.store(128, std::sync::atomic::Ordering::Relaxed);
        let extra = Arc::new(sample_node(TARGET_NODE_CACHE_LIMIT as u64 + 10));
        capped.insert_with_memory(&extra, big_memory, Some(&big_ctx));
        assert_eq!(capped.strong_bytes(), 0);
        assert_eq!(big_ledger.snapshot().used_bytes, 0);
        drop(capped);
        assert_eq!(big_ledger.snapshot().used_bytes, 0);
    }

    #[test]
    fn small_trail_handles_inline_boundary_promotion_and_backtracking() {
        // <= 8 hops stays inline, supports contains/as_slice/pop cleanly.
        let mut trail = SmallTrail::with_capacity(4);
        assert!(matches!(trail, SmallTrail::Inline { .. }));
        assert_eq!(trail.len(), 0);
        assert_eq!(trail.pop(), None);
        for i in 1..=INLINE_TRAIL_HOPS as u64 {
            assert!(!trail.contains(&RelId(i)));
            trail.push(RelId(i));
            assert!(trail.contains(&RelId(i)));
            assert_eq!(trail.len(), i as usize);
            assert!(matches!(trail, SmallTrail::Inline { .. }));
        }
        let expected_inline: Vec<RelId> = (1..=INLINE_TRAIL_HOPS as u64).map(RelId).collect();
        assert_eq!(trail.as_slice(), expected_inline.as_slice());

        // 9th push promotes smoothly from Inline to Heap without losing order or dedup.
        trail.push(RelId(9));
        assert!(matches!(trail, SmallTrail::Heap(_)));
        assert_eq!(trail.len(), 9);
        assert!(trail.contains(&RelId(1)));
        assert!(trail.contains(&RelId(9)));
        assert!(!trail.contains(&RelId(10)));
        assert_eq!(trail.pop(), Some(RelId(9)));
        assert_eq!(trail.as_slice(), expected_inline.as_slice());

        // with_capacity(> 8) starts on Heap directly.
        let mut wide = SmallTrail::with_capacity(INLINE_TRAIL_HOPS + 4);
        assert!(matches!(wide, SmallTrail::Heap(_)));
        wide.push(RelId(42));
        assert!(wide.contains(&RelId(42)));
        assert_eq!(wide.pop(), Some(RelId(42)));
        assert_eq!(wide.pop(), None);
    }
}
