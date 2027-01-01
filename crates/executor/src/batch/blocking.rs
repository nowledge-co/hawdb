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

//! Recursive batch wiring for storage-independent blocking operators.

use super::*;
use crate::blocking::{self as executor_blocking, BindingBatchSource};

struct RecursiveBindingBatchSource<'a> {
    context: BatchReadContext<'a>,
}

pub(super) fn stream_graph_match_batches(
    plan: &PhysicalPlan,
    program: &hawdb_plan_cypher::GraphMatchProgram,
    input: Option<&PhysicalPlan>,
    context: BatchReadContext<'_>,
    execution_limit: ExecutionLimit,
    emit: &mut dyn FnMut(BindingBatch) -> Result<BatchControl>,
) -> Result<BatchControl> {
    let overridden = crate::plan_analysis::active_graph_match_override(plan).map(|ov| {
        let mut cloned = program.clone();
        cloned.projected_nodes = ov.projected_nodes.clone();
        cloned.projected_relationships = ov.projected_relationships.clone();
        for branch in &mut cloned.seeded_union {
            branch.projected_nodes = ov.projected_nodes.clone();
            branch.projected_relationships = ov.projected_relationships.clone();
        }
        cloned
    });
    let effective_program = overridden.as_ref().unwrap_or(program);
    let drop_import_column = crate::plan_analysis::active_graph_match_drop_import_column(plan);
    let mut source = RecursiveBindingBatchSource { context };
    crate::graph_match::stream_graph_match_spec(
        crate::graph_match::GraphMatchExecutionSpec {
            program: effective_program,
            input,
            drop_import_column,
        },
        &mut source,
        context.store,
        context.kernel_context(),
        execution_limit,
        emit,
    )
}

pub(super) fn stream_hash_join_batches(
    plan: &PhysicalPlan,
    context: BatchReadContext<'_>,
    execution_limit: ExecutionLimit,
    emit: &mut dyn FnMut(BindingBatch) -> Result<BatchControl>,
) -> Result<BatchControl> {
    let mut source = RecursiveBindingBatchSource { context };
    executor_blocking::stream_hash_join_batches(
        plan,
        &mut source,
        context.kernel_context(),
        execution_limit,
        emit,
    )
}

impl BindingBatchSource for RecursiveBindingBatchSource<'_> {
    fn execute(
        &mut self,
        input: &PhysicalPlan,
        execution_limit: ExecutionLimit,
        emit: &mut dyn FnMut(BindingBatch) -> Result<BatchControl>,
    ) -> Result<BatchControl> {
        execute_binding_batches(input, self.context, execution_limit, emit)
    }

    fn allows_fused_resident_node_scan(&self) -> bool {
        true
    }
}

pub use executor_blocking::DistinctOutputRow;

pub fn try_stream_distinct_compact_rows(
    plan: BatchPlanRef<'_>,
    context: BatchReadContext<'_>,
    execution_limit: ExecutionLimit,
    emit: &mut dyn FnMut(DistinctOutputRow<'_>) -> Result<BatchControl>,
) -> Option<Result<BatchControl>> {
    let operator = plan.plan();
    let PhysicalPlan::DistinctExec { input } = operator else {
        return None;
    };
    let memory_ledger = context
        .memory_ledger
        .clone()
        .with_file_descriptors(context.store.file_descriptor_context());
    let context = BatchReadContext {
        memory_ledger: &memory_ledger,
        ..context
    };
    if let Err(err) = runtime_checkpoint(context.task_context) {
        return Some(Err(err));
    }
    let _plan_annotations =
        crate::plan_analysis::enter_plan_annotations(operator, context.catalog, context.store);
    if crate::plan_analysis::active_is_ordered_distinct(operator) {
        return None;
    }
    let mut source = RecursiveBindingBatchSource { context };
    let observer = context.observer;
    let mut observed_emit = |row: DistinctOutputRow<'_>| {
        let payload_bytes = match &row {
            DistinctOutputRow::OwnedProjected { columns, values } => columns
                .iter()
                .zip(values)
                .fold(0usize, |total, ((name, _), value)| {
                    total
                        .saturating_add(name.len())
                        .saturating_add(crate::binding::value_ref_payload_bytes(value.as_ref()))
                }),
            DistinctOutputRow::Map(values) => crate::binding::map_payload_bytes(values),
        };
        observer.record_pipeline_batch_shape(1, payload_bytes);
        emit(row)
    };
    executor_blocking::try_stream_distinct_compact_rows(
        operator,
        input,
        &mut source,
        context.kernel_context(),
        execution_limit,
        &mut observed_emit,
    )
    .or_else(|| {
        if execution_limit.output_rows == Some(0)
            || context.observer.seed_graph_scoring_input().is_some()
            || crate::plan_analysis::active_deferred_hydration(operator).is_some()
        {
            return None;
        }
        let PhysicalPlan::ProjectExec { items, .. } = input.as_ref() else {
            return None;
        };
        if crate::plan_analysis::active_project_early_items(input).is_some()
            || crate::plan_analysis::active_project_skip_slot_values(input).is_some()
            || crate::plan_analysis::active_deferred_hydration(input).is_some()
        {
            return None;
        }
        let rewritten_items = crate::plan_analysis::active_rewrite_project_items(input, items);
        let effective_items = rewritten_items.as_deref().unwrap_or(items);
        executor_blocking::try_stream_distinct_project_compact_rows(
            operator,
            input,
            effective_items,
            &mut source,
            context.kernel_context(),
            execution_limit,
            &mut observed_emit,
        )
    })
}

pub(super) fn stream_distinct_batches(
    plan: &PhysicalPlan,
    input: &PhysicalPlan,
    context: BatchReadContext<'_>,
    execution_limit: ExecutionLimit,
    emit: &mut dyn FnMut(BindingBatch) -> Result<BatchControl>,
) -> Result<BatchControl> {
    let mut source = RecursiveBindingBatchSource { context };
    if crate::plan_analysis::active_is_ordered_distinct(plan) {
        return executor_blocking::stream_ordered_distinct_batches(
            input,
            &mut source,
            context.kernel_context(),
            execution_limit,
            emit,
        );
    }
    executor_blocking::stream_distinct_batches_plan(
        input,
        &mut source,
        context.kernel_context(),
        execution_limit,
        emit,
    )
}

pub(super) fn stream_sort_batches(
    plan: &PhysicalPlan,
    input: &PhysicalPlan,
    items: &[SortItem],
    context: BatchReadContext<'_>,
    execution_limit: ExecutionLimit,
    emit: &mut dyn FnMut(BindingBatch) -> Result<BatchControl>,
) -> Result<BatchControl> {
    let rewritten = crate::plan_analysis::active_rewrite_sort_items(plan, items);
    let effective_items = rewritten.as_deref().unwrap_or(items);
    let mut source = RecursiveBindingBatchSource { context };
    executor_blocking::stream_sort_batches(
        input,
        effective_items,
        &mut source,
        context.kernel_context(),
        execution_limit,
        emit,
    )
}

pub(super) struct TopNBatchSpec<'a> {
    pub(super) plan: &'a PhysicalPlan,
    pub(super) input: &'a PhysicalPlan,
    pub(super) items: &'a [SortItem],
    pub(super) offset: usize,
    pub(super) limit: usize,
}

pub(super) fn stream_top_n_batches(
    spec: TopNBatchSpec<'_>,
    context: BatchReadContext<'_>,
    execution_limit: ExecutionLimit,
    emit: &mut dyn FnMut(BindingBatch) -> Result<BatchControl>,
) -> Result<BatchControl> {
    let TopNBatchSpec {
        plan,
        input,
        items,
        offset,
        limit,
    } = spec;
    let rewritten = crate::plan_analysis::active_rewrite_sort_items(plan, items);
    let effective_items = rewritten.as_deref().unwrap_or(items);
    let mut source = RecursiveBindingBatchSource { context };
    if let Some(hydration) = crate::plan_analysis::active_deferred_hydration(plan) {
        let hydration_account = context
            .kernel_context()
            .source_account("TopNExec deferred hydration");
        let mut hydrating_emit = |mut batch: BindingBatch| {
            crate::plan_analysis::hydrate_deferred_batch(
                &mut batch,
                &hydration,
                context.catalog,
                context.store,
                &hydration_account,
                context.task_context,
            )?;
            emit(batch)
        };
        return executor_blocking::stream_top_n_batches(
            input,
            effective_items,
            offset,
            limit,
            &mut source,
            context.kernel_context(),
            execution_limit,
            &mut hydrating_emit,
        );
    }
    executor_blocking::stream_top_n_batches(
        input,
        effective_items,
        offset,
        limit,
        &mut source,
        context.kernel_context(),
        execution_limit,
        emit,
    )
}

pub(super) struct AggregateBatchSpec<'a> {
    pub(super) plan: &'a PhysicalPlan,
    pub(super) input: &'a PhysicalPlan,
    pub(super) group_keys: &'a [Projection],
    pub(super) items: &'a [Aggregation],
    pub(super) graph_keys: hawdb_plan_cypher::GraphGroupKeys,
}

pub(super) fn stream_aggregate_batches(
    spec: AggregateBatchSpec<'_>,
    context: BatchReadContext<'_>,
    execution_limit: ExecutionLimit,
    emit: &mut dyn FnMut(BindingBatch) -> Result<BatchControl>,
) -> Result<BatchControl> {
    if let Some(result) =
        try_stream_one_hop_expand_count_batches(&spec, context, execution_limit, emit)
    {
        return result;
    }
    let mut source = RecursiveBindingBatchSource { context };
    if crate::plan_analysis::active_is_ordered_aggregate(spec.plan) {
        return executor_blocking::stream_ordered_grouped_aggregate_batches(
            spec.input,
            spec.group_keys,
            spec.items,
            &mut source,
            context.kernel_context(),
            execution_limit,
            emit,
        );
    }
    executor_blocking::stream_grouped_aggregate_batches(
        spec.input,
        spec.group_keys,
        spec.items,
        spec.graph_keys,
        &mut source,
        context.kernel_context(),
        execution_limit,
        emit,
    )
}

/// Streams ungrouped `count(*)` / `count(target)` / `count(rel)` directly over
/// an anonymous-payload one-hop `AdjacencyExpandExec` without decoding
/// relationship records or allocating intermediate bindings (#2341).
fn try_stream_one_hop_expand_count_batches(
    spec: &AggregateBatchSpec<'_>,
    context: BatchReadContext<'_>,
    execution_limit: ExecutionLimit,
    emit: &mut dyn FnMut(BindingBatch) -> Result<BatchControl>,
) -> Option<Result<BatchControl>> {
    if !spec.group_keys.is_empty() || context.observer.seed_graph_scoring_input().is_some() {
        return None;
    }
    let [item] = spec.items else {
        return None;
    };
    if item.function != hawdb_plan_cypher::AggregateFunction::Count || item.distinct {
        return None;
    }
    let PhysicalPlan::AdjacencyExpandExec {
        source_variable,
        source_label,
        rel_variable,
        rel_type,
        rel_properties,
        direction,
        target_variable,
        target_label,
        min_hops: 1,
        max_hops: 1,
        optional: false,
        graph_budget: None,
        input: source_plan,
    } = spec.input
    else {
        return None;
    };
    if rel_type.is_empty() || !rel_properties.is_empty() {
        return None;
    }
    let counts_match = match &item.target {
        hawdb_plan_cypher::AggregateTarget::All => true,
        hawdb_plan_cypher::AggregateTarget::Variable(variable) => {
            variable == target_variable || rel_variable.as_deref() == Some(variable.as_str())
        }
        _ => false,
    };
    if !counts_match {
        return None;
    }

    Some((|| -> Result<BatchControl> {
        runtime_checkpoint(context.task_context)?;
        if execution_limit.output_rows == Some(0) {
            return Ok(BatchControl::Stop);
        }
        let rel_type_id = context.catalog.rel_type_id(rel_type);
        let target_label_ids =
            crate::predicate::label_ids_for_pattern(context.catalog, target_label);
        let source_label_ids =
            crate::predicate::label_ids_for_pattern(context.catalog, source_label);
        let mut count = 0u64;

        if let Some(rel_type_id) = rel_type_id
            && !target_label_ids.as_ref().is_some_and(Vec::is_empty)
            && !source_label_ids.as_ref().is_some_and(Vec::is_empty)
        {
            let total_nodes = context.store.node_count_for_label(None);
            let all_nodes_have_target_label = match target_label_ids.as_deref() {
                None => true,
                Some(ids) => ids.iter().any(|&label_id| {
                    context.store.node_count_for_label(Some(label_id)) == total_nodes
                }),
            };
            let source_account = context
                .kernel_context()
                .source_account("AggregateExec one-hop adjacency count");
            let memory = crate::store::AdjacencyReadMemory {
                budget_bytes: source_account.budget_bytes().get(),
                account: Some(&source_account),
            };
            let empty_props = std::collections::BTreeSet::new();
            execute_binding_batches(
                source_plan,
                context,
                ExecutionLimit::unlimited(),
                &mut |batch| {
                    runtime_checkpoint(context.task_context)?;
                    for binding in batch {
                        runtime_checkpoint(context.task_context)?;
                        if binding.values.get(source_variable) == Some(&Value::Null)
                            || binding.values.get(target_variable) == Some(&Value::Null)
                            || rel_variable
                                .as_deref()
                                .is_some_and(|name| binding.values.get(name) == Some(&Value::Null))
                        {
                            continue;
                        }
                        let source = binding.nodes.get(source_variable).ok_or_else(|| {
                            HawDBError::Execution(format!(
                                "missing variable '{source_variable}' during expand"
                            ))
                        })?;
                        if !crate::predicate::node_matches_label_pattern(
                            source,
                            source_label_ids.as_deref(),
                        ) {
                            continue;
                        }
                        let bound_target_id =
                            binding.nodes.get(target_variable).map(|node| node.id);
                        let bound_rel_id = rel_variable
                            .as_deref()
                            .and_then(|name| binding.relationships.get(name))
                            .map(|relationship| relationship.id);
                        crate::traversal::visit_one_hop_adjacency_entries(
                            context.store,
                            source.id,
                            Some(rel_type_id),
                            *direction,
                            memory,
                            context.task_context,
                            &mut |rel_id, neighbor_id| {
                                if bound_rel_id.is_some_and(|id| id != rel_id)
                                    || bound_target_id.is_some_and(|id| id != neighbor_id)
                                {
                                    return Ok(ScanControl::Continue);
                                }
                                if all_nodes_have_target_label
                                    || crate::traversal::projected_node_with_lease(
                                        context.store,
                                        neighbor_id,
                                        target_label_ids.as_deref(),
                                        &empty_props,
                                        &mut |bytes| {
                                            memory.admit_node_lease(bytes, 0, context.task_context)
                                        },
                                        context.task_context,
                                    )?
                                    .is_some()
                                {
                                    count = count.saturating_add(1);
                                }
                                Ok(ScanControl::Continue)
                            },
                        )?;
                    }
                    Ok(BatchControl::Continue)
                },
            )?;
        }

        let count_i64 = i64::try_from(count)
            .map_err(|_| HawDBError::Execution("aggregate count exceeds i64 range".to_string()))?;
        let mut values = BTreeMap::new();
        values.insert(item.name.clone(), Value::Int(count_i64));
        let binding = Binding::values(values);
        let payload_bytes = crate::binding::binding_payload_bytes(&binding);
        context
            .observer
            .record_pipeline_batch_shape(1, payload_bytes);
        emit(vec![binding])
    })())
}

pub(super) fn stream_cartesian_product_batches(
    left: &PhysicalPlan,
    right: &PhysicalPlan,
    context: BatchReadContext<'_>,
    execution_limit: ExecutionLimit,
    emit: &mut dyn FnMut(BindingBatch) -> Result<BatchControl>,
) -> Result<BatchControl> {
    let mut source = RecursiveBindingBatchSource { context };
    executor_blocking::stream_cartesian_product_batches(
        left,
        right,
        &mut source,
        context.kernel_context(),
        execution_limit,
        emit,
    )
}
