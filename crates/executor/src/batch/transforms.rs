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

//! Fast paths and recursive-source wiring for streaming transforms.

use super::*;
use crate::pipeline::BindingBatchSource;
use crate::transform as executor_transform;

struct PreparedTransformSource<'a> {
    context: BatchReadContext<'a>,
}

pub(super) fn stream_unwind_rows_batches(
    unwind: executor_transform::UnwindRows<'_>,
    input: &PhysicalPlan,
    context: BatchReadContext<'_>,
    execution_limit: ExecutionLimit,
    emit: &mut dyn FnMut(BindingBatch) -> Result<BatchControl>,
) -> Result<BatchControl> {
    let mut source = PreparedTransformSource { context };
    executor_transform::stream_unwind_rows_batches(
        unwind,
        input,
        &mut source,
        context.kernel_context(),
        execution_limit,
        emit,
    )
}

pub(super) fn stream_host_scoring_batches(
    input: &PhysicalPlan,
    scoring: &hawdb_plan_cypher::HostScoringPlan,
    reference_time_millis: u64,
    scorer: &mut dyn crate::scoring::HostScorer,
    context: BatchReadContext<'_>,
    execution_limit: ExecutionLimit,
    emit: &mut dyn FnMut(BindingBatch) -> Result<BatchControl>,
) -> Result<BatchControl> {
    let mut source = PreparedTransformSource { context };
    executor_transform::stream_host_scoring_batches(
        input,
        executor_transform::HostScoringOptions {
            score_column: scoring.score_column(),
            max_candidate_rows: scoring.max_candidate_rows(),
            reference_time_millis,
            limit: scoring.limit(),
            expected_identity: Some(crate::scoring::HostScorerDescriptor::new(
                scoring.name(),
                scoring.version(),
                scoring.cpu_units_per_row(),
            )?),
            rank_policy: scoring.rank_policy(),
        },
        scorer,
        &mut source,
        context.kernel_context(),
        execution_limit,
        emit,
    )
}

impl BindingBatchSource for PreparedTransformSource<'_> {
    fn execute(
        &mut self,
        input: &PhysicalPlan,
        execution_limit: ExecutionLimit,
        emit: &mut dyn FnMut(BindingBatch) -> Result<BatchControl>,
    ) -> Result<BatchControl> {
        execute_prepared_binding_batches(
            BatchPlanRef::descendant(input),
            self.context,
            execution_limit,
            emit,
        )
    }
}

#[cfg_attr(not(target_arch = "wasm32"), stacksafe::stacksafe)]
pub(super) fn stream_filter_batches(
    predicate: &Predicate,
    input: &PhysicalPlan,
    context: BatchReadContext<'_>,
    execution_limit: ExecutionLimit,
    emit: &mut dyn FnMut(BindingBatch) -> Result<BatchControl>,
) -> Result<BatchControl> {
    if let PhysicalPlan::SeqNodeScan { variable, label } = input {
        let filter = property_filter_from_predicate(predicate).ok();
        return stream_node_scan_batches(
            Some(input),
            variable,
            label,
            Some((predicate, filter.as_ref())),
            context,
            execution_limit,
            emit,
        );
    }
    if let PhysicalPlan::AdjacencyExpandExec {
        rel_variable: Some(rel_variable),
        input: expand_input,
        ..
    } = input
        && let Some(filter) = exact_relationship_scan_filter_from_predicate(predicate, rel_variable)
    {
        return stream_filtered_adjacency_expand_batches(
            input,
            expand_input,
            predicate,
            context,
            execution_limit,
            AdjacencyExpandFilters {
                relationship_scan_filter: Some(&filter),
                target_scan_filter: None,
            },
            emit,
        );
    }
    if let PhysicalPlan::AdjacencyExpandExec {
        target_variable,
        input: expand_input,
        ..
    } = input
        && predicate_references_only_variable(predicate, target_variable)
        && let Ok(filter) = property_filter_from_predicate(predicate)
    {
        return stream_filtered_adjacency_expand_batches(
            input,
            expand_input,
            predicate,
            context,
            execution_limit,
            AdjacencyExpandFilters {
                relationship_scan_filter: None,
                target_scan_filter: Some(&filter),
            },
            emit,
        );
    }
    let predicate_account = context
        .kernel_context()
        .source_account("FilterExec relationship predicate");
    let prepared_predicate = crate::expression::PreparedPredicate::with_memory_account(
        predicate,
        context.catalog,
        Some(&predicate_account),
    );
    let mut eval_filter = |binding: &Binding| {
        prepared_predicate.evaluate_with_context(
            context.catalog,
            context.store,
            binding,
            context.observer,
            crate::store::AdjacencyReadMemory {
                budget_bytes: context.memory.query_memory_bytes.get(),
                account: Some(&predicate_account),
            },
            context.task_context,
        )
    };
    // Push FilterExec predicates directly into index/projection leaf scans so
    // rejected rows release source grants immediately while preserving full
    // `batch_rows` batching (#2208).
    if let Some(result) = try_stream_projected_index_plan(
        input,
        context,
        execution_limit,
        Some(&mut eval_filter),
        emit,
    ) {
        return result;
    }
    match input {
        PhysicalPlan::NodeProjectionScanExec {
            variable,
            label,
            access,
            required_properties,
            predicate: scan_predicate,
            items,
        } => {
            return stream_node_projection_scan_batches_filtered(
                NodeProjectionScanSpec {
                    variable,
                    label,
                    access,
                    required_properties,
                    predicate: scan_predicate.as_ref(),
                    items,
                },
                context,
                execution_limit,
                Some(&mut eval_filter),
                emit,
            );
        }
        PhysicalPlan::IndexNodeSeek {
            variable,
            label,
            property,
            value,
        } => {
            return stream_index_node_seek_batches_filtered(
                crate::scan::IndexNodeSeekSpec {
                    variable,
                    label,
                    property,
                    values: std::slice::from_ref(value),
                },
                context,
                execution_limit,
                &mut eval_filter,
                emit,
            );
        }
        PhysicalPlan::IndexNodeMultiSeek {
            variable,
            label,
            property,
            values,
        } => {
            return stream_index_node_seek_batches_filtered(
                crate::scan::IndexNodeSeekSpec {
                    variable,
                    label,
                    property,
                    values,
                },
                context,
                execution_limit,
                &mut eval_filter,
                emit,
            );
        }
        PhysicalPlan::IndexNodeUnionSeek {
            variable,
            label,
            branches,
        } => {
            return stream_index_node_union_seek_batches_filtered(
                variable,
                label,
                branches,
                context,
                execution_limit,
                &mut eval_filter,
                emit,
            );
        }
        PhysicalPlan::IndexNodeCompositeSeek {
            variable,
            label,
            predicates,
        } => {
            return stream_composite_node_seek_batches_filtered(
                variable,
                label,
                predicates,
                context,
                execution_limit,
                &mut eval_filter,
                emit,
            );
        }
        PhysicalPlan::IndexNodeCompositeRangeSeek {
            variable,
            label,
            seek,
        } => {
            return stream_composite_node_range_seek_batches_filtered(
                variable,
                label,
                seek,
                context,
                execution_limit,
                &mut eval_filter,
                emit,
            );
        }
        PhysicalPlan::IndexNodeRangeSeek {
            variable,
            label,
            property,
            lower,
            upper,
        } => {
            return NodeRangeSeekSpec {
                variable,
                label,
                property,
                lower,
                upper,
            }
            .stream_filtered(context, execution_limit, &mut eval_filter, emit);
        }
        PhysicalPlan::IndexNodeTextSeek {
            variable,
            label,
            property,
            query,
        } => {
            return stream_node_text_seek_batches_filtered(
                NodeTextSeekSpec {
                    variable,
                    label,
                    property,
                    query,
                },
                context,
                execution_limit,
                &mut eval_filter,
                emit,
            );
        }
        PhysicalPlan::HashJoinExec {
            left_key,
            right_key,
            left,
            right,
        } if crate::expression::can_evaluate_pair_predicate(predicate) => {
            return stream_filtered_hash_join_batches(
                FilteredHashJoinSpec {
                    plan: input,
                    left_key,
                    right_key,
                    left,
                    right,
                    predicate,
                    prepared_predicate: &prepared_predicate,
                },
                context,
                execution_limit,
                emit,
            );
        }
        _ => {}
    }
    let mut source = PreparedTransformSource { context };
    executor_transform::stream_filter_batches(
        input,
        &mut source,
        context.kernel_context(),
        execution_limit,
        &mut eval_filter,
        emit,
    )
}

struct HashJoinFilteredSource<'a> {
    context: BatchReadContext<'a>,
    left: &'a PhysicalPlan,
    left_filter: Option<(&'a Predicate, Option<&'a PropertyFilter>)>,
    right: &'a PhysicalPlan,
    right_filter: Option<(&'a Predicate, Option<&'a PropertyFilter>)>,
}

impl BindingBatchSource for HashJoinFilteredSource<'_> {
    fn execute(
        &mut self,
        input: &PhysicalPlan,
        execution_limit: ExecutionLimit,
        emit: &mut dyn FnMut(BindingBatch) -> Result<BatchControl>,
    ) -> Result<BatchControl> {
        let pushed_filter = if std::ptr::eq(input, self.left) {
            self.left_filter
        } else if std::ptr::eq(input, self.right) {
            self.right_filter
        } else {
            None
        };
        if let Some(filter) = pushed_filter
            && let PhysicalPlan::SeqNodeScan { variable, label } = input
        {
            runtime_checkpoint(self.context.task_context)?;
            if execution_limit.output_rows == Some(0) {
                return Ok(BatchControl::Continue);
            }
            self.context.observer.record_operator_start(input);
            let mut observed_emit = |batch: BindingBatch| {
                self.context
                    .observer
                    .record_operator_output(input, batch.len());
                emit(batch)
            };
            return stream_node_scan_batches(
                Some(input),
                variable,
                label,
                Some(filter),
                self.context,
                execution_limit,
                &mut observed_emit,
            );
        }
        execute_binding_batches(input, self.context, execution_limit, emit)
    }

    fn allows_fused_resident_node_scan(&self) -> bool {
        true
    }
}

fn flatten_and_conjuncts<'a>(predicate: &'a Predicate, out: &mut Vec<&'a Predicate>) {
    match predicate {
        Predicate::And(children) => {
            for child in children {
                flatten_and_conjuncts(child, out);
            }
        }
        other => out.push(other),
    }
}

fn matches_hash_join_key(
    predicate: &Predicate,
    left_key: &hawdb_plan_cypher::HashJoinKey,
    right_key: &hawdb_plan_cypher::HashJoinKey,
) -> bool {
    let Predicate::ExpressionEq {
        expression:
            hawdb_plan_cypher::ProjectionExpression::Property {
                variable: left_var,
                property: left_prop,
            },
        value:
            hawdb_plan_cypher::ProjectionExpression::Property {
                variable: right_var,
                property: right_prop,
            },
    } = predicate
    else {
        return false;
    };
    (left_var == &left_key.variable
        && left_prop == &left_key.property
        && right_var == &right_key.variable
        && right_prop == &right_key.property)
        || (left_var == &right_key.variable
            && left_prop == &right_key.property
            && right_var == &left_key.variable
            && right_prop == &left_key.property)
}

fn combine_conjuncts(conjuncts: Vec<&Predicate>) -> Option<Predicate> {
    match conjuncts.len() {
        0 => None,
        1 => Some(conjuncts[0].clone()),
        _ => Some(Predicate::And(conjuncts.into_iter().cloned().collect())),
    }
}

struct FilteredHashJoinSpec<'a> {
    plan: &'a PhysicalPlan,
    left_key: &'a hawdb_plan_cypher::HashJoinKey,
    right_key: &'a hawdb_plan_cypher::HashJoinKey,
    left: &'a PhysicalPlan,
    right: &'a PhysicalPlan,
    predicate: &'a Predicate,
    prepared_predicate: &'a crate::expression::PreparedPredicate<'a>,
}

fn stream_filtered_hash_join_batches(
    spec: FilteredHashJoinSpec<'_>,
    context: BatchReadContext<'_>,
    execution_limit: ExecutionLimit,
    emit: &mut dyn FnMut(BindingBatch) -> Result<BatchControl>,
) -> Result<BatchControl> {
    let mut conjuncts = Vec::new();
    flatten_and_conjuncts(spec.predicate, &mut conjuncts);
    let mut left_conjuncts = Vec::new();
    let mut right_conjuncts = Vec::new();
    let mut residual_conjuncts = Vec::new();
    let disjoint_scans = match (spec.left, spec.right) {
        (
            PhysicalPlan::SeqNodeScan { variable: lvar, .. },
            PhysicalPlan::SeqNodeScan { variable: rvar, .. },
        ) if lvar != rvar => Some((lvar.as_str(), rvar.as_str())),
        _ => None,
    };
    if let Some((lvar, rvar)) = disjoint_scans {
        for conjunct in conjuncts {
            if matches_hash_join_key(conjunct, spec.left_key, spec.right_key) {
                continue;
            }
            if predicate_references_only_variable(conjunct, lvar) {
                left_conjuncts.push(conjunct);
            } else if predicate_references_only_variable(conjunct, rvar) {
                right_conjuncts.push(conjunct);
            } else {
                residual_conjuncts.push(conjunct);
            }
        }
    } else {
        residual_conjuncts = conjuncts;
    }
    let left_pred = combine_conjuncts(left_conjuncts);
    let left_pf = left_pred
        .as_ref()
        .and_then(|pred| property_filter_from_predicate(pred).ok());
    let right_pred = combine_conjuncts(right_conjuncts);
    let right_pf = right_pred
        .as_ref()
        .and_then(|pred| property_filter_from_predicate(pred).ok());
    let mut source = HashJoinFilteredSource {
        context,
        left: spec.left,
        left_filter: left_pred.as_ref().map(|pred| (pred, left_pf.as_ref())),
        right: spec.right,
        right_filter: right_pred.as_ref().map(|pred| (pred, right_pf.as_ref())),
    };
    let mut eval_pair = |probe: &Binding, build: &Binding| {
        spec.prepared_predicate
            .evaluate_pair_conjuncts_with_context(
                &residual_conjuncts,
                probe,
                build,
                context.task_context,
            )
    };
    context.observer.record_operator_start(spec.plan);
    let mut observed_emit = |batch: BindingBatch| {
        context
            .observer
            .record_operator_output(spec.plan, batch.len());
        emit(batch)
    };
    crate::blocking::stream_hash_join_batches_filtered(
        spec.plan,
        &mut source,
        context.kernel_context(),
        execution_limit,
        (!residual_conjuncts.is_empty()).then_some(&mut eval_pair),
        &mut observed_emit,
    )
}

pub fn try_stream_projection_output_rows(
    plan: BatchPlanRef<'_>,
    context: BatchReadContext<'_>,
    execution_limit: ExecutionLimit,
    emit: &mut dyn FnMut(crate::RowRef<'_>) -> Result<BatchControl>,
) -> Option<Result<BatchControl>> {
    let operator = plan.plan();
    let PhysicalPlan::ProjectExec { items, .. } = operator else {
        return None;
    };
    if execution_limit.output_rows == Some(0)
        || context.observer.seed_graph_scoring_input().is_some()
    {
        return None;
    }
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
    if crate::plan_analysis::active_project_early_items(operator).is_some()
        || crate::plan_analysis::active_project_skip_slot_values(operator).is_some()
        || crate::plan_analysis::active_rewrite_project_items(operator, items).is_some()
    {
        return None;
    }
    let mut source = PreparedTransformSource { context };
    let observer = context.observer;
    let mut observed_emit = |row: crate::RowRef<'_>| {
        let payload_bytes = row.iter().fold(0usize, |total, (name, value)| {
            total
                .saturating_add(name.len())
                .saturating_add(crate::binding::value_ref_payload_bytes(value))
        });
        observer.record_pipeline_batch_shape(1, payload_bytes);
        emit(row)
    };
    executor_transform::try_stream_projection_output_rows(
        operator,
        &mut source,
        context.kernel_context(),
        execution_limit,
        &mut observed_emit,
    )
}

pub(super) fn stream_projection_batches(
    plan: &PhysicalPlan,
    items: &[Projection],
    input: &PhysicalPlan,
    context: BatchReadContext<'_>,
    execution_limit: ExecutionLimit,
    emit: &mut dyn FnMut(BindingBatch) -> Result<BatchControl>,
) -> Result<BatchControl> {
    let early_items = crate::plan_analysis::active_project_early_items(plan);
    let effective_items = early_items.as_deref().unwrap_or(items);
    let skip_slot_values = crate::plan_analysis::active_project_skip_slot_values(plan);
    let rewritten_items = crate::plan_analysis::active_rewrite_project_items(plan, effective_items);
    let effective_items = rewritten_items.as_deref().unwrap_or(effective_items);
    if early_items.is_none()
        && skip_slot_values.is_none()
        && rewritten_items.is_none()
        && context.observer.seed_graph_scoring_input().is_none()
        && let Some(result) =
            try_stream_columnar_projection_batches(items, input, context, execution_limit, emit)
    {
        return result;
    }
    let live_slots = crate::plan_analysis::active_project_live_slots(plan);
    let mut source = PreparedTransformSource { context };
    executor_transform::stream_projection_batches_with_slot_policy(
        effective_items,
        input,
        executor_transform::ProjectionSlotPolicy {
            live_slots: live_slots.as_ref(),
            skip_slot_values: skip_slot_values.as_ref(),
        },
        &mut source,
        context.kernel_context(),
        execution_limit,
        emit,
    )
}

#[cfg_attr(not(target_arch = "wasm32"), stacksafe::stacksafe)]
pub(super) fn stream_limit_batches(
    plan: &PhysicalPlan,
    offset: usize,
    limit: Option<usize>,
    input: &PhysicalPlan,
    context: BatchReadContext<'_>,
    execution_limit: ExecutionLimit,
    emit: &mut dyn FnMut(BindingBatch) -> Result<BatchControl>,
) -> Result<BatchControl> {
    let mut source = PreparedTransformSource { context };
    if let Some(hydration) = crate::plan_analysis::active_deferred_hydration(plan) {
        let hydration_account = context
            .kernel_context()
            .source_account("LimitExec deferred hydration");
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
        return executor_transform::stream_limit_batches(
            offset,
            limit,
            input,
            &mut source,
            context.kernel_context(),
            execution_limit,
            &mut hydrating_emit,
        );
    }
    executor_transform::stream_limit_batches(
        offset,
        limit,
        input,
        &mut source,
        context.kernel_context(),
        execution_limit,
        emit,
    )
}

pub(super) fn stream_scoring_rerank_batches(
    input: &PhysicalPlan,
    score_column: &str,
    spec: &hawdb_core::graph_rag::ScoringSpec,
    limit: usize,
    context: BatchReadContext<'_>,
    execution_limit: ExecutionLimit,
    emit: &mut dyn FnMut(BindingBatch) -> Result<BatchControl>,
) -> Result<BatchControl> {
    let mut source = PreparedTransformSource { context };
    executor_transform::stream_scoring_rerank_batches(
        input,
        score_column,
        spec,
        limit,
        &mut source,
        context.kernel_context(),
        execution_limit,
        emit,
    )
}

pub(super) struct ScoringProgramBatchSpec<'a> {
    pub(super) input: &'a PhysicalPlan,
    pub(super) score_column: &'a str,
    pub(super) program: &'a hawdb_core::graph_rag::ScoringProgram,
    pub(super) reference_time_millis: u64,
    pub(super) limit: usize,
}

pub(super) fn stream_scoring_program_batches(
    spec: ScoringProgramBatchSpec<'_>,
    context: BatchReadContext<'_>,
    execution_limit: ExecutionLimit,
    emit: &mut dyn FnMut(BindingBatch) -> Result<BatchControl>,
) -> Result<BatchControl> {
    let mut source = PreparedTransformSource { context };
    executor_transform::stream_scoring_program_batches(
        spec.input,
        spec.score_column,
        spec.program,
        spec.reference_time_millis,
        spec.limit,
        &mut source,
        context.kernel_context(),
        execution_limit,
        emit,
    )
}
