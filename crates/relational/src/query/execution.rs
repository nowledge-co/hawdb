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

use super::{
    elapsed_nanos, execute_aggregate_select, execute_blocking_projection,
    execute_ordered_index_projection, execute_streaming_projection, format_relational_explain,
    plan_relational_execution_field_plan, planned_operator_cardinality_profiles_with_cost_contexts,
    prepared_access_descriptors, AdmittedRelationalExecution, BindingId, HawDBError, Instant,
    PlannedJoin, PreparedRelationalExecutionMode, PreparedRelationalSelect, QueryRows, RefCell,
    RelationalIndexRuntime, RelationalPhysicalJoinExecution, RelationalPipelineState,
    RelationalQueryLimits, RelationalQueryOutput, RelationalQueryStoreReader,
    RelationalRowExecutionEvidence, RelationalSqlStageTimings, Result, Value,
};
use hawdb_optimizer::RelationalJoinCostContexts;
use std::borrow::Cow;

pub(super) fn explain_select(
    prepared: &PreparedRelationalSelect,
    parameters: &[Value],
    limits: RelationalQueryLimits,
    cost_contexts: &RelationalJoinCostContexts,
    index_evidence: Vec<crate::index_runtime::RelationalIndexExecutionEvidence>,
) -> Result<RelationalQueryOutput> {
    let (access_path, join_access_paths) = prepared_access_descriptors(&prepared.access_plan);
    format_relational_explain(
        &prepared.statement,
        parameters,
        RelationalQueryOutput {
            rows: QueryRows::empty(),
            stage_timings: prepared.stage_timings,
            join_planning: prepared.join_planning.clone(),
            operator_cardinality_profiles:
                planned_operator_cardinality_profiles_with_cost_contexts(prepared, cost_contexts)?,
            intermediate_rows: 0,
            hydration: limits.hydration,
            access_path,
            join_access_paths,
            index_execution_evidence: index_evidence,
            row_execution_evidence: RelationalRowExecutionEvidence {
                runtime_path: "not_executed",
                ..RelationalRowExecutionEvidence::default()
            },
            search_index_scan: None,
            blocking_operator_memory_reports: Vec::new(),
        },
        false,
        limits,
    )
}

pub(super) fn execute_select_timed<'state>(
    prepared: &'state PreparedRelationalSelect,
    parameters: &[Value],
    execution: AdmittedRelationalExecution<'state, '_, impl RelationalQueryStoreReader>,
    subquery_filter: Option<&super::RelationalSubqueryFilter<'_>>,
) -> Result<RelationalQueryOutput> {
    let started = Instant::now();
    let mut output = execute_select_parts_with_filter(
        PreparedSelectParts {
            select: &prepared.statement,
            output_schema: &prepared.output_schema,
            access_plan: &prepared.access_plan,
            join_planning: Cow::Borrowed(&prepared.join_planning),
            execution: &prepared.execution,
            cached_field_plan: None,
            cached_streaming_projection: None,
        },
        parameters,
        execution,
        subquery_filter,
        None,
    )?;
    output.stage_timings = prepared.stage_timings;
    output.stage_timings.execute_nanos = elapsed_nanos(started);
    Ok(output)
}

pub(super) fn execute_select_owned_timed<'state>(
    prepared: PreparedRelationalSelect,
    parameters: &[Value],
    execution: AdmittedRelationalExecution<'state, '_, impl RelationalQueryStoreReader>,
    subquery_filter: Option<&super::RelationalSubqueryFilter<'_>>,
) -> Result<RelationalQueryOutput> {
    let started = Instant::now();
    let stage_timings = prepared.stage_timings;
    let mut output = execute_owned_select_parts(
        &prepared.statement,
        &prepared.output_schema,
        prepared.access_plan,
        prepared.join_planning,
        &prepared.execution,
        None,
        None,
        parameters,
        execution,
        subquery_filter,
    )?;
    output.stage_timings = stage_timings;
    output.stage_timings.execute_nanos = elapsed_nanos(started);
    Ok(output)
}

pub(super) fn execute_borrowed_select_timed<'state>(
    prepared: super::preparation::BorrowedPreparedSelect,
    parameters: &[Value],
    execution: AdmittedRelationalExecution<'state, '_, impl RelationalQueryStoreReader>,
) -> Result<RelationalQueryOutput> {
    let started = Instant::now();
    let trailing_pk_ordered_covering = prepared.execution.mode
        == PreparedRelationalExecutionMode::BlockingProjection
        && prepared.access_plan.base_access.descriptor.covering
        && execution
            .state
            .table_schema(&prepared.bound.statement.from_table().name)
            .is_some_and(|base_schema| {
                base_access_satisfies_order_with_trailing_pk(
                    &prepared.bound.statement,
                    base_schema,
                    &prepared.access_plan.base_access.descriptor,
                    &prepared.access_plan.base_access.access,
                )
            });
    let cached_field_plan = if (prepared.execution.mode
        == PreparedRelationalExecutionMode::StreamingProjection
        && !prepared.bound.statement.order_by.is_empty())
        || trailing_pk_ordered_covering
    {
        prepared.bound.ordered_field_plan.as_ref()
    } else {
        Some(&prepared.bound.field_plan)
    };
    let stage_timings = prepared.stage_timings;
    let mut output = execute_owned_select_parts(
        &prepared.bound.statement,
        &prepared.bound.output_schema,
        prepared.access_plan,
        prepared.join_planning,
        &prepared.execution,
        cached_field_plan,
        prepared.bound.streaming_projection.as_ref(),
        parameters,
        execution,
        None,
    )?;
    output.stage_timings = stage_timings;
    output.stage_timings.execute_nanos = elapsed_nanos(started);
    Ok(output)
}

#[allow(clippy::too_many_arguments)]
fn execute_owned_select_parts<'state>(
    select: &hawdb_sql::SelectStatement,
    output_schema: &hawdb_executor::QuerySchema,
    access_plan: crate::physical_plan::PreparedRelationalAccessPlan,
    join_planning: hawdb_optimizer::RelationalJoinPlanningOutcome,
    exec_descriptor: &crate::physical_plan::PreparedRelationalExecutionDescriptor,
    cached_field_plan: Option<&crate::field_plan::RelationalFieldPlan>,
    cached_streaming_projection: Option<&crate::streaming_projection::BoundStreamingProjection>,
    parameters: &[Value],
    execution: AdmittedRelationalExecution<'state, '_, impl RelationalQueryStoreReader>,
    subquery_filter: Option<&super::RelationalSubqueryFilter<'_>>,
) -> Result<RelationalQueryOutput> {
    let mut moved_single_profile = None;
    let mut output = execute_select_parts_with_filter(
        PreparedSelectParts {
            select,
            output_schema,
            access_plan: &access_plan,
            join_planning: Cow::Owned(join_planning),
            execution: exec_descriptor,
            cached_field_plan,
            cached_streaming_projection,
        },
        parameters,
        execution,
        subquery_filter,
        (exec_descriptor.mode != PreparedRelationalExecutionMode::Aggregate)
            .then_some(&mut moved_single_profile),
    )?;
    if moved_single_profile == Some(true) {
        output.access_path = crate::physical_plan::finish_single_table_access_ownership(
            access_plan,
            &mut output.operator_cardinality_profiles[0],
        )?;
    }
    Ok(output)
}

#[cfg(test)]
pub(super) fn execute_select<'state>(
    prepared: &'state PreparedRelationalSelect,
    parameters: &[Value],
    execution: AdmittedRelationalExecution<'state, '_, impl RelationalQueryStoreReader>,
) -> Result<RelationalQueryOutput> {
    execute_select_parts_with_filter(
        PreparedSelectParts {
            select: &prepared.statement,
            output_schema: &prepared.output_schema,
            access_plan: &prepared.access_plan,
            join_planning: Cow::Borrowed(&prepared.join_planning),
            execution: &prepared.execution,
            cached_field_plan: None,
            cached_streaming_projection: None,
        },
        parameters,
        execution,
        None,
        None,
    )
}

struct PreparedSelectParts<'state> {
    select: &'state hawdb_sql::SelectStatement,
    output_schema: &'state hawdb_executor::QuerySchema,
    access_plan: &'state crate::physical_plan::PreparedRelationalAccessPlan,
    join_planning: Cow<'state, hawdb_optimizer::RelationalJoinPlanningOutcome>,
    execution: &'state crate::physical_plan::PreparedRelationalExecutionDescriptor,
    cached_field_plan: Option<&'state crate::field_plan::RelationalFieldPlan>,
    cached_streaming_projection:
        Option<&'state crate::streaming_projection::BoundStreamingProjection>,
}

fn execute_select_parts_with_filter<'state>(
    prepared: PreparedSelectParts<'_>,
    parameters: &[Value],
    execution: AdmittedRelationalExecution<'state, '_, impl RelationalQueryStoreReader>,
    subquery_filter: Option<&super::RelationalSubqueryFilter<'_>>,
    defer_single_table_ownership: Option<&mut Option<bool>>,
) -> Result<RelationalQueryOutput> {
    let select = prepared.select;
    let output_schema = prepared.output_schema;
    let join_planning = prepared.join_planning;
    let default_cost_contexts = RelationalJoinCostContexts::default();
    let cost_contexts = execution
        .planning_snapshot
        .as_ref()
        .map_or(&default_cost_contexts, |snapshot| &snapshot.cost_contexts);
    let physical_plan = prepared.access_plan.physical_join_plan()?;
    let (operator_cardinality_profiles, deferred_single) = if defer_single_table_ownership.is_some()
        && let Some(placeholder) =
            crate::physical_plan::single_table_cardinality_profile_placeholder(
                physical_plan,
                cost_contexts,
            )? {
        (vec![placeholder], true)
    } else {
        (
            crate::physical_plan::planned_tree_operator_cardinality_profiles_with_cost_contexts(
                physical_plan,
                cost_contexts,
            )?,
            false,
        )
    };
    if let Some(flag) = defer_single_table_ownership {
        *flag = Some(deferred_single);
    }
    let AdmittedRelationalExecution {
        state,
        index_read_mode,
        row_read_mode,
        limits,
        execution_memory,
        memory_ledger,
        task_context,
        index_read_context,
        planning_snapshot,
    } = execution;
    let base_schema = state
        .table_schema(&select.from_table().name)
        .ok_or_else(|| {
            HawDBError::Semantic(format!(
                "unknown relational table {}",
                select.from_table().name
            ))
        })?;
    let base_qualifier = select
        .from_alias
        .as_deref()
        .unwrap_or(select.from_table().name.as_str());
    let base_access = prepared.access_plan.effective_base_access();
    let (access_path, join_access_paths) = if deferred_single {
        (
            crate::physical_plan::empty_access_path_descriptor(),
            Vec::new(),
        )
    } else {
        prepared_access_descriptors(prepared.access_plan)
    };
    let mut planned_joins = Vec::with_capacity(select.joins.len());
    for (index, (join, join_access)) in select
        .joins
        .iter()
        .zip(&prepared.access_plan.join_accesses)
        .enumerate()
    {
        let join_schema = state.table_schema(&join.table.name).ok_or_else(|| {
            HawDBError::Semantic(format!("unknown relational table {}", join.table.name))
        })?;
        let qualifier = join
            .alias
            .clone()
            .unwrap_or_else(|| join.table.name.clone());
        planned_joins.push(PlannedJoin {
            binding: BindingId::new(u32::try_from(index.saturating_add(1)).map_err(|_| {
                HawDBError::Execution(
                    "relational planned join exceeds the binding-id range".to_string(),
                )
            })?),
            join,
            schema: join_schema,
            qualifier,
            access: join_access.access.clone(),
        });
    }
    let default_task = hawdb_core::RuntimeTaskContext::without_deadline(
        hawdb_core::RuntimeCancellationToken::uncancelled(),
    );
    let row_task = task_context.unwrap_or(&default_task);
    let base_descriptor = &prepared.access_plan.base_access.descriptor;
    let trailing_pk_ordered_index = prepared.execution.mode
        == PreparedRelationalExecutionMode::BlockingProjection
        && base_access_satisfies_order_with_trailing_pk(
            select,
            base_schema,
            base_descriptor,
            base_access,
        );
    let effective_mode = if trailing_pk_ordered_index {
        if base_descriptor.covering {
            PreparedRelationalExecutionMode::StreamingProjection
        } else {
            PreparedRelationalExecutionMode::OrderedIndexProjection
        }
    } else {
        prepared.execution.mode
    };
    let field_plan = match prepared.cached_field_plan {
        Some(cached) => cached.clone(),
        None => plan_relational_execution_field_plan(
            select,
            state,
            effective_mode == PreparedRelationalExecutionMode::StreamingProjection
                && !select.order_by.is_empty(),
        )?,
    };
    let (row_runtime, index_context) = match planning_snapshot {
        Some(snapshot) => (
            row_read_mode.open_runtime_with_snapshot(
                state,
                snapshot.reader,
                field_plan,
                limits.row_read,
                limits.hydration,
                row_task,
            )?,
            snapshot.index_context,
        ),
        None => (
            row_read_mode.open_runtime(
                state,
                field_plan,
                limits.row_read,
                limits.hydration,
                row_task,
            )?,
            match index_read_context {
                Some(shared) => crate::index_runtime::RelationalIndexRuntimeContext::with_shared(
                    shared,
                    row_task.clone(),
                ),
                None => crate::index_runtime::RelationalIndexRuntimeContext::new(
                    limits.index_read,
                    row_task.clone(),
                ),
            },
        ),
    };
    let mut pipeline = RelationalPipelineState::new(
        task_context,
        limits,
        execution_memory.batch_rows,
        operator_cardinality_profiles,
    );
    let index_runtime =
        RelationalIndexRuntime::with_context(index_read_mode, limits.index_read, index_context);
    let physical_execution = RelationalPhysicalJoinExecution {
        tree: prepared.access_plan.physical_join_plan()?,
        memory: execution_memory,
        memory_ledger: &memory_ledger,
        reports: RefCell::new(Vec::new()),
    };
    let binding_metas = super::build_binding_metas(
        state,
        base_schema,
        base_qualifier,
        &planned_joins,
        Some(&physical_execution),
    )?;
    let scan = super::RelationalQueryScanContext {
        select,
        parameters,
        state,
        base_schema,
        base_qualifier,
        base_access,
        joins: &planned_joins,
        tree_execution: Some(&physical_execution),
        binding_metas: &binding_metas,
        index_runtime: &index_runtime,
        row_runtime: &row_runtime,
        subquery_filter,
    };
    let env = super::RelationalExecutionEnv {
        limits,
        execution_memory,
        memory_ledger: &memory_ledger,
    };
    if effective_mode == PreparedRelationalExecutionMode::OrderedIndexProjection {
        let output = execute_ordered_index_projection(
            output_schema,
            prepared.cached_streaming_projection,
            scan,
            &mut pipeline,
            env,
        )?;
        pipeline.finish()?;
        return Ok(RelationalQueryOutput {
            rows: output.rows,
            stage_timings: RelationalSqlStageTimings::default(),
            join_planning: join_planning.into_owned(),
            operator_cardinality_profiles: pipeline.take_operator_cardinality_profiles(),
            intermediate_rows: pipeline.intermediate_rows,
            hydration: row_runtime.hydration(),
            access_path,
            join_access_paths,
            index_execution_evidence: index_runtime.evidence(),
            row_execution_evidence: row_runtime.evidence(),
            search_index_scan: None,
            blocking_operator_memory_reports: output.blocking_operator_memory_reports,
        });
    }
    if effective_mode == PreparedRelationalExecutionMode::StreamingProjection {
        let mut output = execute_streaming_projection(
            output_schema,
            prepared.cached_streaming_projection,
            scan,
            &mut pipeline,
            limits,
            &memory_ledger,
        )?;
        output
            .blocking_operator_memory_reports
            .extend(physical_execution.take_reports());
        pipeline.finish()?;
        return Ok(RelationalQueryOutput {
            rows: output.rows,
            stage_timings: RelationalSqlStageTimings::default(),
            join_planning: join_planning.into_owned(),
            operator_cardinality_profiles: pipeline.take_operator_cardinality_profiles(),
            intermediate_rows: pipeline.intermediate_rows,
            hydration: row_runtime.hydration(),
            access_path,
            join_access_paths,
            index_execution_evidence: index_runtime.evidence(),
            row_execution_evidence: row_runtime.evidence(),
            search_index_scan: None,
            blocking_operator_memory_reports: output.blocking_operator_memory_reports,
        });
    }

    if prepared.execution.mode == PreparedRelationalExecutionMode::Aggregate {
        let mut output = execute_aggregate_select(
            output_schema,
            scan,
            &mut pipeline,
            env,
            super::aggregate::AggregateAccessMetadata {
                access_path,
                join_access_paths,
                join_planning: &join_planning,
            },
        )?;
        output
            .blocking_operator_memory_reports
            .extend(physical_execution.take_reports());
        return Ok(output);
    }

    let mut output = execute_blocking_projection(output_schema, scan, &mut pipeline, env)?;
    output
        .blocking_operator_memory_reports
        .extend(physical_execution.take_reports());
    pipeline.finish()?;
    Ok(RelationalQueryOutput {
        rows: output.rows,
        stage_timings: RelationalSqlStageTimings::default(),
        join_planning: join_planning.into_owned(),
        operator_cardinality_profiles: pipeline.take_operator_cardinality_profiles(),
        intermediate_rows: pipeline.intermediate_rows,
        hydration: row_runtime.hydration(),
        access_path,
        join_access_paths,
        index_execution_evidence: index_runtime.evidence(),
        row_execution_evidence: row_runtime.evidence(),
        search_index_scan: None,
        blocking_operator_memory_reports: output.blocking_operator_memory_reports,
    })
}

fn base_access_satisfies_order_with_trailing_pk(
    select: &hawdb_sql::SelectStatement,
    base_schema: &hawdb_storage::relational::RelationalTableSchema,
    descriptor: &hawdb_optimizer::RelationalAccessPathDescriptor,
    base_access: &crate::physical_plan::RelationalBaseAccess,
) -> bool {
    if select.order_by.is_empty()
        || select.distinct
        || !select.joins.is_empty()
        || select.subquery_predicate.is_some()
        || !select.group_by.is_empty()
        || select.having.is_some()
        || select
            .projection
            .iter()
            .any(super::projection_contains_aggregate)
        || descriptor.kind != hawdb_optimizer::RelationalAccessPathKind::Index
        || descriptor.reverse_order
        || !matches!(
            base_access,
            crate::physical_plan::RelationalBaseAccess::Index { .. }
        )
    {
        return false;
    }
    let Ok(access_order_by) = crate::field_plan::resolved_access_order_by(select) else {
        return false;
    };
    if access_order_by.len() != select.order_by.len() {
        return false;
    }
    let table = &select.from_table().name;
    let qualifier = select.from_alias.as_deref().unwrap_or(table.as_str());
    let predicate_covered =
        hawdb_optimizer::relational_sargability::predicate_is_covered_by_equalities(
            select.selection.as_ref(),
            &descriptor.access_columns,
            table,
            qualifier,
        ) || descriptor.range.as_ref().is_some_and(|range| {
            hawdb_optimizer::relational_sargability::predicate_is_covered_by_range(
                select.selection.as_ref(),
                &descriptor.access_columns,
                &range.column,
                table,
                qualifier,
            )
        });
    predicate_covered
        && super::access::secondary_index_satisfies_full_order_with_trailing_pk(
            &access_order_by,
            &descriptor.index_columns,
            descriptor.equality_prefix_len,
            base_schema,
            table,
            qualifier,
            descriptor.range.as_ref().map(|range| range.column.as_str()),
        )
}
