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

use std::cmp::Ordering;
use std::collections::hash_map::RandomState;
use std::collections::HashMap;
use std::hash::{BuildHasher, BuildHasherDefault, Hash, Hasher};

use super::expression::resolve_column_with_type;
use super::{
    aggregate_group_base_memory_bytes, bind_bound, charge_aggregate_memory, map_payload_bytes,
    push_relational_output, relational_locator_layout,
    relational_physical_join_plan_locator_layout, resolve_column, stream_distinct_batches,
    typed_row_set_locator, visit_relational_rows, with_typed_locator_bound_row_mode,
    AggregateProjectionState, BTreeMap, BatchControl, BlockingExecutionContext, Catalog,
    ColumnarAggregateExecutor, DistinctAggregateValueBatchSource, ExecutionLimit, ExternalTopN,
    HawDBError, OperatorMemoryTracker, PlannedJoin, QueryMemoryClass, QueryMemoryLedger, QueryRows,
    QuerySchema, RelationalAccessPathDescriptor, RelationalBaseAccess, RelationalBlockingObserver,
    RelationalIndexRuntime, RelationalJoinPlanningOutcome, RelationalPhysicalJoinExecution,
    RelationalPipelineState, RelationalQueryLimits, RelationalQueryOutput, RelationalRowRuntime,
    RelationalSortKey, RelationalSortRecord, RelationalSqlStageTimings, RelationalState,
    RelationalTableSchema, RelationalValue, Result, Row, SelectStatement, SqlColumnRef,
    SqlNullOrder, SqlOrderDirection, SqlPredicate, Value,
};
pub(super) use crate::field_plan::single_count_distinct_column;

pub(super) fn finish_fromless_group(
    select: &SelectStatement,
    parameters: &[Value],
    state: &RelationalState,
    bound: &super::BoundRow<'_>,
    qualifies: bool,
    ledger: &QueryMemoryLedger,
    resources: &super::RelationalQueryResourceContext<'_>,
) -> Result<(Row, super::BlockingOperatorMemoryReport)> {
    let memory = resources.execution_memory;
    let mut tracker = OperatorMemoryTracker::with_account(
        memory.blocking_operator_bytes,
        ledger.account(
            QueryMemoryClass::BlockingState,
            "RelationalAggregate",
            memory.blocking_operator_bytes,
        ),
    );
    let mut group = super::having::projection_template(select, parameters, state)?;
    charge_aggregate_memory(aggregate_group_base_memory_bytes(&[], &group), &mut tracker)?;
    if qualifies {
        for projection in &mut group {
            let delta = projection.update(
                &|column| resolve_column_with_type(bound, column),
                parameters,
            )?;
            tracker.release(delta.released_bytes);
            charge_aggregate_memory(delta.added_bytes, &mut tracker)?;
        }
    }
    let row = group
        .into_iter()
        .map(AggregateProjectionState::finish)
        .collect::<Result<Row>>()?;
    let report = hawdb_executor::blocking::in_memory_report(
        "RelationalAggregateExec",
        &tracker,
        tracker.peak_bytes,
        usize::from(qualifies),
        memory,
    );
    Ok((row, report))
}

#[allow(clippy::too_many_arguments)]
pub(super) fn execute_aggregate_select<'a>(
    select: &'a SelectStatement,
    output_schema: &QuerySchema,
    parameters: &'a [Value],
    state: &'a RelationalState,
    base_schema: &'a RelationalTableSchema,
    base_qualifier: &'a str,
    base_access: &'a RelationalBaseAccess,
    joins: &'a [PlannedJoin<'a>],
    tree_execution: Option<&RelationalPhysicalJoinExecution<'a>>,
    pipeline: &mut RelationalPipelineState<'a>,
    index_runtime: &RelationalIndexRuntime<
        'a,
        impl crate::index_runtime::RelationalIndexStoreReader,
    >,
    row_runtime: &RelationalRowRuntime<'a>,
    limits: RelationalQueryLimits,
    execution_memory: &hawdb_executor::ExecutionMemoryConfig,
    memory_ledger: &QueryMemoryLedger,
    access_path: RelationalAccessPathDescriptor,
    join_access_paths: Vec<RelationalAccessPathDescriptor>,
    join_planning: &RelationalJoinPlanningOutcome,
    subquery_filter: Option<&super::RelationalSubqueryFilter<'_>>,
) -> Result<RelationalQueryOutput> {
    if let Some((column, output_name, filter)) = single_count_distinct_column(select) {
        return execute_single_count_distinct(
            select,
            output_schema,
            column,
            output_name,
            filter,
            parameters,
            state,
            base_schema,
            base_qualifier,
            base_access,
            joins,
            tree_execution,
            pipeline,
            index_runtime,
            row_runtime,
            limits,
            execution_memory,
            memory_ledger,
            access_path,
            join_access_paths,
            join_planning,
            subquery_filter,
        );
    }
    if !select.group_by.is_empty() {
        return execute_grouped_aggregate(
            select,
            output_schema,
            parameters,
            state,
            base_schema,
            base_qualifier,
            base_access,
            joins,
            tree_execution,
            pipeline,
            index_runtime,
            row_runtime,
            limits,
            execution_memory,
            memory_ledger,
            access_path,
            join_access_paths,
            join_planning,
            subquery_filter,
        );
    }
    if !select.order_by.is_empty() || select.distinct {
        return Err(HawDBError::Semantic(
            "aggregate SELECT does not yet support statement DISTINCT or ORDER BY".to_string(),
        ));
    }
    if let Some(mut aggregate) = ColumnarAggregateExecutor::try_new(
        select,
        base_schema,
        &select.from_table().name,
        base_qualifier,
        joins.is_empty(),
        execution_memory.batch_rows.get(),
        execution_memory.batch_payload_bytes,
        memory_ledger,
    )? {
        let mut memory_tracker = OperatorMemoryTracker::with_account(
            execution_memory.blocking_operator_bytes,
            memory_ledger.account(
                QueryMemoryClass::BlockingState,
                "RelationalColumnarAggregate",
                execution_memory.blocking_operator_bytes,
            ),
        );
        charge_aggregate_memory(aggregate.blocking_state_bytes(), &mut memory_tracker)?;
        let mut aggregate_input_rows = 0usize;
        visit_relational_rows(
            select,
            parameters,
            state,
            base_schema,
            base_qualifier,
            base_access,
            joins,
            tree_execution,
            pipeline,
            index_runtime,
            row_runtime,
            subquery_filter,
            &mut |row| {
                aggregate_input_rows = aggregate_input_rows.saturating_add(1);
                aggregate.push(|column| resolve_column(&row, column))?;
                Ok(true)
            },
        )?;
        pipeline.finish()?;
        let intermediate_rows = pipeline.intermediate_rows;
        let finished = aggregate.finish()?;
        let offset = usize::try_from(bind_bound(select.offset, parameters, "OFFSET")?.unwrap_or(0))
            .map_err(|_| HawDBError::Semantic("SQL OFFSET is too large".to_string()))?;
        let requested = bind_bound(select.limit, parameters, "LIMIT")?
            .map(|value| usize::try_from(value).unwrap_or(usize::MAX))
            .unwrap_or(usize::MAX);
        let mut rows = Vec::new();
        if offset == 0 && requested != 0 {
            if limits.max_output_rows == 0 {
                return Err(HawDBError::read_budget_exceeded(
                    hawdb_core::ReadBudgetResource::Rows,
                    0,
                    "relational SQL output exceeds max_output_rows 0",
                ));
            }
            let row = finished.into_iter().collect::<Row>();
            if map_payload_bytes(&row) > limits.max_output_payload_bytes {
                return Err(HawDBError::read_budget_exceeded(
                    hawdb_core::ReadBudgetResource::PayloadBytes,
                    limits.max_output_payload_bytes,
                    format!(
                        "relational SQL output exceeds max_output_payload_bytes {}",
                        limits.max_output_payload_bytes
                    ),
                ));
            }
            rows.push(row);
        }
        return Ok(RelationalQueryOutput {
            rows: QueryRows::try_from_named_rows(output_schema.clone(), rows)?,
            stage_timings: RelationalSqlStageTimings::default(),
            join_planning: join_planning.clone(),
            operator_cardinality_profiles: pipeline.operator_cardinality_profiles(),
            intermediate_rows,
            hydration: row_runtime.hydration(),
            access_path,
            join_access_paths,
            index_execution_evidence: index_runtime.evidence(),
            row_execution_evidence: row_runtime.evidence(),
            search_index_scan: None,
            blocking_operator_memory_reports: vec![hawdb_executor::blocking::in_memory_report(
                "RelationalAggregateExec",
                &memory_tracker,
                memory_tracker.peak_bytes,
                aggregate_input_rows,
                execution_memory,
            )],
        });
    }
    debug_assert!(select.group_by.is_empty());
    let mut group = super::having::projection_template(select, parameters, state)?;
    let mut memory_tracker = OperatorMemoryTracker::with_account(
        execution_memory.blocking_operator_bytes,
        memory_ledger.account(
            QueryMemoryClass::BlockingState,
            "RelationalAggregate",
            execution_memory.blocking_operator_bytes,
        ),
    );
    let mut aggregate_input_rows = 0usize;
    charge_aggregate_memory(
        aggregate_group_base_memory_bytes(&[], &group),
        &mut memory_tracker,
    )?;
    visit_relational_rows(
        select,
        parameters,
        state,
        base_schema,
        base_qualifier,
        base_access,
        joins,
        tree_execution,
        pipeline,
        index_runtime,
        row_runtime,
        subquery_filter,
        &mut |row| {
            aggregate_input_rows = aggregate_input_rows.saturating_add(1);
            for projection in &mut group {
                let delta = projection
                    .update(&|column| resolve_column_with_type(&row, column), parameters)?;
                memory_tracker.release(delta.released_bytes);
                charge_aggregate_memory(delta.added_bytes, &mut memory_tracker)?;
            }
            Ok(true)
        },
    )?;
    pipeline.finish()?;
    let intermediate_rows = pipeline.intermediate_rows;
    if 1 > limits.max_intermediate_rows {
        return Err(HawDBError::Execution(format!(
            "relational aggregate groups exceed max_intermediate_rows {}",
            limits.max_intermediate_rows
        )));
    }
    let offset = bind_bound(select.offset, parameters, "OFFSET")?.unwrap_or(0);
    let limit = bind_bound(select.limit, parameters, "LIMIT")?;
    let offset = usize::try_from(offset)
        .map_err(|_| HawDBError::Semantic("SQL OFFSET is too large".to_string()))?;
    let limit = limit
        .map(|value| usize::try_from(value).unwrap_or(usize::MAX))
        .unwrap_or(usize::MAX);
    let mut output = Vec::new();
    let mut payload_bytes = 0usize;
    if let Some(projections) = super::having::filter_group(group)?
        && offset == 0
        && limit > 0
    {
        if limits.max_output_rows == 0 {
            return Err(HawDBError::read_budget_exceeded(
                hawdb_core::ReadBudgetResource::Rows,
                0,
                "relational SQL output exceeds max_output_rows 0",
            ));
        }
        let mut row = Row::new();
        for projection in projections {
            let (name, value) = projection.finish()?;
            if row.insert(name.clone(), value).is_some() {
                return Err(HawDBError::Semantic(format!(
                    "relational projection contains duplicate output column {name}"
                )));
            }
        }
        payload_bytes = payload_bytes.saturating_add(map_payload_bytes(&row));
        if payload_bytes > limits.max_output_payload_bytes {
            return Err(HawDBError::read_budget_exceeded(
                hawdb_core::ReadBudgetResource::PayloadBytes,
                limits.max_output_payload_bytes,
                format!(
                    "relational SQL output exceeds max_output_payload_bytes {}",
                    limits.max_output_payload_bytes
                ),
            ));
        }
        output.push(row);
    }
    Ok(RelationalQueryOutput {
        rows: QueryRows::try_from_named_rows(output_schema.clone(), output)?,
        stage_timings: RelationalSqlStageTimings::default(),
        join_planning: join_planning.clone(),
        operator_cardinality_profiles: pipeline.operator_cardinality_profiles(),
        intermediate_rows,
        hydration: row_runtime.hydration(),
        access_path,
        join_access_paths,
        index_execution_evidence: index_runtime.evidence(),
        row_execution_evidence: row_runtime.evidence(),
        search_index_scan: None,
        blocking_operator_memory_reports: vec![hawdb_executor::blocking::in_memory_report(
            "RelationalAggregateExec",
            &memory_tracker,
            memory_tracker.peak_bytes,
            aggregate_input_rows,
            execution_memory,
        )],
    })
}

#[allow(clippy::too_many_arguments)]
pub(super) fn execute_single_count_distinct<'a>(
    select: &'a SelectStatement,
    output_schema: &QuerySchema,
    column: &'a SqlColumnRef,
    output_name: String,
    filter: Option<&'a SqlPredicate>,
    parameters: &'a [Value],
    state: &'a RelationalState,
    base_schema: &'a RelationalTableSchema,
    base_qualifier: &'a str,
    base_access: &'a RelationalBaseAccess,
    joins: &'a [PlannedJoin<'a>],
    tree_execution: Option<&RelationalPhysicalJoinExecution<'a>>,
    pipeline: &mut RelationalPipelineState<'a>,
    index_runtime: &RelationalIndexRuntime<
        'a,
        impl crate::index_runtime::RelationalIndexStoreReader,
    >,
    row_runtime: &RelationalRowRuntime<'a>,
    limits: RelationalQueryLimits,
    execution_memory: &hawdb_executor::ExecutionMemoryConfig,
    memory_ledger: &QueryMemoryLedger,
    access_path: RelationalAccessPathDescriptor,
    join_access_paths: Vec<RelationalAccessPathDescriptor>,
    join_planning: &RelationalJoinPlanningOutcome,
    subquery_filter: Option<&super::RelationalSubqueryFilter<'_>>,
) -> Result<RelationalQueryOutput> {
    let input_plan = ();
    let catalog = Catalog::default();
    let observer = RelationalBlockingObserver::default();
    let task_context = pipeline.task_context;
    let mut source = DistinctAggregateValueBatchSource {
        select,
        column,
        filter,
        parameters,
        state,
        base_schema,
        base_qualifier,
        base_access,
        joins,
        tree_execution,
        pipeline,
        index_runtime,
        row_runtime,
        batch_rows: execution_memory.batch_rows.get(),
        batch_memory: execution_memory.batch_payload_bytes,
        memory_ledger,
        subquery_filter,
    };
    let mut count = 0usize;
    stream_distinct_batches(
        &input_plan,
        &mut source,
        BlockingExecutionContext {
            catalog: &catalog,
            memory: execution_memory,
            memory_ledger,
            task_context,
            observer: &observer,
            graph: None,
        },
        ExecutionLimit::unlimited(),
        &mut |batch| {
            count = count.saturating_add(batch.len());
            Ok(BatchControl::Continue)
        },
    )?;
    pipeline.finish()?;
    let row = BTreeMap::from([(
        output_name,
        Value::Int(i64::try_from(count).unwrap_or(i64::MAX)),
    )]);
    if map_payload_bytes(&row) > limits.max_output_payload_bytes {
        return Err(HawDBError::read_budget_exceeded(
            hawdb_core::ReadBudgetResource::PayloadBytes,
            limits.max_output_payload_bytes,
            format!(
                "relational SQL output exceeds max_output_payload_bytes {}",
                limits.max_output_payload_bytes
            ),
        ));
    }
    if limits.max_output_rows == 0 {
        return Err(HawDBError::read_budget_exceeded(
            hawdb_core::ReadBudgetResource::Rows,
            0,
            "relational SQL output exceeds max_output_rows 0",
        ));
    }
    Ok(RelationalQueryOutput {
        rows: QueryRows::try_from_named_rows(output_schema.clone(), vec![row])?,
        stage_timings: RelationalSqlStageTimings::default(),
        join_planning: join_planning.clone(),
        operator_cardinality_profiles: pipeline.operator_cardinality_profiles(),
        intermediate_rows: pipeline.intermediate_rows,
        hydration: row_runtime.hydration(),
        access_path,
        join_access_paths,
        index_execution_evidence: index_runtime.evidence(),
        row_execution_evidence: row_runtime.evidence(),
        search_index_scan: None,
        blocking_operator_memory_reports: observer.reports.into_inner(),
    })
}

#[allow(clippy::too_many_arguments)]
pub(super) fn execute_grouped_aggregate<'a>(
    select: &'a SelectStatement,
    output_schema: &QuerySchema,
    parameters: &'a [Value],
    state: &'a RelationalState,
    base_schema: &'a RelationalTableSchema,
    base_qualifier: &'a str,
    base_access: &'a RelationalBaseAccess,
    joins: &'a [PlannedJoin<'a>],
    tree_execution: Option<&RelationalPhysicalJoinExecution<'a>>,
    pipeline: &mut RelationalPipelineState<'a>,
    index_runtime: &RelationalIndexRuntime<
        'a,
        impl crate::index_runtime::RelationalIndexStoreReader,
    >,
    row_runtime: &RelationalRowRuntime<'a>,
    limits: RelationalQueryLimits,
    execution_memory: &hawdb_executor::ExecutionMemoryConfig,
    memory_ledger: &QueryMemoryLedger,
    access_path: RelationalAccessPathDescriptor,
    join_access_paths: Vec<RelationalAccessPathDescriptor>,
    join_planning: &RelationalJoinPlanningOutcome,
    subquery_filter: Option<&super::RelationalSubqueryFilter<'_>>,
) -> Result<RelationalQueryOutput> {
    if !select.order_by.is_empty() || select.distinct {
        return Err(HawDBError::Semantic(
            "aggregate SELECT does not yet support statement DISTINCT or ORDER BY".to_string(),
        ));
    }
    let projection_template = super::having::projection_template(select, parameters, state)?;
    let mut offset = usize::try_from(bind_bound(select.offset, parameters, "OFFSET")?.unwrap_or(0))
        .map_err(|_| HawDBError::Semantic("SQL OFFSET is too large".to_string()))?;
    let requested = bind_bound(select.limit, parameters, "LIMIT")?
        .map(|value| {
            usize::try_from(value)
                .map_err(|_| HawDBError::Semantic("SQL LIMIT is too large".to_string()))
        })
        .transpose()?
        .unwrap_or(usize::MAX);
    let detection_limit = requested.min(limits.max_output_rows.saturating_add(1));

    // Fast path (#2206): accumulate groups directly in an admitted in-memory
    // hash table so low- and medium-cardinality GROUP BY queries avoid O(N log N)
    // external sorting and N primary-key storage re-fetches. If multi-group state
    // would exceed blocking_operator_bytes (or shared query memory), release the
    // hash table cleanly and fall back to the sort-based ExternalTopN path.
    let pipeline_snapshot = pipeline.clone();
    let hash_inputs = GroupedAggregateScanInputs {
        select,
        projection_template: &projection_template,
        parameters,
        state,
        base_schema,
        base_qualifier,
        base_access,
        joins,
        tree_execution,
        index_runtime,
        row_runtime,
        execution_memory,
        memory_ledger,
        subquery_filter,
    };
    let hash_outcome = execute_grouped_aggregate_in_memory(&hash_inputs, pipeline)?;
    if let InMemoryHashAggregateOutcome::Completed {
        mut entries,
        tracker,
        input_rows,
    } = hash_outcome
    {
        pipeline.finish()?;
        // Sort only the G distinct groups in ascending group-key order (NULLS LAST)
        // to match the sort-based path deterministically.
        entries.sort_by(|left, right| compare_group_keys(&left.key, &right.key));
        let mut output = Vec::new();
        let mut payload_bytes = 0usize;
        for entry in entries {
            let states = entry.state?;
            if !emit_aggregate_group(
                states,
                &mut offset,
                requested,
                detection_limit,
                limits,
                &mut payload_bytes,
                &mut output,
            )? {
                break;
            }
        }
        return Ok(RelationalQueryOutput {
            rows: QueryRows::try_from_named_rows(output_schema.clone(), output)?,
            stage_timings: RelationalSqlStageTimings::default(),
            join_planning: join_planning.clone(),
            operator_cardinality_profiles: pipeline.operator_cardinality_profiles(),
            intermediate_rows: pipeline.intermediate_rows,
            hydration: row_runtime.hydration(),
            access_path,
            join_access_paths,
            index_execution_evidence: index_runtime.evidence(),
            row_execution_evidence: row_runtime.evidence(),
            search_index_scan: None,
            blocking_operator_memory_reports: vec![hawdb_executor::blocking::in_memory_report(
                "RelationalAggregateExec",
                &tracker,
                tracker.peak_bytes,
                input_rows,
                execution_memory,
            )],
        });
    }
    *pipeline = pipeline_snapshot;

    let observer = RelationalBlockingObserver::default();
    let task_context = pipeline.task_context;
    let locator_layout = match tree_execution {
        Some(execution) => relational_physical_join_plan_locator_layout(state, execution.tree)?,
        None => relational_locator_layout(
            &select.from_table().name,
            base_qualifier,
            base_schema,
            joins,
        )?,
    };
    let mut order = ExternalTopN::new(
        "SortExec",
        "relational-group-sort",
        0,
        usize::MAX,
        execution_memory,
        memory_ledger,
        task_context,
    );
    let mut input_rows = 0usize;
    visit_relational_rows(
        select,
        parameters,
        state,
        base_schema,
        base_qualifier,
        base_access,
        joins,
        tree_execution,
        pipeline,
        index_runtime,
        row_runtime,
        subquery_filter,
        &mut |row| {
            let sort_keys = select
                .group_by
                .iter()
                .map(|column| {
                    RelationalSortKey::new(
                        resolve_column(&row, column)?.clone(),
                        SqlOrderDirection::Asc,
                        SqlNullOrder::DialectDefault,
                    )
                })
                .collect::<Result<Vec<_>>>()?;
            order.push(RelationalSortRecord::new(
                sort_keys,
                typed_row_set_locator(&row)?,
            ))?;
            input_rows = input_rows.saturating_add(1);
            Ok(true)
        },
    )?;
    let mut current_key = None::<Vec<RelationalValue>>;
    let mut current_group = None::<Vec<AggregateProjectionState>>;
    let mut tracker = OperatorMemoryTracker::with_account(
        execution_memory.blocking_operator_bytes,
        memory_ledger.account(
            QueryMemoryClass::BlockingState,
            "RelationalGroupedAggregate",
            execution_memory.blocking_operator_bytes,
        ),
    );
    let mut output = Vec::new();
    let mut payload_bytes = 0usize;
    let mut stopped = false;
    let sort_report = order.finish(|record| {
        let locator = record.into_locator();
        let keep_going = with_typed_locator_bound_row_mode(
            &locator,
            &locator_layout,
            row_runtime,
            select.having.is_none(),
            |row| {
                let key = select
                    .group_by
                    .iter()
                    .map(|column| resolve_column(row, column).cloned())
                    .collect::<Result<Vec<_>>>()?;
                if current_key.as_ref() != Some(&key) {
                    if let Some(group) = current_group.take()
                        && !emit_aggregate_group(
                            group,
                            &mut offset,
                            requested,
                            detection_limit,
                            limits,
                            &mut payload_bytes,
                            &mut output,
                        )?
                    {
                        return Ok(false);
                    }
                    tracker.reset();
                    charge_aggregate_memory(
                        aggregate_group_base_memory_bytes(&key, &projection_template),
                        &mut tracker,
                    )?;
                    current_key = Some(key);
                    current_group = Some(projection_template.clone());
                }
                let group = current_group
                    .as_mut()
                    .expect("grouped aggregate initialized current group");
                for projection in group {
                    let delta = projection
                        .update(&|column| resolve_column_with_type(row, column), parameters)?;
                    tracker.release(delta.released_bytes);
                    charge_aggregate_memory(delta.added_bytes, &mut tracker)?;
                }
                Ok(true)
            },
        )?;
        stopped = !keep_going;
        Ok(keep_going)
    })?;
    observer.record_blocking_memory_report(sort_report);
    if !stopped && let Some(group) = current_group.take() {
        emit_aggregate_group(
            group,
            &mut offset,
            requested,
            detection_limit,
            limits,
            &mut payload_bytes,
            &mut output,
        )?;
    }
    pipeline.finish()?;
    let mut reports = observer.reports.into_inner();
    reports.push(hawdb_executor::blocking::in_memory_report(
        "RelationalAggregateExec",
        &tracker,
        tracker.peak_bytes,
        input_rows,
        execution_memory,
    ));
    Ok(RelationalQueryOutput {
        rows: QueryRows::try_from_named_rows(output_schema.clone(), output)?,
        stage_timings: RelationalSqlStageTimings::default(),
        join_planning: join_planning.clone(),
        operator_cardinality_profiles: pipeline.operator_cardinality_profiles(),
        intermediate_rows: pipeline.intermediate_rows,
        hydration: row_runtime.hydration(),
        access_path,
        join_access_paths,
        index_execution_evidence: index_runtime.evidence(),
        row_execution_evidence: row_runtime.evidence(),
        search_index_scan: None,
        blocking_operator_memory_reports: reports,
    })
}

pub(super) fn emit_aggregate_group(
    projections: Vec<AggregateProjectionState>,
    offset: &mut usize,
    requested: usize,
    detection_limit: usize,
    limits: RelationalQueryLimits,
    payload_bytes: &mut usize,
    output: &mut Vec<Row>,
) -> Result<bool> {
    let Some(projections) = super::having::filter_group(projections)? else {
        return Ok(true);
    };
    if *offset != 0 {
        *offset -= 1;
        return Ok(true);
    }
    if output.len() >= requested || output.len() >= detection_limit {
        return Ok(false);
    }
    let mut row = Row::new();
    for projection in projections {
        let (name, value) = projection.finish()?;
        if row.insert(name.clone(), value).is_some() {
            return Err(HawDBError::Semantic(format!(
                "relational projection contains duplicate output column {name}"
            )));
        }
    }
    push_relational_output(row, output, payload_bytes, limits)?;
    Ok(output.len() < requested && output.len() < detection_limit)
}
use hawdb_executor::observer::ExecutionObserver;

const GROUP_HASH_SLOT_OVERHEAD_BYTES: usize =
    std::mem::size_of::<GroupEntry>().saturating_add(std::mem::size_of::<(u64, GroupBucket)>());

enum GroupBucket {
    Single(usize),
    Collisions(Vec<usize>),
}

struct GroupEntry {
    key: Vec<RelationalValue>,
    state: Result<Vec<AggregateProjectionState>>,
}

fn is_immediate_aggregate_error(error: &HawDBError) -> bool {
    matches!(
        error,
        HawDBError::RuntimeTaskStopped(_)
            | HawDBError::ResourceBudgetExceeded(_)
            | HawDBError::StorageIntegrity(_)
            | HawDBError::FileDescriptors(_)
    )
}

enum GroupKeyRefs<'a> {
    Inline {
        values: [&'a RelationalValue; 4],
        len: usize,
    },
    Heap(Vec<&'a RelationalValue>),
}

impl<'a> GroupKeyRefs<'a> {
    fn resolve(row: &'a super::BoundRow<'_>, group_by: &[SqlColumnRef]) -> Result<Self> {
        if group_by.len() <= 4 {
            let mut values = [&RelationalValue::Null; 4];
            for (slot, column) in values.iter_mut().zip(group_by.iter()) {
                let value = resolve_column(row, column)?;
                if matches!(value, RelationalValue::Overflow(_)) {
                    return Err(HawDBError::Execution(
                        "ORDER BY requires overflow hydration before qualification".to_string(),
                    ));
                }
                *slot = value;
            }
            Ok(Self::Inline {
                values,
                len: group_by.len(),
            })
        } else {
            let mut values = Vec::with_capacity(group_by.len());
            for column in group_by {
                let value = resolve_column(row, column)?;
                if matches!(value, RelationalValue::Overflow(_)) {
                    return Err(HawDBError::Execution(
                        "ORDER BY requires overflow hydration before qualification".to_string(),
                    ));
                }
                values.push(value);
            }
            Ok(Self::Heap(values))
        }
    }

    fn as_slice(&self) -> &[&'a RelationalValue] {
        match self {
            Self::Inline { values, len } => &values[..*len],
            Self::Heap(values) => values.as_slice(),
        }
    }
}

enum InMemoryHashAggregateOutcome {
    Completed {
        entries: Vec<GroupEntry>,
        tracker: OperatorMemoryTracker,
        input_rows: usize,
    },
    Overflowed,
}

// Only the bucket index uses this identity hasher. Full group keys still use
// the per-aggregate RandomState below, and hash collisions compare full keys.
#[derive(Default)]
struct GroupBucketHasher(u64);

impl Hasher for GroupBucketHasher {
    fn finish(&self) -> u64 {
        self.0
    }

    fn write(&mut self, bytes: &[u8]) {
        for &byte in bytes {
            self.0 = self.0.rotate_left(8) ^ u64::from(byte);
        }
    }

    fn write_u64(&mut self, value: u64) {
        self.0 = value;
    }
}

struct InMemoryHashAggregate {
    hasher: RandomState,
    buckets: HashMap<u64, GroupBucket, BuildHasherDefault<GroupBucketHasher>>,
    entries: Vec<GroupEntry>,
    tracker: OperatorMemoryTracker,
}

impl InMemoryHashAggregate {
    fn new(
        execution_memory: &hawdb_executor::ExecutionMemoryConfig,
        memory_ledger: &QueryMemoryLedger,
    ) -> Self {
        Self {
            hasher: RandomState::new(),
            buckets: HashMap::with_hasher(BuildHasherDefault::default()),
            entries: Vec::new(),
            tracker: OperatorMemoryTracker::with_account(
                execution_memory.blocking_operator_bytes,
                memory_ledger.account(
                    QueryMemoryClass::BlockingState,
                    "RelationalGroupedAggregate",
                    execution_memory.blocking_operator_bytes,
                ),
            ),
        }
    }

    fn hash_key(&self, key: &[&RelationalValue]) -> u64 {
        let mut state = self.hasher.build_hasher();
        key.len().hash(&mut state);
        for value in key {
            (*value).hash(&mut state);
        }
        state.finish()
    }

    fn find_entry(&self, hash: u64, key: &[&RelationalValue]) -> Option<usize> {
        match self.buckets.get(&hash)? {
            GroupBucket::Single(index) => self.entry_matches(*index, key).then_some(*index),
            GroupBucket::Collisions(indices) => indices
                .iter()
                .copied()
                .find(|index| self.entry_matches(*index, key)),
        }
    }

    fn entry_matches(&self, index: usize, key: &[&RelationalValue]) -> bool {
        let entry_key = &self.entries[index].key;
        entry_key.len() == key.len()
            && entry_key
                .iter()
                .zip(key.iter().copied())
                .all(|(left, right)| left == right)
    }

    fn insert_bucket(&mut self, hash: u64, index: usize) {
        match self.buckets.entry(hash) {
            std::collections::hash_map::Entry::Vacant(entry) => {
                entry.insert(GroupBucket::Single(index));
            }
            std::collections::hash_map::Entry::Occupied(mut entry) => match entry.get_mut() {
                GroupBucket::Single(existing) => {
                    let existing = *existing;
                    *entry.get_mut() = GroupBucket::Collisions(vec![existing, index]);
                }
                GroupBucket::Collisions(indices) => {
                    indices.push(index);
                }
            },
        }
    }

    fn push_row(
        &mut self,
        row: &super::BoundRow<'_>,
        group_by: &[SqlColumnRef],
        projection_template: &[AggregateProjectionState],
        parameters: &[Value],
    ) -> Result<bool> {
        let key_refs = GroupKeyRefs::resolve(row, group_by)?;
        let key_slice = key_refs.as_slice();
        let hash = self.hash_key(key_slice);
        let entry_index = if let Some(index) = self.find_entry(hash, key_slice) {
            index
        } else {
            let owned_key: Vec<RelationalValue> =
                key_slice.iter().map(|value| (*value).clone()).collect();
            let group_bytes = aggregate_group_base_memory_bytes(&owned_key, projection_template)
                .saturating_add(GROUP_HASH_SLOT_OVERHEAD_BYTES);
            if self.entries.is_empty() {
                charge_aggregate_memory(group_bytes, &mut self.tracker)?;
            } else if self.tracker.try_charge(group_bytes).is_err() {
                return Ok(false);
            }
            let index = self.entries.len();
            self.entries.push(GroupEntry {
                key: owned_key,
                state: Ok(projection_template.to_vec()),
            });
            self.insert_bucket(hash, index);
            index
        };
        let single_group = self.entries.len() == 1;
        let entry = &mut self.entries[entry_index];
        let Ok(group) = entry.state.as_mut() else {
            return Ok(true);
        };
        for projection in group {
            match projection.update(&|column| resolve_column_with_type(row, column), parameters) {
                Ok(delta) => {
                    self.tracker.release(delta.released_bytes);
                    if delta.added_bytes > 0 {
                        if single_group {
                            charge_aggregate_memory(delta.added_bytes, &mut self.tracker)?;
                        } else if self.tracker.try_charge(delta.added_bytes).is_err() {
                            return Ok(false);
                        }
                    }
                }
                Err(error) => {
                    if is_immediate_aggregate_error(&error) {
                        return Err(error);
                    }
                    // Defer per-group evaluation errors (such as numeric overflow
                    // or filtered aggregate errors) until this group is reached in
                    // ascending key order so LIMIT/OFFSET/HAVING match the sort path.
                    entry.state = Err(error);
                    break;
                }
            }
        }
        Ok(true)
    }
}

struct GroupedAggregateScanInputs<'a, 'b, 'c, R> {
    select: &'a SelectStatement,
    projection_template: &'b [AggregateProjectionState],
    parameters: &'a [Value],
    state: &'a RelationalState,
    base_schema: &'a RelationalTableSchema,
    base_qualifier: &'a str,
    base_access: &'a RelationalBaseAccess,
    joins: &'a [PlannedJoin<'a>],
    tree_execution: Option<&'b RelationalPhysicalJoinExecution<'a>>,
    index_runtime: &'b RelationalIndexRuntime<'a, R>,
    row_runtime: &'b RelationalRowRuntime<'a>,
    execution_memory: &'b hawdb_executor::ExecutionMemoryConfig,
    memory_ledger: &'b QueryMemoryLedger,
    subquery_filter: Option<&'b super::RelationalSubqueryFilter<'c>>,
}

fn execute_grouped_aggregate_in_memory<'a, R>(
    inputs: &GroupedAggregateScanInputs<'a, '_, '_, R>,
    pipeline: &mut RelationalPipelineState<'a>,
) -> Result<InMemoryHashAggregateOutcome>
where
    R: crate::index_runtime::RelationalIndexStoreReader,
{
    let mut aggregate = InMemoryHashAggregate::new(inputs.execution_memory, inputs.memory_ledger);
    let mut input_rows = 0usize;
    let mut overflowed = false;
    visit_relational_rows(
        inputs.select,
        inputs.parameters,
        inputs.state,
        inputs.base_schema,
        inputs.base_qualifier,
        inputs.base_access,
        inputs.joins,
        inputs.tree_execution,
        pipeline,
        inputs.index_runtime,
        inputs.row_runtime,
        inputs.subquery_filter,
        &mut |row| {
            if !aggregate.push_row(
                &row,
                &inputs.select.group_by,
                inputs.projection_template,
                inputs.parameters,
            )? {
                overflowed = true;
                return Ok(false);
            }
            input_rows = input_rows.saturating_add(1);
            Ok(true)
        },
    )?;
    if overflowed {
        return Ok(InMemoryHashAggregateOutcome::Overflowed);
    }
    Ok(InMemoryHashAggregateOutcome::Completed {
        entries: aggregate.entries,
        tracker: aggregate.tracker,
        input_rows,
    })
}

fn compare_group_key_value(left: &RelationalValue, right: &RelationalValue) -> Ordering {
    match (
        matches!(left, RelationalValue::Null),
        matches!(right, RelationalValue::Null),
    ) {
        (true, true) => Ordering::Equal,
        (true, false) => Ordering::Greater,
        (false, true) => Ordering::Less,
        (false, false) => left.cmp(right),
    }
}

fn compare_group_keys(left: &[RelationalValue], right: &[RelationalValue]) -> Ordering {
    for (left_value, right_value) in left.iter().zip(right) {
        let ordering = compare_group_key_value(left_value, right_value);
        if ordering != Ordering::Equal {
            return ordering;
        }
    }
    left.len().cmp(&right.len())
}

#[cfg(test)]
mod hash_aggregate_tests;
