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

use super::expression::{insert_output, resolve_column_with_type};
use super::{
    aggregate_group_base_memory_bytes, bind_bound, charge_aggregate_memory, map_payload_bytes,
    relational_locator_layout, relational_physical_join_plan_locator_layout, resolve_column,
    stream_distinct_batches, typed_row_set_locator, visit_relational_rows,
    with_typed_locator_bound_row_mode, AggregateProjectionState, BTreeMap, BatchControl,
    BlockingExecutionContext, Catalog, ColumnarAggregateExecutor,
    DistinctAggregateValueBatchSource, ExecutionLimit, ExternalTopN, HawDBError,
    OperatorMemoryTracker, QueryMemoryClass, QueryMemoryLedger, QueryRows, QueryRowsBuilder,
    QuerySchema, RelationalAccessPathDescriptor, RelationalBlockingObserver,
    RelationalJoinPlanningOutcome, RelationalPipelineState, RelationalQueryLimits,
    RelationalQueryOutput, RelationalSortKey, RelationalSortRecord, RelationalSqlStageTimings,
    RelationalState, RelationalValue, Result, Row, SelectStatement, SqlColumnRef, SqlNullOrder,
    SqlOrderDirection, SqlPredicate, Value,
};
pub(super) use crate::field_plan::single_count_distinct_column;
use hawdb_executor::binding::value_payload_bytes;
use hawdb_executor::observer::ExecutionObserver;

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

pub(super) struct AggregateAccessMetadata<'a> {
    pub(super) access_path: RelationalAccessPathDescriptor,
    pub(super) join_access_paths: Vec<RelationalAccessPathDescriptor>,
    pub(super) join_planning: &'a RelationalJoinPlanningOutcome,
}

struct SingleCountDistinctTarget<'a> {
    column: &'a SqlColumnRef,
    output_name: String,
    filter: Option<&'a SqlPredicate>,
}

pub(super) fn execute_aggregate_select<'a>(
    output_schema: &QuerySchema,
    scan: super::RelationalQueryScanContext<
        'a,
        '_,
        '_,
        impl crate::index_runtime::RelationalIndexStoreReader,
    >,
    pipeline: &mut RelationalPipelineState<'a>,
    env: super::RelationalExecutionEnv<'_>,
    metadata: AggregateAccessMetadata<'_>,
) -> Result<RelationalQueryOutput> {
    let super::RelationalQueryScanContext {
        select,
        parameters,
        state,
        base_schema,
        base_qualifier,
        joins,
        index_runtime,
        row_runtime,
        ..
    } = scan;
    let super::RelationalExecutionEnv {
        limits,
        execution_memory,
        memory_ledger,
    } = env;
    if let Some((column, output_name, filter)) = single_count_distinct_column(select) {
        return execute_single_count_distinct(
            output_schema,
            SingleCountDistinctTarget {
                column,
                output_name,
                filter,
            },
            scan,
            pipeline,
            env,
            metadata,
        );
    }
    if !select.group_by.is_empty() {
        return execute_grouped_aggregate(output_schema, scan, pipeline, env, metadata);
    }
    let AggregateAccessMetadata {
        access_path,
        join_access_paths,
        join_planning,
    } = metadata;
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
        visit_relational_rows(scan, pipeline, &mut |row| {
            aggregate_input_rows = aggregate_input_rows.saturating_add(1);
            aggregate.push(|column| resolve_column(&row, column))?;
            Ok(true)
        })?;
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
            operator_cardinality_profiles: pipeline.take_operator_cardinality_profiles(),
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
    visit_relational_rows(scan, pipeline, &mut |row| {
        aggregate_input_rows = aggregate_input_rows.saturating_add(1);
        for projection in &mut group {
            let delta =
                projection.update(&|column| resolve_column_with_type(&row, column), parameters)?;
            memory_tracker.release(delta.released_bytes);
            charge_aggregate_memory(delta.added_bytes, &mut memory_tracker)?;
        }
        Ok(true)
    })?;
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
            insert_output(&mut row, name, value)?;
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
        operator_cardinality_profiles: pipeline.take_operator_cardinality_profiles(),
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

fn execute_single_count_distinct<'a>(
    output_schema: &QuerySchema,
    target: SingleCountDistinctTarget<'a>,
    scan: super::RelationalQueryScanContext<
        'a,
        '_,
        '_,
        impl crate::index_runtime::RelationalIndexStoreReader,
    >,
    pipeline: &mut RelationalPipelineState<'a>,
    env: super::RelationalExecutionEnv<'_>,
    metadata: AggregateAccessMetadata<'_>,
) -> Result<RelationalQueryOutput> {
    let SingleCountDistinctTarget {
        column,
        output_name,
        filter,
    } = target;
    let super::RelationalQueryScanContext {
        select,
        parameters,
        state,
        base_schema,
        base_qualifier,
        base_access,
        joins,
        tree_execution,
        binding_metas,
        index_runtime,
        row_runtime,
        subquery_filter,
    } = scan;
    let super::RelationalExecutionEnv {
        limits,
        execution_memory,
        memory_ledger,
    } = env;
    let AggregateAccessMetadata {
        access_path,
        join_access_paths,
        join_planning,
    } = metadata;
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
        binding_metas,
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
        operator_cardinality_profiles: pipeline.take_operator_cardinality_profiles(),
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

fn execute_grouped_aggregate<'a>(
    output_schema: &QuerySchema,
    scan: super::RelationalQueryScanContext<
        'a,
        '_,
        '_,
        impl crate::index_runtime::RelationalIndexStoreReader,
    >,
    pipeline: &mut RelationalPipelineState<'a>,
    env: super::RelationalExecutionEnv<'_>,
    metadata: AggregateAccessMetadata<'_>,
) -> Result<RelationalQueryOutput> {
    let super::RelationalQueryScanContext {
        select,
        parameters,
        state,
        base_schema,
        base_qualifier,
        joins,
        tree_execution,
        index_runtime,
        row_runtime,
        ..
    } = scan;
    let super::RelationalExecutionEnv {
        limits,
        execution_memory,
        memory_ledger,
    } = env;
    let AggregateAccessMetadata {
        access_path,
        join_access_paths,
        join_planning,
    } = metadata;
    if !select.order_by.is_empty() || select.distinct {
        return Err(HawDBError::Semantic(
            "aggregate SELECT does not yet support statement DISTINCT or ORDER BY".to_string(),
        ));
    }
    let projection_template = super::having::projection_template(select, parameters, state)?;
    let offset = usize::try_from(bind_bound(select.offset, parameters, "OFFSET")?.unwrap_or(0))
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
        scan,
        projection_template: &projection_template,
        execution_memory,
        memory_ledger,
    };
    let hash_outcome = execute_grouped_aggregate_in_memory(&hash_inputs, pipeline)?;
    if let InMemoryHashAggregateOutcome::Completed {
        entries,
        key_arena,
        mut state_arena,
        tracker,
        input_rows,
    } = hash_outcome
    {
        pipeline.finish()?;
        // Sort only the G distinct group indices in ascending group-key order
        // (NULLS LAST) to match the sort-based path deterministically.
        let mut order: Vec<usize> = (0..entries.len()).collect();
        order.sort_by(|&left, &right| {
            compare_group_keys(key_arena.group_slice(left), key_arena.group_slice(right))
        });
        let has_having = select.having.is_some();
        let initial_rows = if has_having {
            0
        } else {
            entries
                .len()
                .saturating_sub(offset)
                .min(requested)
                .min(limits.max_output_rows)
        };
        let visible_template = visible_projection_template(&projection_template, has_having);
        let column_plan = OutputColumnPlan::new(output_schema, visible_template);
        let mut writer = DirectQueryRowsWriter::new(
            output_schema,
            &column_plan,
            initial_rows,
            offset,
            requested,
            detection_limit,
            limits,
        );
        let mut errors = entries;
        for group_index in order {
            if let Some(error) = errors[group_index].take() {
                return Err(*error);
            }
            let keep = if has_having {
                let projections = state_arena
                    .take_group(group_index)
                    .zip(&projection_template)
                    .map(|(state, template)| state.with_name_from(template))
                    .collect();
                writer.emit_having_group(projections)?
            } else {
                writer.emit_group_values(
                    state_arena
                        .take_group(group_index)
                        .zip(&projection_template)
                        .map(|(state, template)| (template.name(), state.finish_value())),
                )?
            };
            if !keep {
                break;
            }
        }
        // Release arenas promptly; tracker reports peak bytes for the run.
        let _ = key_arena.len();
        return Ok(RelationalQueryOutput {
            rows: writer.finish(),
            stage_timings: RelationalSqlStageTimings::default(),
            join_planning: join_planning.clone(),
            operator_cardinality_profiles: pipeline.take_operator_cardinality_profiles(),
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
    visit_relational_rows(scan, pipeline, &mut |row| {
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
    })?;
    let mut current_key: Vec<RelationalValue> = Vec::new();
    let mut has_current_key = false;
    let mut current_group = None::<Vec<AggregateProjectionState>>;
    let empty_key_template_bytes = aggregate_group_base_memory_bytes(&[], &projection_template);
    let mut tracker = OperatorMemoryTracker::with_account(
        execution_memory.blocking_operator_bytes,
        memory_ledger.account(
            QueryMemoryClass::BlockingState,
            "RelationalGroupedAggregate",
            execution_memory.blocking_operator_bytes,
        ),
    );
    let visible_template =
        visible_projection_template(&projection_template, select.having.is_some());
    let column_plan = OutputColumnPlan::new(output_schema, visible_template);
    let mut writer = DirectQueryRowsWriter::new(
        output_schema,
        &column_plan,
        0,
        offset,
        requested,
        detection_limit,
        limits,
    );
    let mut stopped = false;
    let sort_report = order.finish(|record| {
        let locator = record.into_locator();
        let keep_going = with_typed_locator_bound_row_mode(
            &locator,
            &locator_layout,
            row_runtime,
            select.having.is_none(),
            |row| {
                // Compare borrowed key refs against `current_key` before cloning
                // so same-group rows allocate and clone nothing.
                let key_refs = GroupKeyRefs::resolve(row, &select.group_by)?;
                let key_slice = key_refs.as_slice();
                let key_changed = !has_current_key
                    || current_key.len() != key_slice.len()
                    || current_key
                        .iter()
                        .zip(key_slice.iter().copied())
                        .any(|(left, right)| left != right);
                if key_changed {
                    if let Some(group) = current_group.take()
                        && !writer.emit_having_group(group)?
                    {
                        return Ok(false);
                    }
                    // Release previous key payloads before resetting and admitting
                    // the next group so old and new keys never overlap.
                    current_key.clear();
                    has_current_key = false;
                    tracker.reset();
                    let key_payload_bytes = key_slice.iter().fold(0usize, |total, value| {
                        total.saturating_add(
                            std::mem::size_of::<RelationalValue>()
                                .saturating_add(value.estimated_payload_bytes()),
                        )
                    });
                    charge_aggregate_memory(
                        empty_key_template_bytes.saturating_add(key_payload_bytes),
                        &mut tracker,
                    )?;
                    if current_key.capacity() < key_slice.len() {
                        current_key.reserve_exact(key_slice.len());
                    }
                    current_key.extend(key_slice.iter().map(|value| (*value).clone()));
                    has_current_key = true;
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
        writer.emit_having_group(group)?;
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
        rows: writer.finish(),
        stage_timings: RelationalSqlStageTimings::default(),
        join_planning: join_planning.clone(),
        operator_cardinality_profiles: pipeline.take_operator_cardinality_profiles(),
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

/// Excludes the hidden trailing `HAVING` slot appended by `having::projection_template`.
fn visible_projection_template(
    projection_template: &[AggregateProjectionState],
    has_having: bool,
) -> &[AggregateProjectionState] {
    if has_having {
        &projection_template[..projection_template.len().saturating_sub(1)]
    } else {
        projection_template
    }
}

struct OutputColumnPlan {
    /// Target ordinal in `output_schema` for each visible projection position.
    order: Vec<usize>,
    is_identity: bool,
    /// First duplicate visible output column `(projection_index, column_name)`,
    /// checked after `finish_value()`/`finish()` for that index so earlier
    /// column errors keep exact original precedence.
    duplicate_at: Option<(usize, String)>,
}

impl OutputColumnPlan {
    fn new(output_schema: &QuerySchema, visible_template: &[AggregateProjectionState]) -> Self {
        let mut order = Vec::with_capacity(visible_template.len());
        let mut is_identity = visible_template.len() == output_schema.len();
        let mut duplicate_at = None;
        for (idx, projection) in visible_template.iter().enumerate() {
            let name = projection.name();
            if visible_template[..idx]
                .iter()
                .any(|prior| prior.name() == name)
            {
                duplicate_at = Some((idx, name.to_string()));
                is_identity = false;
                break;
            }
            match output_schema.position(name) {
                Some(position) => {
                    if position != idx {
                        is_identity = false;
                    }
                    order.push(position);
                }
                None => {
                    is_identity = false;
                }
            }
        }
        if duplicate_at.is_none() && order.len() != output_schema.len() {
            is_identity = false;
        }
        Self {
            order,
            is_identity,
            duplicate_at,
        }
    }
}

struct DirectQueryRowsWriter<'a> {
    builder: QueryRowsBuilder,
    output_schema: &'a QuerySchema,
    column_plan: &'a OutputColumnPlan,
    scratch_row: Vec<Value>,
    scratch_ordered: Vec<Option<Value>>,
    row_count: usize,
    payload_bytes: usize,
    limits: RelationalQueryLimits,
    offset: usize,
    requested: usize,
    detection_limit: usize,
}

impl<'a> DirectQueryRowsWriter<'a> {
    fn new(
        output_schema: &'a QuerySchema,
        column_plan: &'a OutputColumnPlan,
        initial_rows: usize,
        offset: usize,
        requested: usize,
        detection_limit: usize,
        limits: RelationalQueryLimits,
    ) -> Self {
        let width = output_schema.len();
        Self {
            builder: QueryRowsBuilder::with_schema(output_schema.clone(), initial_rows),
            output_schema,
            column_plan,
            scratch_row: Vec::with_capacity(if column_plan.is_identity { width } else { 0 }),
            scratch_ordered: if column_plan.is_identity {
                Vec::new()
            } else {
                Vec::with_capacity(width)
            },
            row_count: 0,
            payload_bytes: 0,
            limits,
            offset,
            requested,
            detection_limit,
        }
    }

    fn finish(self) -> QueryRows {
        self.builder.finish()
    }

    fn check_window_and_budget(&mut self) -> Result<Option<bool>> {
        if self.offset != 0 {
            self.offset -= 1;
            return Ok(Some(true));
        }
        if self.row_count >= self.requested || self.row_count >= self.detection_limit {
            return Ok(Some(false));
        }
        Ok(None)
    }

    fn begin_row(&mut self) {
        if self.column_plan.is_identity {
            self.scratch_row.clear();
        } else {
            self.scratch_ordered.clear();
            self.scratch_ordered
                .resize_with(self.output_schema.len(), || None);
        }
    }

    fn push_entry(
        &mut self,
        idx: usize,
        name: &str,
        value: Result<Value>,
        row_bytes: &mut usize,
        seen: &mut usize,
    ) -> Result<()> {
        // Finish the value BEFORE checking duplicate names so an earlier
        // column's finish() error preserves exact precedence over a later
        // duplicate-column Semantic error.
        let value = value?;
        if let Some((dup_idx, dup_name)) = self.column_plan.duplicate_at.as_ref()
            && idx == *dup_idx
        {
            return Err(HawDBError::Semantic(format!(
                "relational projection contains duplicate output column {dup_name}"
            )));
        }
        *row_bytes = row_bytes
            .saturating_add(name.len())
            .saturating_add(value_payload_bytes(&value));
        if self.column_plan.is_identity {
            self.scratch_row.push(value);
        } else if let Some(&position) = self.column_plan.order.get(idx) {
            self.scratch_ordered[position] = Some(value);
        } else if let Some(position) = self.output_schema.position(name) {
            self.scratch_ordered[position] = Some(value);
        }
        *seen = seen.saturating_add(1);
        Ok(())
    }

    fn commit_row(&mut self, seen: usize, row_bytes: usize) -> Result<bool> {
        let width = self.output_schema.len();
        if seen != width {
            return Err(HawDBError::Execution(format!(
                "query result row {} has width {seen}, expected {width}",
                self.row_count
            )));
        }
        if !self.column_plan.is_identity {
            self.scratch_row.clear();
            self.scratch_row.reserve(width);
            for (col_idx, slot) in self.scratch_ordered.drain(..).enumerate() {
                match slot {
                    Some(value) => self.scratch_row.push(value),
                    None => {
                        return Err(HawDBError::Execution(format!(
                            "query result row {} has no column {}",
                            self.row_count,
                            self.output_schema.columns()[col_idx]
                        )));
                    }
                }
            }
        }
        if self.row_count >= self.limits.max_output_rows {
            return Err(HawDBError::read_budget_exceeded(
                hawdb_core::ReadBudgetResource::Rows,
                self.limits.max_output_rows,
                format!(
                    "relational SQL output exceeds max_output_rows {}",
                    self.limits.max_output_rows
                ),
            ));
        }
        let next_payload = self.payload_bytes.saturating_add(row_bytes);
        if next_payload > self.limits.max_output_payload_bytes {
            return Err(HawDBError::read_budget_exceeded(
                hawdb_core::ReadBudgetResource::PayloadBytes,
                self.limits.max_output_payload_bytes,
                format!(
                    "relational SQL output exceeds max_output_payload_bytes {}",
                    self.limits.max_output_payload_bytes
                ),
            ));
        }
        self.payload_bytes = next_payload;
        self.builder.push_values(self.scratch_row.drain(..))?;
        self.row_count = self.row_count.saturating_add(1);
        Ok(self.row_count < self.requested && self.row_count < self.detection_limit)
    }

    fn emit_group_values(
        &mut self,
        entries: impl Iterator<Item = (&'a str, Result<Value>)>,
    ) -> Result<bool> {
        if let Some(early) = self.check_window_and_budget()? {
            return Ok(early);
        }
        self.begin_row();
        let mut row_bytes = 0usize;
        let mut seen = 0usize;
        for (idx, (name, value)) in entries.enumerate() {
            self.push_entry(idx, name, value, &mut row_bytes, &mut seen)?;
        }
        self.commit_row(seen, row_bytes)
    }

    fn emit_having_group(&mut self, projections: Vec<AggregateProjectionState>) -> Result<bool> {
        let Some(projections) = super::having::filter_group(projections)? else {
            return Ok(true);
        };
        if let Some(early) = self.check_window_and_budget()? {
            return Ok(early);
        }
        self.begin_row();
        let mut row_bytes = 0usize;
        let mut seen = 0usize;
        for (idx, projection) in projections.into_iter().enumerate() {
            let (name, value) = projection.finish()?;
            self.push_entry(idx, &name, Ok(value), &mut row_bytes, &mut seen)?;
        }
        self.commit_row(seen, row_bytes)
    }
}

const MAX_ARENA_CHUNK_GROUPS: usize = 32;

/// Progressive capped chunk schedule in groups: `[1, 1, 2, 4, 8, 16, 32, 32, ...]`.
/// Keeps 1..=64 group aggregates at zero wasted slab capacity while cutting
/// high-cardinality `GROUP BY` allocations from `O(G)` to `O(G / 32)`.
fn next_chunk_groups(existing_chunks: usize) -> usize {
    match existing_chunks {
        0 | 1 => 1,
        2 => 2,
        3 => 4,
        4 => 8,
        5 => 16,
        _ => MAX_ARENA_CHUNK_GROUPS,
    }
}

fn locate_group(index: usize) -> (usize, usize) {
    match index {
        0 => (0, 0),
        1 => (1, 0),
        2..=3 => (2, index - 2),
        4..=7 => (3, index - 4),
        8..=15 => (4, index - 8),
        16..=31 => (5, index - 16),
        32..=63 => (6, index - 32),
        _ => {
            let tail = index - 64;
            (
                7 + tail / MAX_ARENA_CHUNK_GROUPS,
                tail % MAX_ARENA_CHUNK_GROUPS,
            )
        }
    }
}

/// Fixed-stride chunked arena that never moves prior chunks on growth.
struct FlatChunkArena<T> {
    stride: usize,
    len: usize,
    chunks: Vec<Vec<T>>,
}

impl<T> FlatChunkArena<T> {
    fn new(stride: usize) -> Self {
        Self {
            stride,
            len: 0,
            chunks: Vec::new(),
        }
    }

    fn len(&self) -> usize {
        self.len
    }

    /// Backing-storage bytes that the next `push_group` will allocate if it
    /// starts a new chunk, or `0` when the group fits in an already-charged
    /// slot of the current chunk.
    fn next_chunk_allocation_bytes(&self) -> usize {
        if self.stride == 0 {
            return 0;
        }
        let (chunk_idx, _) = locate_group(self.len);
        if chunk_idx == self.chunks.len() {
            let cap_groups = next_chunk_groups(chunk_idx);
            cap_groups
                .saturating_mul(self.stride)
                .saturating_mul(std::mem::size_of::<T>())
                .saturating_add(std::mem::size_of::<Vec<T>>())
        } else {
            0
        }
    }

    fn push_group(&mut self, values: impl IntoIterator<Item = T>) -> usize {
        let index = self.len;
        if self.stride > 0 {
            let (chunk_idx, _group_offset) = locate_group(index);
            if chunk_idx == self.chunks.len() {
                let cap_groups = next_chunk_groups(chunk_idx);
                self.chunks
                    .push(Vec::with_capacity(cap_groups.saturating_mul(self.stride)));
            }
            let chunk = &mut self.chunks[chunk_idx];
            let before = chunk.len();
            chunk.extend(values);
            debug_assert_eq!(chunk.len() - before, self.stride);
        }
        self.len = index + 1;
        index
    }

    fn group_slice(&self, index: usize) -> &[T] {
        if self.stride == 0 {
            return &[];
        }
        let (chunk_idx, group_offset) = locate_group(index);
        let start = group_offset * self.stride;
        &self.chunks[chunk_idx][start..start + self.stride]
    }

    fn group_slice_mut(&mut self, index: usize) -> &mut [T] {
        if self.stride == 0 {
            return &mut [];
        }
        let (chunk_idx, group_offset) = locate_group(index);
        let start = group_offset * self.stride;
        &mut self.chunks[chunk_idx][start..start + self.stride]
    }
}

impl<T> FlatChunkArena<Option<T>> {
    fn take_group(&mut self, index: usize) -> impl Iterator<Item = T> + '_ {
        self.group_slice_mut(index)
            .iter_mut()
            .map(|slot| slot.take().expect("group arena slot initialized"))
    }
}

const GROUP_HASH_SLOT_OVERHEAD_BYTES: usize = std::mem::size_of::<Option<Box<HawDBError>>>()
    .saturating_add(std::mem::size_of::<(u64, GroupBucket)>());

enum GroupBucket {
    Single(usize),
    Collisions(Vec<usize>),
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
        entries: Vec<Option<Box<HawDBError>>>,
        key_arena: FlatChunkArena<RelationalValue>,
        state_arena: FlatChunkArena<Option<AggregateProjectionState>>,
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
    entries: Vec<Option<Box<HawDBError>>>,
    key_arena: FlatChunkArena<RelationalValue>,
    state_arena: FlatChunkArena<Option<AggregateProjectionState>>,
    /// Per-group base bytes excluding the fixed `Option<AggregateProjectionState>`
    /// slots already charged upfront when `state_arena` allocates a new chunk.
    template_non_slot_bytes: usize,
    tracker: OperatorMemoryTracker,
}

impl InMemoryHashAggregate {
    fn new(
        key_stride: usize,
        projection_template: &[AggregateProjectionState],
        execution_memory: &hawdb_executor::ExecutionMemoryConfig,
        memory_ledger: &QueryMemoryLedger,
    ) -> Self {
        let state_slots_bytes = projection_template
            .len()
            .saturating_mul(std::mem::size_of::<Option<AggregateProjectionState>>());
        Self {
            hasher: RandomState::new(),
            buckets: HashMap::with_hasher(BuildHasherDefault::default()),
            entries: Vec::new(),
            key_arena: FlatChunkArena::new(key_stride),
            state_arena: FlatChunkArena::new(projection_template.len()),
            template_non_slot_bytes: aggregate_group_base_memory_bytes(&[], projection_template)
                .saturating_sub(state_slots_bytes),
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
        let entry_key = self.key_arena.group_slice(index);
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
            // Account for any newly reserved arena backing chunk upfront so
            // wide GROUP BY keys never leave uncharged slab capacity; slots
            // filling an existing chunk pay only non-slab payload + overhead.
            let slab_bytes = self
                .key_arena
                .next_chunk_allocation_bytes()
                .saturating_add(self.state_arena.next_chunk_allocation_bytes());
            let key_payload_bytes = key_slice.iter().fold(0usize, |total, value| {
                total.saturating_add(value.estimated_payload_bytes())
            });
            let group_bytes = slab_bytes
                .saturating_add(self.template_non_slot_bytes)
                .saturating_add(key_payload_bytes)
                .saturating_add(GROUP_HASH_SLOT_OVERHEAD_BYTES);
            // Charge BEFORE mutating arenas or bucket table so overflow fallback
            // leaves no half-written slot behind.
            if self.entries.is_empty() {
                charge_aggregate_memory(group_bytes, &mut self.tracker)?;
            } else if self.tracker.try_charge(group_bytes).is_err() {
                return Ok(false);
            }
            let index = self
                .key_arena
                .push_group(key_slice.iter().map(|value| (*value).clone()));
            let state_index = self.state_arena.push_group(
                projection_template
                    .iter()
                    .map(|template| Some(template.clone_state())),
            );
            debug_assert_eq!(index, state_index);
            debug_assert_eq!(index, self.entries.len());
            self.entries.push(None);
            self.insert_bucket(hash, index);
            index
        };
        let single_group = self.entries.len() == 1;
        if self.entries[entry_index].is_some() {
            return Ok(true);
        }
        for slot in self.state_arena.group_slice_mut(entry_index) {
            let Some(projection) = slot.as_mut() else {
                continue;
            };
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
                    self.entries[entry_index] = Some(Box::new(error));
                    break;
                }
            }
        }
        Ok(true)
    }
}

struct GroupedAggregateScanInputs<'a, 'b, 'c, R> {
    scan: super::RelationalQueryScanContext<'a, 'b, 'c, R>,
    projection_template: &'b [AggregateProjectionState],
    execution_memory: &'b hawdb_executor::ExecutionMemoryConfig,
    memory_ledger: &'b QueryMemoryLedger,
}

fn execute_grouped_aggregate_in_memory<'a, R>(
    inputs: &GroupedAggregateScanInputs<'a, '_, '_, R>,
    pipeline: &mut RelationalPipelineState<'a>,
) -> Result<InMemoryHashAggregateOutcome>
where
    R: crate::index_runtime::RelationalIndexStoreReader,
{
    let mut aggregate = InMemoryHashAggregate::new(
        inputs.scan.select.group_by.len(),
        inputs.projection_template,
        inputs.execution_memory,
        inputs.memory_ledger,
    );
    let mut input_rows = 0usize;
    let mut overflowed = false;
    visit_relational_rows(inputs.scan, pipeline, &mut |row| {
        if !aggregate.push_row(
            &row,
            &inputs.scan.select.group_by,
            inputs.projection_template,
            inputs.scan.parameters,
        )? {
            overflowed = true;
            return Ok(false);
        }
        input_rows = input_rows.saturating_add(1);
        Ok(true)
    })?;
    if overflowed {
        return Ok(InMemoryHashAggregateOutcome::Overflowed);
    }
    Ok(InMemoryHashAggregateOutcome::Completed {
        entries: aggregate.entries,
        key_arena: aggregate.key_arena,
        state_arena: aggregate.state_arena,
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

#[cfg(test)]
mod direct_rows_arena_tests {
    use super::*;

    #[test]
    fn flat_chunk_arena_schedule_has_exact_small_group_capacity_and_bounded_chunks() {
        let mut arena: FlatChunkArena<Option<u64>> = FlatChunkArena::new(3);
        for g in 0..150usize {
            let idx = arena.push_group([Some(g as u64), Some(g as u64 + 1), Some(g as u64 + 2)]);
            assert_eq!(idx, g);
            if matches!(g, 0 | 1 | 3 | 7 | 15 | 31 | 63) {
                let expected_cap_groups = g + 1;
                let allocated_groups: usize = arena.chunks.iter().map(|c| c.capacity() / 3).sum();
                assert_eq!(
                    allocated_groups, expected_cap_groups,
                    "zero wasted slab capacity at g={g}"
                );
            }
        }
        assert_eq!(arena.chunks.len(), 10);
        let allocated_groups: usize = arena.chunks.iter().map(|c| c.capacity() / 3).sum();
        assert_eq!(allocated_groups, 160);
        for g in 0..150usize {
            let vals: Vec<u64> = arena.take_group(g).collect();
            assert_eq!(vals, vec![g as u64, g as u64 + 1, g as u64 + 2]);
        }
        assert_eq!(
            std::mem::size_of::<Option<AggregateProjectionState>>(),
            std::mem::size_of::<AggregateProjectionState>(),
            "Option<AggregateProjectionState> should use a free niche"
        );
    }

    #[test]
    fn direct_query_rows_writer_enforces_order_duplicates_and_budgets() {
        let schema = QuerySchema::try_new(["b".to_string(), "a".to_string()]).unwrap();
        let plan = OutputColumnPlan {
            order: vec![1, 0],
            is_identity: false,
            duplicate_at: None,
        };
        let limits = RelationalQueryLimits {
            max_output_rows: 1,
            max_output_payload_bytes: 64,
            max_intermediate_rows: 100,
            max_candidate_work: 100,
            hydration: Default::default(),
            index_read: Default::default(),
            row_read: Default::default(),
        };
        let mut writer = DirectQueryRowsWriter::new(&schema, &plan, 1, 0, 10, 10, limits);
        let keep = writer
            .emit_group_values([("a", Ok(Value::Int(10))), ("b", Ok(Value::Int(20)))].into_iter())
            .unwrap();
        assert!(keep);
        let rows_err = writer
            .emit_group_values([("a", Ok(Value::Int(1))), ("b", Ok(Value::Int(2)))].into_iter())
            .unwrap_err();
        assert!(matches!(rows_err, HawDBError::ReadBudgetExceeded { .. }));
        let rows = writer.finish();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows.row(0).unwrap().value(0), Some(&Value::Int(20)));
        assert_eq!(rows.row(0).unwrap().value(1), Some(&Value::Int(10)));

        // Payload-byte limit refusal.
        let tight = RelationalQueryLimits {
            max_output_rows: 10,
            max_output_payload_bytes: 3,
            ..limits
        };
        let mut w2 = DirectQueryRowsWriter::new(&schema, &plan, 1, 0, 10, 10, tight);
        let bytes_err = w2
            .emit_group_values(
                [
                    ("a", Ok(Value::Int(1))),
                    ("b", Ok(Value::String("abcd".into()))),
                ]
                .into_iter(),
            )
            .unwrap_err();
        assert!(matches!(bytes_err, HawDBError::ReadBudgetExceeded { .. }));

        // Duplicate column name error is deferred until first emitted row and
        // checked after earlier columns finish().
        let dup_plan = OutputColumnPlan {
            order: vec![0],
            is_identity: false,
            duplicate_at: Some((1, "a".to_string())),
        };
        let mut w3 = DirectQueryRowsWriter::new(&schema, &dup_plan, 0, 1, 10, 10, limits);
        assert!(w3
            .emit_group_values([("a", Ok(Value::Int(1))), ("a", Ok(Value::Int(2)))].into_iter())
            .unwrap());
        let dup_err = w3
            .emit_group_values([("a", Ok(Value::Int(3))), ("a", Ok(Value::Int(4)))].into_iter())
            .unwrap_err();
        assert!(
            matches!(dup_err, HawDBError::Semantic(ref m) if m.contains("duplicate output column a"))
        );

        // Earlier column finish() error must take precedence over a later duplicate column.
        let mut w4 = DirectQueryRowsWriter::new(&schema, &dup_plan, 0, 0, 10, 10, limits);
        let finish_err = w4
            .emit_group_values(
                [
                    ("a", Err(HawDBError::Execution("overflow first".into()))),
                    ("a", Ok(Value::Int(2))),
                ]
                .into_iter(),
            )
            .unwrap_err();
        assert!(matches!(finish_err, HawDBError::Execution(ref m) if m.contains("overflow first")));
    }

    #[test]
    fn having_visible_prefix_hits_identity_plan_with_empty_alias() {
        let sql = "SELECT '' AS \"\", COUNT(*) AS cnt FROM items GROUP BY id HAVING COUNT(*) > 0";
        let statement = hawdb_sql::parse_postgres_sql(sql).unwrap();
        let hawdb_sql::SqlStatement::Select(select) = statement else {
            panic!("expected SELECT");
        };
        let table = hawdb_storage::relational::RelationalTableSchema {
            materialized_view: None,
            name: "items".into(),
            columns: vec![hawdb_storage::relational::RelationalColumnSchema {
                name: "id".into(),
                scalar_type: hawdb_storage::relational::RelationalScalarType::BigInt,
                nullable: false,
                default: None,
            }],
            primary_key: vec!["id".into()],
            unique_constraints: Vec::new(),
            foreign_keys: Vec::new(),
            indexes: Vec::new(),
        };
        let state = RelationalState::default()
            .stage_transaction(
                hawdb_storage::relational::RelationalTransaction {
                    writes: vec![hawdb_storage::relational::RelationalWrite::CreateTable(
                        table,
                    )],
                },
                hawdb_storage::relational::RelationalMutationLimits::default(),
                hawdb_storage::relational::RelationalOverflowConfig::default(),
            )
            .unwrap();
        let template = super::super::having::projection_template(&select, &[], &state).unwrap();
        assert_eq!(
            template.len(),
            3,
            "2 visible columns + 1 hidden HAVING slot"
        );
        let schema = QuerySchema::try_new(["".to_string(), "cnt".to_string()]).unwrap();
        let visible = visible_projection_template(&template, select.having.is_some());
        let plan = OutputColumnPlan::new(&schema, visible);
        assert!(
            plan.is_identity,
            "HAVING must still hit is_identity fast path"
        );
        assert!(
            plan.duplicate_at.is_none(),
            "hidden HAVING slot name=\"\" must not collide with visible empty alias"
        );
    }

    #[test]
    fn sort_grouped_aggregate_borrowed_key_matches_in_memory_across_types_and_width() {
        let run_with_budget = |sql: &str, blocking_bytes: usize, include_rows: bool| {
            let mut state = RelationalState::default();
            let table = hawdb_storage::relational::RelationalTableSchema {
                materialized_view: None,
                name: "items".into(),
                columns: vec![
                    hawdb_storage::relational::RelationalColumnSchema {
                        name: "id".into(),
                        scalar_type: hawdb_storage::relational::RelationalScalarType::BigInt,
                        nullable: false,
                        default: None,
                    },
                    hawdb_storage::relational::RelationalColumnSchema {
                        name: "tag".into(),
                        scalar_type: hawdb_storage::relational::RelationalScalarType::Text,
                        nullable: true,
                        default: None,
                    },
                    hawdb_storage::relational::RelationalColumnSchema {
                        name: "blob".into(),
                        scalar_type: hawdb_storage::relational::RelationalScalarType::Bytea,
                        nullable: true,
                        default: None,
                    },
                    hawdb_storage::relational::RelationalColumnSchema {
                        name: "score".into(),
                        scalar_type:
                            hawdb_storage::relational::RelationalScalarType::DoublePrecision,
                        nullable: true,
                        default: None,
                    },
                    hawdb_storage::relational::RelationalColumnSchema {
                        name: "k1".into(),
                        scalar_type: hawdb_storage::relational::RelationalScalarType::BigInt,
                        nullable: true,
                        default: None,
                    },
                    hawdb_storage::relational::RelationalColumnSchema {
                        name: "k2".into(),
                        scalar_type: hawdb_storage::relational::RelationalScalarType::BigInt,
                        nullable: true,
                        default: None,
                    },
                    hawdb_storage::relational::RelationalColumnSchema {
                        name: "val".into(),
                        scalar_type: hawdb_storage::relational::RelationalScalarType::BigInt,
                        nullable: false,
                        default: None,
                    },
                ],
                primary_key: vec!["id".into()],
                unique_constraints: Vec::new(),
                foreign_keys: Vec::new(),
                indexes: Vec::new(),
            };
            let mut rows = Vec::new();
            if include_rows {
                let sample_rows = [
                    (1, Some("alpha"), Some(vec![1u8, 2]), Some(1.5), 1, 10, 5),
                    (2, Some("alpha"), Some(vec![1u8, 2]), Some(1.5), 1, 10, 7),
                    (3, None, None, None, 2, 20, 3),
                    (4, None, None, None, 2, 20, 4),
                    (5, Some("beta"), Some(vec![3u8]), Some(f64::NAN), 3, 30, 9),
                    (6, Some("beta"), Some(vec![3u8]), Some(f64::NAN), 3, 30, 11),
                    (7, Some("gamma"), Some(vec![4u8]), Some(-0.0), 4, 40, 2),
                    (8, Some("gamma"), Some(vec![4u8]), Some(0.0), 4, 40, 6),
                ];
                for (id, tag, blob, score, k1, k2, val) in sample_rows {
                    rows.push(hawdb_storage::relational::RelationalRow::new(vec![
                        RelationalValue::BigInt(id),
                        tag.map_or(RelationalValue::Null, |s| RelationalValue::Text(s.into())),
                        blob.map_or(RelationalValue::Null, RelationalValue::Bytea),
                        score.map_or(RelationalValue::Null, RelationalValue::DoublePrecision),
                        RelationalValue::BigInt(k1),
                        RelationalValue::BigInt(k2),
                        RelationalValue::BigInt(val),
                    ]));
                }
            }
            let writes = vec![
                hawdb_storage::relational::RelationalWrite::CreateTable(table),
                hawdb_storage::relational::RelationalWrite::Insert {
                    table: "items".into(),
                    rows,
                    mode: hawdb_storage::relational::RelationalInsertMode::Error,
                },
            ];
            state = state
                .stage_transaction(
                    hawdb_storage::relational::RelationalTransaction { writes },
                    hawdb_storage::relational::RelationalMutationLimits::default(),
                    hawdb_storage::relational::RelationalOverflowConfig::default(),
                )
                .unwrap();
            let memory = hawdb_executor::ExecutionMemoryConfig {
                blocking_operator_bytes: std::num::NonZeroUsize::new(blocking_bytes).unwrap(),
                query_memory_bytes: std::num::NonZeroUsize::new(64 * 1024 * 1024).unwrap(),
                batch_payload_bytes: std::num::NonZeroUsize::new(8 * 1024 * 1024).unwrap(),
                ..Default::default()
            };
            let limits = RelationalQueryLimits {
                max_output_rows: 1_000,
                max_intermediate_rows: 1_000,
                max_output_payload_bytes: 1024 * 1024,
                max_candidate_work: 10_000,
                index_read: hawdb_storage::relational::RelationalIndexReadLimits::default(),
                row_read: hawdb_storage::relational::RelationalRowPageSnapshotReadLimits::default(),
                hydration: hawdb_storage::relational::RelationalHydrationBudget::default(),
            };
            let output = super::super::execute_relational_query_sql_with_runtime(
                sql,
                &[],
                &state,
                super::super::RelationalQueryReadModes::new(
                    crate::index_access::RelationalIndexReadMode::Materialized,
                    crate::row_access::RelationalRowReadMode::CanonicalMemory,
                ),
                limits,
                &memory,
                None,
            )
            .unwrap();
            for report in &output.blocking_operator_memory_reports {
                assert!(
                    report.peak_tracked_bytes <= report.budget_bytes,
                    "operator {} exceeded budget: {} > {}",
                    report.operator,
                    report.peak_tracked_bytes,
                    report.budget_bytes
                );
            }
            let mut rows = output.rows.into_rows();
            rows.sort_by_key(|row| format!("{row:?}"));
            (rows, output.blocking_operator_memory_reports)
        };

        let queries = [
            // Single text key (inline GroupKeyRefs)
            "SELECT tag, COUNT(*) AS c, SUM(val) AS s FROM items GROUP BY tag",
            // Single text key with HAVING
            "SELECT tag, COUNT(*) AS c, SUM(val) AS s FROM items GROUP BY tag HAVING SUM(val) > 5",
            // 5-column GROUP BY (heap GroupKeyRefs > 4) incl. NULL, Bytea, DoublePrecision NaN/-0.0/+0.0
            "SELECT tag, blob, score, k1, k2, SUM(val) AS s FROM items GROUP BY tag, blob, score, k1, k2",
        ];
        for sql in queries {
            // Large budget hits in-memory hash aggregate; tight budget (enough for 1 group
            // but below the hash table's multi-group footprint) forces sort-grouped merge.
            let (in_mem_rows, _) = run_with_budget(sql, 4 * 1024 * 1024, true);
            let (sort_rows, sort_reports) = run_with_budget(sql, 4096, true);
            assert_eq!(sort_rows, in_mem_rows, "mismatch for {sql}");
            assert!(
                sort_reports
                    .iter()
                    .any(|report| report.operator == "SortExec"),
                "expected sort-grouped fallback for {sql}, got {sort_reports:?}"
            );
            // Empty input on forced sort path must emit 0 rows with bounded peak memory.
            let (empty_rows, _) = run_with_budget(sql, 4096, false);
            assert!(empty_rows.is_empty());
        }
    }
}
