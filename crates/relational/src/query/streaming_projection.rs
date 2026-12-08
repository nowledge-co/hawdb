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
    bind_bound, map_payload_bytes, project_bound_row,
    projection_uses_non_aggregate_scalar_function, visit_relational_rows,
    AccountedRelationalLocatorBatch, BatchControl, Binding, BindingId, BoundRow,
    BoundStreamingPredicate, BoundStreamingProjection, ColumnarBatch, HawDBError, PlannedJoin,
    QueryMemoryClass, QueryMemoryLedger, QueryRows, QueryRowsBuilder, QuerySchema,
    RelationalBaseAccess, RelationalIndexRuntime, RelationalOperatorId,
    RelationalPhysicalJoinExecution, RelationalPipelineState, RelationalQueryLimits,
    RelationalRowLocator, RelationalRowRuntime, RelationalState, RelationalTableSchema, Result,
    SelectStatement, StreamingProjectionOutput, Value, RELATIONAL_ROW_LOCATOR_SLOT,
};

#[allow(clippy::too_many_arguments)]
pub(super) fn execute_ordered_index_projection<'a>(
    select: &'a SelectStatement,
    output_schema: &QuerySchema,
    parameters: &[Value],
    state: &'a RelationalState,
    base_schema: &'a RelationalTableSchema,
    base_qualifier: &'a str,
    base_access: &RelationalBaseAccess,
    pipeline: &mut RelationalPipelineState<'_>,
    index_runtime: &RelationalIndexRuntime<
        'a,
        impl crate::index_runtime::RelationalIndexStoreReader,
    >,
    row_runtime: &RelationalRowRuntime<'a>,
    limits: RelationalQueryLimits,
    execution_memory: &hawdb_executor::ExecutionMemoryConfig,
    memory_ledger: &QueryMemoryLedger,
    subquery_filter: Option<&super::RelationalSubqueryFilter<'_>>,
) -> Result<StreamingProjectionOutput> {
    if subquery_filter.is_some() {
        return Err(HawDBError::Execution(
            "subquery predicates cannot use ordered-index projection".into(),
        ));
    }
    let RelationalBaseAccess::Index { name, scan } = base_access else {
        return Err(HawDBError::Execution(
            "ordered relational projection requires an index range access".to_string(),
        ));
    };
    let mut offset = usize::try_from(bind_bound(select.offset, parameters, "OFFSET")?.unwrap_or(0))
        .map_err(|_| HawDBError::Semantic("SQL OFFSET is too large".to_string()))?;
    let requested = bind_bound(select.limit, parameters, "LIMIT")?
        .map(|value| {
            usize::try_from(value)
                .map_err(|_| HawDBError::Semantic("SQL LIMIT is too large".to_string()))
        })
        .transpose()?
        .unwrap_or(usize::MAX);
    // An output ceiling is not an allocation hint: unlimited reads must not
    // reserve usize::MAX rows before visiting their first row.
    let mut output = Vec::with_capacity(
        requested
            .min(limits.max_output_rows)
            .min(pipeline.batch_rows),
    );
    let mut payload_bytes = 0usize;
    let copies = super::projection_memory::copy_account(memory_ledger);
    let mut locator_batch = AccountedRelationalLocatorBatch::new(
        execution_memory.batch_rows.get(),
        execution_memory.batch_payload_bytes,
        memory_ledger,
    )?;
    let mut hydrate = |batch: ColumnarBatch| -> Result<BatchControl> {
        let locators = batch.column(RELATIONAL_ROW_LOCATOR_SLOT).ok_or_else(|| {
            HawDBError::Execution("ordered locator batch is missing its locator column".to_string())
        })?;
        for row_index in batch.selection().iter() {
            if output.len() >= requested {
                return Ok(BatchControl::Stop);
            }
            if output.len() >= limits.max_output_rows {
                return Err(HawDBError::read_budget_exceeded(
                    hawdb_core::ReadBudgetResource::Rows,
                    limits.max_output_rows,
                    format!(
                        "relational SQL output exceeds max_output_rows {}",
                        limits.max_output_rows
                    ),
                ));
            }
            let locator = locators.relational_row_locator(row_index).ok_or_else(|| {
                HawDBError::Execution(format!(
                    "ordered locator batch row {row_index} is not a relational row locator"
                ))
            })?;
            let row = row_runtime
                .read_output_point_for_projection(&select.from_table().name, locator.primary_key())?
                .ok_or_else(|| {
                    HawDBError::StorageIntegrity(format!(
                        "relational index {name} on table {} points to missing row {:?}",
                        select.from_table().name,
                        locator.primary_key()
                    ))
                })?;
            let bound = BoundRow {
                bindings: vec![Binding {
                    binding: BindingId::new(0),
                    table: &select.from_table().name,
                    qualifier: base_qualifier,
                    schema: base_schema,
                    row: Some(row),
                }],
            };
            let _copies = super::projection_memory::admit_ordinary(
                select,
                &bound,
                parameters,
                &copies,
                usize::MAX,
                false,
            )?;
            let projected = project_bound_row(&bound, &select.projection, parameters)?;
            payload_bytes = payload_bytes.saturating_add(map_payload_bytes(&projected));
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
            output.push(projected);
        }
        Ok(if output.len() >= requested {
            BatchControl::Stop
        } else {
            BatchControl::Continue
        })
    };
    let mut selected_rows = 0usize;
    if requested != 0 {
        pipeline.begin_operator_pipeline();
        let fully_consumed = index_runtime.visit_range_entries(
            state,
            &select.from_table().name,
            name,
            scan,
            |_, primary_key| {
                pipeline.account_operator_row(RelationalOperatorId::from_plan_index(0))?;
                if offset != 0 {
                    offset -= 1;
                    return Ok(true);
                }
                if selected_rows >= requested {
                    return Ok(false);
                }
                let control = locator_batch.push(
                    RelationalRowLocator::new(0, primary_key.clone()),
                    &mut hydrate,
                )?;
                selected_rows = selected_rows.saturating_add(1);
                if control == BatchControl::Stop {
                    return Ok(false);
                }
                if selected_rows >= requested {
                    return Ok(locator_batch.emit(&mut hydrate)? != BatchControl::Stop);
                }
                Ok(true)
            },
        )?;
        pipeline.finish_operator_pipeline(fully_consumed);
        locator_batch.emit(&mut hydrate)?;
    }
    Ok(StreamingProjectionOutput {
        rows: QueryRows::try_from_named_rows(output_schema.clone(), output)?,
        blocking_operator_memory_reports: Vec::new(),
    })
}

#[allow(clippy::too_many_arguments)]
pub(super) fn execute_streaming_projection<'a>(
    select: &'a SelectStatement,
    output_schema: &QuerySchema,
    parameters: &[Value],
    state: &'a RelationalState,
    base_schema: &'a RelationalTableSchema,
    base_qualifier: &'a str,
    base_access: &RelationalBaseAccess,
    joins: &'a [PlannedJoin<'a>],
    tree_execution: Option<&RelationalPhysicalJoinExecution<'a>>,
    pipeline: &mut RelationalPipelineState<'_>,
    index_runtime: &RelationalIndexRuntime<
        'a,
        impl crate::index_runtime::RelationalIndexStoreReader,
    >,
    row_runtime: &RelationalRowRuntime<'a>,
    limits: RelationalQueryLimits,
    memory_ledger: &QueryMemoryLedger,
    subquery_filter: Option<&super::RelationalSubqueryFilter<'_>>,
) -> Result<StreamingProjectionOutput> {
    if subquery_filter.is_none()
        && tree_execution.is_none_or(|execution| execution.tree.root.relation_count() == 1)
        && joins.is_empty()
        && matches!(base_access, RelationalBaseAccess::FullScan)
        && !projection_uses_non_aggregate_scalar_function(&select.projection)
    {
        return execute_borrowed_streaming_full_scan(
            select,
            parameters,
            base_schema,
            pipeline,
            row_runtime,
            limits,
            memory_ledger,
        );
    }
    let mut offset = usize::try_from(bind_bound(select.offset, parameters, "OFFSET")?.unwrap_or(0))
        .map_err(|_| HawDBError::Semantic("SQL OFFSET is too large".to_string()))?;
    let requested = bind_bound(select.limit, parameters, "LIMIT")?
        .map(|value| {
            usize::try_from(value)
                .map_err(|_| HawDBError::Semantic("SQL LIMIT is too large".to_string()))
        })
        .transpose()?
        .unwrap_or(usize::MAX);
    let capacity = requested
        .min(limits.max_output_rows)
        .min(pipeline.batch_rows);
    // An unjoined primary-key lookup can return at most one row. Keep the
    // configured output limits below, but avoid reserving their full budget
    // for every point read. Joined plans reserve an initial batch.
    let capacity = if joins.is_empty()
        && tree_execution.is_none_or(|execution| execution.tree.root.relation_count() == 1)
        && matches!(base_access, RelationalBaseAccess::PrimaryKey(_))
    {
        capacity.min(1)
    } else {
        capacity
    };
    let mut output = Vec::with_capacity(capacity);
    let mut payload_bytes = 0usize;
    let copies = super::projection_memory::copy_account(memory_ledger);
    if requested != 0 {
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
                if offset != 0 {
                    offset -= 1;
                    return Ok(true);
                }
                if output.len() >= requested {
                    return Ok(false);
                }
                if output.len() >= limits.max_output_rows {
                    return Err(HawDBError::read_budget_exceeded(
                        hawdb_core::ReadBudgetResource::Rows,
                        limits.max_output_rows,
                        format!(
                            "relational SQL output exceeds max_output_rows {}",
                            limits.max_output_rows
                        ),
                    ));
                }
                let _copies = super::projection_memory::admit_ordinary(
                    select,
                    &row,
                    parameters,
                    &copies,
                    usize::MAX,
                    false,
                )?;
                let projected = project_bound_row(&row, &select.projection, parameters)?;
                payload_bytes = payload_bytes.saturating_add(map_payload_bytes(&projected));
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
                output.push(projected);
                Ok(output.len() < requested)
            },
        )?;
    }
    Ok(StreamingProjectionOutput {
        rows: QueryRows::try_from_named_rows(output_schema.clone(), output)?,
        blocking_operator_memory_reports: Vec::new(),
    })
}

pub(super) fn execute_borrowed_streaming_full_scan(
    select: &SelectStatement,
    parameters: &[Value],
    schema: &RelationalTableSchema,
    pipeline: &mut RelationalPipelineState<'_>,
    row_runtime: &RelationalRowRuntime<'_>,
    limits: RelationalQueryLimits,
    memory_ledger: &QueryMemoryLedger,
) -> Result<StreamingProjectionOutput> {
    let qualifier = select
        .from_alias
        .as_deref()
        .unwrap_or(&select.from_table().name);
    let predicate_account = memory_ledger.account(
        QueryMemoryClass::BlockingState,
        "StreamingPredicate IN set",
        std::num::NonZeroUsize::new(memory_ledger.snapshot().budget_bytes)
            .expect("query budget is non-zero"),
    );
    let predicate = select
        .selection
        .as_ref()
        .map(|predicate| {
            BoundStreamingPredicate::bind_with_memory_account(
                predicate,
                parameters,
                schema,
                &select.from_table().name,
                qualifier,
                Some(&predicate_account),
            )
        })
        .transpose()?;
    let projection = BoundStreamingProjection::bind(
        &select.projection,
        schema,
        &select.from_table().name,
        qualifier,
    )?;
    let mut offset = usize::try_from(bind_bound(select.offset, parameters, "OFFSET")?.unwrap_or(0))
        .map_err(|_| HawDBError::Semantic("SQL OFFSET is too large".to_string()))?;
    let requested = bind_bound(select.limit, parameters, "LIMIT")?
        .map(|value| {
            usize::try_from(value)
                .map_err(|_| HawDBError::Semantic("SQL LIMIT is too large".to_string()))
        })
        .transpose()?
        .unwrap_or(usize::MAX);
    let mut output = QueryRowsBuilder::with_schema(
        projection.schema().clone(),
        requested
            .min(limits.max_output_rows)
            .min(pipeline.batch_rows),
    );
    let mut output_rows = 0usize;
    let mut payload_bytes = 0usize;
    let copies = super::projection_memory::copy_account(memory_ledger);
    if requested != 0 {
        pipeline.begin_operator_pipeline();
        let fully_consumed = row_runtime.visit_all_ref(&select.from_table().name, |row| {
            pipeline.account_operator_row(RelationalOperatorId::from_plan_index(0))?;
            if predicate
                .as_ref()
                .map(|predicate| predicate.truth_with(&|ordinal| row.value(ordinal)))
                .transpose()?
                .is_some_and(|truth| truth != Some(true))
            {
                return Ok(true);
            }
            if offset != 0 {
                offset -= 1;
                return Ok(true);
            }
            if output_rows >= requested {
                return Ok(false);
            }
            if output_rows >= limits.max_output_rows {
                return Err(HawDBError::read_budget_exceeded(
                    hawdb_core::ReadBudgetResource::Rows,
                    limits.max_output_rows,
                    format!(
                        "relational SQL output exceeds max_output_rows {}",
                        limits.max_output_rows
                    ),
                ));
            }
            let _copies = projection.admit_copy(row, &copies)?;
            projection.project_into(
                row,
                &mut output,
                &mut payload_bytes,
                limits.max_output_payload_bytes,
            )?;
            output_rows = output_rows.saturating_add(1);
            Ok(output_rows < requested)
        })?;
        pipeline.finish_operator_pipeline(fully_consumed);
    }
    Ok(StreamingProjectionOutput {
        rows: output.finish(),
        blocking_operator_memory_reports: Vec::new(),
    })
}
