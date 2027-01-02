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
    AccountedRelationalLocatorBatch, BatchControl, Binding, BindingId, BindingMeta, BoundRow,
    BoundStreamingPredicate, BoundStreamingProjection, ColumnarBatch, HawDBError, PlannedJoin,
    QueryMemoryClass, QueryMemoryLedger, QueryRows, QueryRowsBuilder, QuerySchema,
    RelationalBaseAccess, RelationalOperatorId, RelationalPhysicalJoinExecution,
    RelationalPipelineState, RelationalQueryLimits, RelationalRowLocator, RelationalRowRuntime,
    RelationalState, RelationalTableSchema, Result, SelectStatement, StreamingProjectionOutput,
    Value, RELATIONAL_ROW_LOCATOR_SLOT,
};

use std::borrow::Cow;

pub(super) fn execute_ordered_index_projection<'a>(
    output_schema: &QuerySchema,
    cached_streaming_projection: Option<&BoundStreamingProjection>,
    scan: super::RelationalQueryScanContext<
        'a,
        '_,
        '_,
        impl crate::index_runtime::RelationalIndexStoreReader,
    >,
    pipeline: &mut RelationalPipelineState<'_>,
    env: super::RelationalExecutionEnv<'_>,
) -> Result<StreamingProjectionOutput> {
    let super::RelationalQueryScanContext {
        select,
        parameters,
        state,
        base_schema,
        base_qualifier,
        base_access,
        index_runtime,
        row_runtime,
        subquery_filter,
        ..
    } = scan;
    let super::RelationalExecutionEnv {
        limits,
        execution_memory,
        memory_ledger,
    } = env;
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
    // Pre-bind single-table streaming projection once so ordered index scans
    // write directly into QueryRowsBuilder without per-row BoundRow/BTreeMap
    // allocations (#2207).
    let bound_projection = if let Some(cached) = cached_streaming_projection {
        Some(Cow::Borrowed(cached))
    } else {
        (!projection_uses_non_aggregate_scalar_function(&select.projection))
            .then(|| {
                BoundStreamingProjection::bind(
                    &select.projection,
                    base_schema,
                    &select.from_table().name,
                    base_qualifier,
                )
                .ok()
                .map(Cow::Owned)
            })
            .flatten()
    };
    let initial_capacity = requested
        .min(limits.max_output_rows)
        .min(pipeline.batch_rows);
    let mut fast_output = bound_projection.as_ref().map(|projection| {
        QueryRowsBuilder::with_schema(projection.schema().clone(), initial_capacity)
    });
    let mut fast_output_rows = 0usize;
    let mut output = if bound_projection.is_some() {
        Vec::new()
    } else {
        Vec::with_capacity(initial_capacity)
    };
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
            let emitted = if bound_projection.is_some() {
                fast_output_rows
            } else {
                output.len()
            };
            if emitted >= requested {
                return Ok(BatchControl::Stop);
            }
            if emitted >= limits.max_output_rows {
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
            let row_source = row_runtime
                .read_output_point_source_for_projection(
                    &select.from_table().name,
                    locator.primary_key(),
                )?
                .ok_or_else(|| {
                    HawDBError::StorageIntegrity(format!(
                        "relational index {name} on table {} points to missing row {:?}",
                        select.from_table().name,
                        locator.primary_key()
                    ))
                })?;
            if let (Some(projection), Some(builder)) =
                (bound_projection.as_ref(), fast_output.as_mut())
            {
                let resolve = |_: usize, ordinal: usize| {
                    row_source
                        .value(ordinal)
                        .map(hawdb_storage::relational::RelationalValue::as_ref)
                };
                let _copies = projection.admit_copy_with(&resolve, &copies)?;
                projection.project_into_with(
                    &resolve,
                    builder,
                    &mut payload_bytes,
                    limits.max_output_payload_bytes,
                )?;
                fast_output_rows = fast_output_rows.saturating_add(1);
                continue;
            }
            let meta = BindingMeta {
                binding: BindingId::new(0),
                qualifier: base_qualifier,
                schema: base_schema,
            };
            let bound = BoundRow::single(Binding::new(&meta, Some(row_source)));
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
        let emitted = if bound_projection.is_some() {
            fast_output_rows
        } else {
            output.len()
        };
        Ok(if emitted >= requested {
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
    let rows = match fast_output {
        Some(builder) => builder.finish(),
        None => QueryRows::try_from_named_rows(output_schema.clone(), output)?,
    };
    Ok(StreamingProjectionOutput {
        rows,
        blocking_operator_memory_reports: Vec::new(),
    })
}

pub(super) fn execute_streaming_projection<'a>(
    output_schema: &QuerySchema,
    cached_streaming_projection: Option<&BoundStreamingProjection>,
    scan: super::RelationalQueryScanContext<
        'a,
        '_,
        '_,
        impl crate::index_runtime::RelationalIndexStoreReader,
    >,
    pipeline: &mut RelationalPipelineState<'_>,
    limits: RelationalQueryLimits,
    memory_ledger: &QueryMemoryLedger,
) -> Result<StreamingProjectionOutput> {
    let super::RelationalQueryScanContext {
        select,
        parameters,
        state,
        base_schema,
        base_qualifier,
        base_access,
        joins,
        tree_execution,
        row_runtime,
        subquery_filter,
        ..
    } = scan;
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
            cached_streaming_projection,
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
    {
        match base_access {
            RelationalBaseAccess::PrimaryKey(_) => capacity.min(1),
            RelationalBaseAccess::PrimaryKeyIn(keys) => capacity.min(keys.len().max(1)),
            _ => capacity,
        }
    } else {
        capacity
    };
    // Pre-bind streaming projection for indexed scans and multi-binding joins so
    // rows stream directly into QueryRowsBuilder without per-row BTreeMap
    // allocations or column-name resolution (#2207).
    let bound_projection = (!projection_uses_non_aggregate_scalar_function(&select.projection))
        .then(|| {
            bind_streaming_projection_for_select(
                select,
                state,
                base_schema,
                base_qualifier,
                joins,
                tree_execution,
                cached_streaming_projection,
            )
        })
        .flatten();
    let mut fast_output = bound_projection
        .as_ref()
        .map(|projection| QueryRowsBuilder::with_schema(projection.schema().clone(), capacity));
    let mut fast_output_rows = 0usize;
    let mut output = if bound_projection.is_some() {
        Vec::new()
    } else {
        Vec::with_capacity(capacity)
    };
    let mut payload_bytes = 0usize;
    let copies = super::projection_memory::copy_account(memory_ledger);
    if requested != 0 {
        visit_relational_rows(scan, pipeline, &mut |row| {
            if offset != 0 {
                offset -= 1;
                return Ok(true);
            }
            let emitted = if bound_projection.is_some() {
                fast_output_rows
            } else {
                output.len()
            };
            if emitted >= requested {
                return Ok(false);
            }
            if emitted >= limits.max_output_rows {
                return Err(HawDBError::read_budget_exceeded(
                    hawdb_core::ReadBudgetResource::Rows,
                    limits.max_output_rows,
                    format!(
                        "relational SQL output exceeds max_output_rows {}",
                        limits.max_output_rows
                    ),
                ));
            }
            if let (Some(projection), Some(builder)) =
                (bound_projection.as_ref(), fast_output.as_mut())
            {
                let resolve = |binding_idx: usize, ordinal: usize| {
                    row.bindings[binding_idx]
                        .value(ordinal)
                        .map(hawdb_storage::relational::RelationalValue::as_ref)
                };
                let _copies = projection.admit_copy_with(&resolve, &copies)?;
                projection.project_into_with(
                    &resolve,
                    builder,
                    &mut payload_bytes,
                    limits.max_output_payload_bytes,
                )?;
                fast_output_rows = fast_output_rows.saturating_add(1);
                return Ok(fast_output_rows < requested);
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
        })?;
    }
    let rows = match fast_output {
        Some(builder) => builder.finish(),
        None => QueryRows::try_from_named_rows(output_schema.clone(), output)?,
    };
    Ok(StreamingProjectionOutput {
        rows,
        blocking_operator_memory_reports: Vec::new(),
    })
}

#[allow(clippy::too_many_arguments)]
pub(super) fn execute_borrowed_streaming_full_scan(
    select: &SelectStatement,
    parameters: &[Value],
    schema: &RelationalTableSchema,
    cached_streaming_projection: Option<&BoundStreamingProjection>,
    pipeline: &mut RelationalPipelineState<'_>,
    row_runtime: &RelationalRowRuntime<'_>,
    limits: RelationalQueryLimits,
    memory_ledger: &QueryMemoryLedger,
) -> Result<StreamingProjectionOutput> {
    let qualifier = select
        .from_alias
        .as_deref()
        .unwrap_or(&select.from_table().name);
    let predicate_account = memory_ledger.account_static(
        QueryMemoryClass::BlockingState,
        "StreamingPredicate IN set",
        memory_ledger.query_budget_bytes(),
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
    let projection = match cached_streaming_projection {
        Some(cached) => Cow::Borrowed(cached),
        None => Cow::Owned(BoundStreamingProjection::bind(
            &select.projection,
            schema,
            &select.from_table().name,
            qualifier,
        )?),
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

fn bind_streaming_projection_for_select<'a>(
    select: &'a SelectStatement,
    state: &'a RelationalState,
    base_schema: &'a RelationalTableSchema,
    base_qualifier: &'a str,
    joins: &'a [PlannedJoin<'a>],
    tree_execution: Option<&RelationalPhysicalJoinExecution<'a>>,
    cached_streaming_projection: Option<&'a BoundStreamingProjection>,
) -> Option<Cow<'a, BoundStreamingProjection>> {
    if joins.is_empty()
        && select.joins.is_empty()
        && tree_execution.is_none_or(|execution| execution.tree.root.relation_count() == 1)
    {
        if let Some(cached) = cached_streaming_projection {
            return Some(Cow::Borrowed(cached));
        }
        return BoundStreamingProjection::bind(
            &select.projection,
            base_schema,
            &select.from_table().name,
            base_qualifier,
        )
        .ok()
        .map(Cow::Owned);
    }
    if let Some(execution) = tree_execution {
        let bindings = &execution.tree.root.output_schema().bindings;
        let mut relations = Vec::with_capacity(bindings.len());
        for binding in bindings.iter() {
            let schema = state.table_schema(&binding.table)?;
            relations.push((schema, binding.table.as_str(), binding.qualifier.as_str()));
        }
        // Preserve syntax-order wildcard expansion even if join planning reordered FROM/JOIN.
        let mut wildcard_order = Vec::with_capacity(relations.len());
        let syntax_qualifiers = std::iter::once((
            select.from_table().name.as_str(),
            select
                .from_alias
                .as_deref()
                .unwrap_or(select.from_table().name.as_str()),
        ))
        .chain(select.joins.iter().map(|join| {
            (
                join.table.name.as_str(),
                join.alias.as_deref().unwrap_or(join.table.name.as_str()),
            )
        }));
        for (table, qualifier) in syntax_qualifiers {
            let pos = relations.iter().position(|(_, rel_table, rel_qualifier)| {
                *rel_table == table && *rel_qualifier == qualifier
            })?;
            wildcard_order.push(pos);
        }
        if wildcard_order.len() != relations.len() {
            return None;
        }
        return BoundStreamingProjection::bind_multi(
            &select.projection,
            &relations,
            &wildcard_order,
        )
        .ok()
        .map(Cow::Owned);
    }
    let mut relations = Vec::with_capacity(1 + joins.len());
    relations.push((
        base_schema,
        select.from_table().name.as_str(),
        base_qualifier,
    ));
    for planned in joins {
        relations.push((
            planned.schema,
            planned.join.table.name.as_str(),
            planned.qualifier.as_str(),
        ));
    }
    let wildcard_order: Vec<usize> = (0..relations.len()).collect();
    BoundStreamingProjection::bind_multi(&select.projection, &relations, &wildcard_order)
        .ok()
        .map(Cow::Owned)
}
